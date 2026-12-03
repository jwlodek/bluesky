"""
Classes for multiprocess / multihost document communication via Redis Streams.

`RedisPublisher` : subscribe this to the RE to append each document to a Redis stream.

`RedisRemoteDispatcher` : subscribe callbacks to this class in a remote process.  It
reads documents back out of the Redis stream, strictly in the order they were
published, and dispatches them to its subscribers.

Redis Streams are used (rather than Pub/Sub) because each entry is assigned a
monotonically increasing ID by the server.  This guarantees that documents are
delivered in-order, that no documents are dropped between reads, and that a
client may replay the stream from the beginning or resume from a known ID.
"""

import logging
import pickle
import threading
from collections import deque
from collections.abc import Callable
from typing import Any

import redis
from redis.connection import parse_url

from ..run_engine import Dispatcher, DocumentNames

logger = logging.getLogger(__name__)

DEFAULT_STREAM = "bluesky:documents"
_NAME_FIELD = b"name"
_DOC_FIELD = b"doc"


def _parse_id(entry_id: bytes | str) -> tuple[int, int]:
    if isinstance(entry_id, bytes):
        entry_id = entry_id.decode()
    ms, _, seq = entry_id.partition("-")
    return int(ms), int(seq or 0)


class BlueskyRedisDecodeError(Exception):
    """Raised (in strict mode) when a stream entry cannot be decoded."""

    ...


def _make_client(
    address: "str | redis.Redis", ssl: bool, db: int | None, connection_kwargs: dict[str, Any]
) -> redis.Redis:
    if isinstance(address, redis.Redis):
        if ssl or db is not None or connection_kwargs:
            raise ValueError("ssl, db and connection kwargs cannot be used with an existing redis.Redis client")
        if address.get_connection_kwargs().get("decode_responses"):
            raise ValueError("The redis.Redis client must be created with decode_responses=False")
        return address
    if not isinstance(address, str):
        raise TypeError(f"address must be a URL string or redis.Redis, not {type(address).__name__}")
    if "://" not in address:
        address = f"{'rediss' if ssl else 'redis'}://{address}"
    elif ssl and address.startswith("redis://"):
        address = "rediss://" + address[len("redis://") :]
    if connection_kwargs.get("decode_responses"):
        raise ValueError("decode_responses=True is not supported")
    if db is not None:
        url_db = parse_url(address).get("db")
        if url_db is not None and int(url_db) != db:
            raise ValueError(f"db={db} conflicts with database {url_db} given in the URL {address!r}")
        connection_kwargs = {**connection_kwargs, "db": db}
    return redis.Redis.from_url(address, **connection_kwargs)


class RedisPublisher:
    """
    A callback that appends documents to a Redis stream.

    Parameters
    ----------
    address : str or redis.Redis, optional
        Either a Redis URL such as ``'redis://localhost:6379/0'`` (the
        ``redis://`` scheme may be omitted, e.g. ``'localhost:6379'``) or an
        already-configured ``redis.Redis`` client.  Use the ``rediss://``
        scheme to connect over SSL/TLS.
    stream : str, optional
        Name of the Redis stream key to append documents to.
    serializer : function, optional
        Function used to serialize documents to bytes. Default is pickle.dumps.
    maxlen : int, optional
        If given, the stream is (approximately) trimmed to this many entries on
        each append so that it does not grow without bound.  Clients that fall
        further behind than this will miss documents.  Mutually exclusive with
        ``max_age``.
    keep_runs : int, optional
        If given, after each run finishes (on its ``stop`` document) the
        stream is trimmed so that only the most recent ``keep_runs`` completed
        runs, plus any runs still in progress, remain.  Runs are always
        removed whole.  The positions of runs are tracked by this publisher in
        memory, so only runs published by this instance are counted; give each
        publisher its own ``stream`` when using this option.
    max_age : float, optional
        If given, entries older than this many seconds (according to the Redis
        server's clock) are trimmed as new documents are published.  This
        also removes runs that never sent a ``stop`` document, so it should
        be larger than the longest expected run.  Trimming is approximate and
        only happens when documents are published.  Mutually exclusive with
        ``maxlen``.
    db : int, optional
        Redis logical database number.  May alternatively be given in the URL
        (e.g. ``'redis://localhost:6379/2'``).  Defaults to 0.
    ssl : bool, optional
        If True, connect over SSL/TLS (equivalent to a ``rediss://`` URL).
    **connection_kwargs
        Extra keyword arguments forwarded to ``redis.Redis.from_url``, e.g.
        ``password``, ``username``, ``ssl_ca_certs``, ``ssl_certfile``,
        ``ssl_keyfile`` or ``ssl_cert_reqs``.

    Examples
    --------

    Publish from a RunEngine to a Redis server running on localhost.

    >>> publisher = RedisPublisher('redis://localhost:6379')
    >>> RE = RunEngine({})
    >>> RE.subscribe(publisher)
    """

    def __init__(
        self,
        address: "str | redis.Redis" = "redis://localhost:6379",
        *,
        stream: str = DEFAULT_STREAM,
        serializer: Callable[[Any], bytes] = pickle.dumps,
        maxlen: int | None = None,
        keep_runs: int | None = None,
        max_age: float | None = None,
        ssl: bool = False,
        db: int | None = None,
        **connection_kwargs: Any,
    ):
        if maxlen is not None and max_age is not None:
            raise ValueError("maxlen and max_age are mutually exclusive")
        if keep_runs is not None and keep_runs < 1:
            raise ValueError(f"keep_runs must be at least 1, not {keep_runs}")
        if max_age is not None and max_age <= 0:
            raise ValueError(f"max_age must be positive, not {max_age}")
        self._client = _make_client(address, ssl, db, connection_kwargs)
        self.stream = stream
        self._serializer = serializer
        self._maxlen = maxlen
        self._keep_runs = keep_runs
        self._max_age_ms = None if max_age is None else int(max_age * 1000)
        # Server time (ms) of the most recently added entry, used for max_age.
        self._last_ms: int | None = None
        # Stream IDs of the start documents of open and recently completed runs.
        self._open_runs: dict[str, tuple[int, int]] = {}
        self._completed_runs: deque[tuple[int, int]] = deque(maxlen=keep_runs)

    def __call__(self, name: str, doc: dict[str, Any]):
        minid = None
        if self._max_age_ms is not None and self._last_ms is not None:
            minid = f"{self._last_ms - self._max_age_ms}-0"
        entry_id: Any = self._client.xadd(
            self.stream,
            {_NAME_FIELD: name.encode(), _DOC_FIELD: self._serializer(doc)},
            maxlen=self._maxlen,
            minid=minid,
            approximate=True,
        )
        parsed = _parse_id(entry_id)
        self._last_ms = parsed[0]
        if self._keep_runs is not None:
            self._track_runs(name, doc, parsed)

    def _track_runs(self, name: str, doc: dict[str, Any], entry_id: tuple[int, int]):
        if name == "start":
            self._open_runs[doc["uid"]] = entry_id
        elif name == "stop":
            start_id = self._open_runs.pop(doc.get("run_start", ""), None)
            if start_id is None:
                return
            self._completed_runs.append(start_id)
            if len(self._completed_runs) == self._keep_runs:
                keep_from = min([self._completed_runs[0], *self._open_runs.values()])
                self._client.xtrim(self.stream, minid="{}-{}".format(*keep_from), approximate=False)

    def close(self):
        self._client.close()


class RedisRemoteDispatcher(Dispatcher):
    """
    Dispatch documents read, in-order, from a Redis stream.

    Parameters
    ----------
    address : str or redis.Redis, optional
        Either a Redis URL such as ``'redis://localhost:6379/0'`` (the
        ``redis://`` scheme may be omitted) or an already-configured
        ``redis.Redis`` client.  Use the ``rediss://`` scheme to connect over
        SSL/TLS.
    stream : str, optional
        Name of the Redis stream key to read documents from.
    start_id : str, optional
        Stream entry ID after which to start reading.  ``'$'`` (the default)
        only delivers documents published after the first read.  ``'0'``
        replays the entire stream from the beginning.  Any other entry ID
        (e.g. a previously recorded :attr:`last_id`) resumes immediately
        after that entry.
    deserializer : function, optional
        Function used to deserialize documents. Default is pickle.loads.
    block_ms : int, optional
        Maximum time, in milliseconds, each read blocks waiting for new
        documents.  This bounds how long :meth:`stop` takes to take effect.
    count : int, optional
        Maximum number of entries fetched per read.
    strict : bool, optional
        If True, raise :class:`BlueskyRedisDecodeError` on malformed entries.
        Otherwise log them and continue.
    db : int, optional
        Redis logical database number.  May alternatively be given in the URL
        (e.g. ``'redis://localhost:6379/2'``).  Defaults to 0.
    ssl : bool, optional
        If True, connect over SSL/TLS (equivalent to a ``rediss://`` URL).
    **connection_kwargs
        Extra keyword arguments forwarded to ``redis.Redis.from_url``, e.g.
        ``password``, ``username``, ``ssl_ca_certs``, ``ssl_certfile``,
        ``ssl_keyfile`` or ``ssl_cert_reqs``.

    Attributes
    ----------
    last_id : str
        ID of the last stream entry that was processed.  Pass this as
        ``start_id`` to a new dispatcher to resume without gaps.

    Examples
    --------

    Print all documents published to the stream from now on.

    >>> d = RedisRemoteDispatcher('redis://localhost:6379')
    >>> d.subscribe(print)
    >>> d.start()  # runs until interrupted or stop() is called
    """

    def __init__(
        self,
        address: "str | redis.Redis" = "redis://localhost:6379",
        *,
        stream: str = DEFAULT_STREAM,
        start_id: str = "$",
        deserializer: Callable[[bytes], Any] = pickle.loads,
        block_ms: int = 100,
        count: int = 100,
        strict: bool = False,
        ssl: bool = False,
        db: int | None = None,
        **connection_kwargs: Any,
    ):
        self._client = _make_client(address, ssl, db, connection_kwargs)
        self.stream = stream
        self.last_id = start_id
        self._deserializer = deserializer
        self._block_ms = block_ms
        self._count = count
        self._strict = strict
        self._stop_requested = threading.Event()
        self._stopped = threading.Event()
        self._thread: threading.Thread | None = None
        self.closed = False
        super().__init__()

    def _resolve_start_id(self):
        # "$" means "after the newest entry".  Pin it to a concrete ID once so
        # that entries added between successive reads are never skipped.
        if self.last_id == "$":
            newest: Any = self._client.xrevrange(self.stream, count=1)
            self.last_id = newest[0][0].decode() if newest else "0-0"

    def _handle_entry(self, entry_id: bytes, fields: dict[bytes, bytes]):
        try:
            doc_name = DocumentNames[fields[_NAME_FIELD].decode()]
            doc = self._deserializer(fields[_DOC_FIELD])
        except Exception as e:
            if self._strict:
                raise BlueskyRedisDecodeError(f"Could not decode stream entry {entry_id!r}") from e
            logger.warning("Dropping undecodable stream entry %r: %r", entry_id, e)
            return
        self.process(doc_name, doc)

    def poll(self) -> int:
        """Read and dispatch one batch of pending documents.

        Blocks for at most ``block_ms`` waiting for new entries.

        Returns
        -------
        int
            Number of stream entries consumed.
        """
        self._resolve_start_id()
        response: Any = self._client.xread({self.stream: self.last_id}, count=self._count, block=self._block_ms)
        n = 0
        for _stream, entries in response or []:
            for entry_id, fields in entries:
                self.last_id = entry_id.decode()
                n += 1
                self._handle_entry(entry_id, fields)
        return n

    def start(self):
        """Read and dispatch documents until :meth:`stop` is called."""
        if self.closed:
            raise RuntimeError(
                "This RedisRemoteDispatcher has already been started and stopped. "
                f"Create a fresh instance with {self!r}"
            )
        self._thread = threading.current_thread()
        try:
            while not self._stop_requested.is_set():
                self.poll()
        finally:
            self.closed = True
            self._client.close()
            self._stopped.set()

    def stop(self):
        """Stop the dispatcher.

        When called from a thread other than the one running :meth:`start`,
        this blocks until the read loop has exited.
        """
        self._stop_requested.set()
        if self._thread is not None and self._thread is not threading.current_thread():
            self._stopped.wait()
