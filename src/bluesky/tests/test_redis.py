import shutil
import socket
import subprocess
import threading
import time

import pytest

redis = pytest.importorskip("redis")

from bluesky.callbacks.redis import (  # noqa: E402
    BlueskyRedisDecodeError,
    RedisPublisher,
    RedisRemoteDispatcher,
)
from bluesky.plans import count  # noqa: E402


def _free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _start_server(extra_args, client_kwargs):
    server = shutil.which("redis-server")
    if server is None:
        pytest.skip("redis-server not available")
    port = _free_port()
    args = [server, "--save", "", "--appendonly", "no", *extra_args(port)]
    proc = subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    client = redis.Redis(port=port, **client_kwargs)
    deadline = time.monotonic() + 5
    while True:
        try:
            client.ping()
            break
        except redis.ConnectionError:
            if proc.poll() is not None:
                pytest.skip(f"redis-server could not start with {extra_args(port)}")
            if time.monotonic() > deadline:
                proc.kill()
                pytest.fail("redis-server did not start")
            time.sleep(0.02)
    client.close()
    return proc, port


@pytest.fixture
def redis_url():
    proc, port = _start_server(lambda port: ["--port", str(port)], {})
    yield f"redis://127.0.0.1:{port}"
    proc.terminate()
    proc.wait()


@pytest.fixture
def tls_redis(tmp_path):
    openssl = shutil.which("openssl")
    if openssl is None:
        pytest.skip("openssl not available")
    ca_key, ca_crt = tmp_path / "ca.key", tmp_path / "ca.crt"
    key, csr, crt = tmp_path / "server.key", tmp_path / "server.csr", tmp_path / "server.crt"
    ext = tmp_path / "ext.cnf"
    ext.write_text("subjectAltName=IP:127.0.0.1,DNS:localhost\n")
    ca_ext = "-addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign,cRLSign"
    for cmd in (
        f"req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=test-ca {ca_ext} -keyout {ca_key} -out {ca_crt}",
        f"req -newkey rsa:2048 -nodes -subj /CN=127.0.0.1 -keyout {key} -out {csr}",
        f"x509 -req -in {csr} -CA {ca_crt} -CAkey {ca_key} -CAcreateserial -days 1 -extfile {ext} -out {crt}",
    ):
        subprocess.run([openssl, *cmd.split()], check=True, capture_output=True)
    proc, port = _start_server(
        lambda port: [
            "--port", "0", "--tls-port", str(port),
            "--tls-cert-file", str(crt), "--tls-key-file", str(key),
            "--tls-ca-cert-file", str(ca_crt), "--tls-auth-clients", "no",
        ],
        {"ssl": True, "ssl_ca_certs": str(ca_crt)},
    )  # fmt: skip
    yield port, str(ca_crt)
    proc.terminate()
    proc.wait()


def _wait_for(predicate, timeout=5):
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.01)


def test_live_stream_in_order(RE, hw, redis_url):
    # Pre-existing entries must not be delivered with the default start_id="$".
    RedisPublisher(redis_url)("start", {"stale": True})

    local = []
    RE.subscribe(lambda name, doc: local.append((name, doc)))
    RE.subscribe(RedisPublisher(redis_url))

    remote = []
    d = RedisRemoteDispatcher(redis_url)
    d.subscribe(lambda name, doc: remote.append((name, doc)))
    thread = threading.Thread(target=d.start, daemon=True)
    thread.start()
    _wait_for(lambda: d.last_id != "$")

    RE(count([hw.det], num=20))
    RE(count([hw.det], num=5))
    _wait_for(lambda: len(remote) == len(local))
    d.stop()
    thread.join(timeout=5)

    assert not thread.is_alive()
    assert d.closed
    assert remote == local


def test_replay_and_resume(RE, hw, redis_url):
    local = []
    RE.subscribe(lambda name, doc: local.append((name, doc)))
    RE.subscribe(RedisPublisher(redis_url, stream="custom"))
    RE(count([hw.det], num=3))
    n_first = len(local)

    first = []
    d1 = RedisRemoteDispatcher(redis_url, stream="custom", start_id="0", count=2)
    d1.subscribe(lambda name, doc: first.append((name, doc)))
    while d1.poll():
        pass
    assert first == local

    RE(count([hw.det], num=3))
    resumed = []
    d2 = RedisRemoteDispatcher(redis_url, stream="custom", start_id=d1.last_id)
    d2.subscribe(lambda name, doc: resumed.append((name, doc)))
    d2.poll()
    assert resumed == local[n_first:]


def test_malformed_entries(redis_url):
    client = redis.Redis.from_url(redis_url)
    client.xadd("bad", {"name": "not_a_doc_type", "doc": b"junk"})
    RedisPublisher(redis_url, stream="bad")("stop", {"uid": "x"})

    received = []
    lenient = RedisRemoteDispatcher(redis_url, stream="bad", start_id="0")
    lenient.subscribe(lambda name, doc: received.append((name, doc)))
    lenient.poll()
    assert received == [("stop", {"uid": "x"})]

    strict = RedisRemoteDispatcher(redis_url, stream="bad", start_id="0", strict=True)
    with pytest.raises(BlueskyRedisDecodeError):
        strict.poll()
    client.close()


def test_ssl(RE, hw, tls_redis):
    port, ca_crt = tls_redis
    local = []
    RE.subscribe(lambda name, doc: local.append((name, doc)))
    RE.subscribe(RedisPublisher(f"127.0.0.1:{port}", ssl=True, ssl_ca_certs=ca_crt))
    RE(count([hw.det], num=3))

    remote = []
    d = RedisRemoteDispatcher(f"rediss://127.0.0.1:{port}", start_id="0", ssl_ca_certs=ca_crt)
    d.subscribe(lambda name, doc: remote.append((name, doc)))
    d.poll()
    assert remote == local

    with pytest.raises(redis.ConnectionError):
        RedisPublisher(f"redis://127.0.0.1:{port}")("stop", {})


def test_rejects_decoding_client():
    with pytest.raises(ValueError, match="decode_responses"):
        RedisPublisher(redis.Redis(decode_responses=True))


def test_db_selection(redis_url):
    RedisPublisher(redis_url, db=3)("stop", {"uid": "a"})
    RedisPublisher(f"{redis_url}/5")("stop", {"uid": "b"})

    for kwargs, expected in [({"db": 3}, "a"), ({"db": 5}, "b"), ({}, None)]:
        received = []
        d = RedisRemoteDispatcher(redis_url, start_id="0", **kwargs)
        d.subscribe(lambda name, doc, received=received: received.append(doc["uid"]))
        d.poll()
        assert received == ([expected] if expected else [])

    with pytest.raises(ValueError, match="conflicts"):
        RedisPublisher(f"{redis_url}/5", db=3)
    RedisPublisher(f"{redis_url}/5", db=5)


def _replay(redis_url, stream):
    received = []
    d = RedisRemoteDispatcher(redis_url, stream=stream, start_id="0")
    d.subscribe(lambda name, doc: received.append((name, doc)))
    while d.poll():
        pass
    return received


def test_keep_runs(RE, hw, redis_url):
    runs = []
    RE.subscribe(lambda name, doc: runs[-1].append((name, doc)) if runs else None)
    RE.subscribe(RedisPublisher(redis_url, stream="kr", keep_runs=2))
    for num in (2, 3, 4, 5):
        runs.append([])
        RE(count([hw.det], num=num))
    assert _replay(redis_url, "kr") == runs[-2] + runs[-1]


def test_keep_runs_never_trims_open_runs(redis_url):
    pub = RedisPublisher(redis_url, stream="nested", keep_runs=1)
    docs = [
        ("start", {"uid": "A"}),
        ("start", {"uid": "B"}),
        ("stop", {"uid": "b", "run_start": "B"}),
        ("start", {"uid": "C"}),
        ("stop", {"uid": "c", "run_start": "C"}),
    ]
    for name, doc in docs:
        pub(name, doc)
    # Run A is still open, so nothing from it onwards may be trimmed.
    assert _replay(redis_url, "nested") == docs

    more = [
        ("stop", {"uid": "a", "run_start": "A"}),
        ("start", {"uid": "D"}),
        ("stop", {"uid": "d", "run_start": "D"}),
    ]
    for name, doc in more:
        pub(name, doc)
    assert _replay(redis_url, "nested") == more[1:]


def test_max_age(redis_url):
    client = redis.Redis.from_url(redis_url)
    # Make approximate trimming exact so the effect is observable on a tiny stream.
    client.config_set("stream-node-max-entries", 1)
    pub = RedisPublisher(redis_url, stream="aged", max_age=0.2)
    pub("start", {"uid": "old"})
    time.sleep(0.3)
    pub("start", {"uid": "new1"})
    pub("start", {"uid": "new2"})
    assert [doc["uid"] for _, doc in _replay(redis_url, "aged")] == ["new1", "new2"]
    client.close()


def test_trim_option_validation():
    with pytest.raises(ValueError, match="mutually exclusive"):
        RedisPublisher(maxlen=10, max_age=60)
    with pytest.raises(ValueError, match="keep_runs"):
        RedisPublisher(keep_runs=0)
