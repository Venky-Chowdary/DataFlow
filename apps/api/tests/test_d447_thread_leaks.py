"""D447: worker threads must never run out silently.

QA round 82/83: after a day or two of uptime every job, schedule run and
SFTP / MongoDB / Kafka connector test failed ``can't start new thread`` for
eight hours, while SQL connector tests (no driver threads) still passed. The
API process had leaked threads. Each test below counts live threads (or the
objects that own them) around N repetitions of one operation and failed on
the pre-fix code (measured, see each test).
"""

from __future__ import annotations

import socket
import threading
import time

import pytest

pytestmark = pytest.mark.timeout(180)


def _helpers(prefix: str) -> list[threading.Thread]:
    return [t for t in threading.enumerate() if t.name.startswith(prefix) or prefix in t.name]


@pytest.fixture
def hung_release():
    gate = threading.Event()
    yield gate
    gate.set()


# -- probes abandoned at their deadline -----------------------------------------


def test_upsert_key_door_bounds_abandoned_catalog_probes(monkeypatch, hung_release):
    """A source that never answers: 25 schedule saves / plans used to leave 25
    ``upsert-key-door`` threads behind (pre-fix: 25 live after 25 calls)."""
    from services import platform_capacity, upsert_key_door

    platform_capacity.reset_for_tests()
    monkeypatch.setattr(upsert_key_door, "PROBE_SECONDS", 0.01)
    monkeypatch.setattr(
        "services.source_schema_authority._saved_source_endpoint",
        lambda *a, **k: hung_release.wait(30) and None,
    )
    before = len(_helpers("upsert-key-door"))
    for _ in range(25):
        assert upsert_key_door._catalog_key("c1", "t", "", "") is None  # unknown, never "no key"
    time.sleep(0.05)
    leaked = len(_helpers("upsert-key-door")) - before
    assert leaked <= 4, f"{leaked} abandoned catalog probes still running"
    hung_release.set()
    deadline = time.monotonic() + 5
    while _helpers("upsert-key-door") and time.monotonic() < deadline:
        time.sleep(0.02)
    # Reclaimed: once the source answers the next probe runs again (AC-5).
    monkeypatch.setattr(
        "services.source_schema_authority._saved_source_endpoint", lambda *a, **k: None
    )
    monkeypatch.setattr(upsert_key_door, "PROBE_SECONDS", 2.0)
    assert upsert_key_door._catalog_key("c1", "t", "", "") is None
    assert not _helpers("upsert-key-door")


def test_schedule_source_probe_bounds_abandoned_probes(monkeypatch, hung_release):
    """Same for the schedule create / PATCH source probe (pre-fix: 25 live)."""
    from services import platform_capacity, schedule_source_probe

    platform_capacity.reset_for_tests()
    monkeypatch.setattr(schedule_source_probe, "PROBE_SECONDS", 0.01)
    monkeypatch.setattr(
        "services.dest_precount.destination_table_exists",
        lambda *a, **k: hung_release.wait(30),
    )
    before = len(_helpers("schedule-source-probe"))
    for _ in range(25):
        assert schedule_source_probe._bounded_exists("postgresql", {}, "s", "t") is None
    time.sleep(0.05)
    leaked = len(_helpers("schedule-source-probe")) - before
    assert leaked <= 4, f"{leaked} abandoned schedule source probes still running"
    hung_release.set()
    deadline = time.monotonic() + 5
    while _helpers("schedule-source-probe") and time.monotonic() < deadline:
        time.sleep(0.02)
    monkeypatch.setattr(schedule_source_probe, "PROBE_SECONDS", 2.0)
    monkeypatch.setattr("services.dest_precount.destination_table_exists", lambda *a, **k: True)
    assert schedule_source_probe._bounded_exists("postgresql", {}, "s", "t") is True


# -- MongoDB clients --------------------------------------------------------------


def _refused_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def _pymongo_threads() -> int:
    return sum(1 for t in threading.enumerate() if t.name.startswith("pymongo"))


def _settle(target: int, seconds: float = 8.0) -> int:
    deadline = time.monotonic() + seconds
    while _pymongo_threads() > target and time.monotonic() < deadline:
        time.sleep(0.05)
    return _pymongo_threads()


@pytest.fixture
def quick_mongo(monkeypatch):
    """The driver's 10 s server selection, lowered for the test (never raised)."""
    pytest.importorskip("pymongo")
    import connectors.mongodb_common as common

    monkeypatch.setenv("DATAFLOW_EGRESS_ALLOWLIST", "127.0.0.0/8,::1/128")
    real = common.guarded_mongo_client

    def quick(conn_str, **kwargs):
        kwargs["serverSelectionTimeoutMS"] = 300
        kwargs["connectTimeoutMS"] = 300
        return real(conn_str, **kwargs)

    monkeypatch.setattr(common, "guarded_mongo_client", quick)
    yield common
    for conn_str in list(common._mongo_client_cache):
        if "127.0.0.1" in conn_str:
            common.close_mongo_client(conn_str)


def test_mongo_connector_test_releases_its_client(quick_mongo):
    """Pre-fix: every Test with a new password / host cached a MongoClient for
    the life of the process: +2 pymongo threads (monitor, kill-cursors) per
    attempt that never ended (measured: 3 Tests -> 7 threads, 1 before)."""
    from src.transfer.connector_registry import run_probe

    port = _refused_port()
    cached_before = len(quick_mongo._mongo_client_cache)
    before = _pymongo_threads()
    for i in range(5):
        ok, _msg = run_probe("mongodb", {
            "type": "mongodb", "host": "127.0.0.1", "port": port, "database": "db",
            "username": "u", "password": f"attempt-{i}", "auth_source": "admin",
        })
        assert not ok
    assert len(quick_mongo._mongo_client_cache) == cached_before
    assert _settle(before) <= before, f"{_pymongo_threads() - before} pymongo threads left"


def test_mongo_client_cache_is_bounded_and_closes_what_it_drops(quick_mongo, monkeypatch):
    """Pre-fix the pooled cache never dropped a client: one per connection
    string ever used (every connector, password and authSource), each with its
    own monitor threads, for the life of the process."""
    monkeypatch.setenv("DATAFLOW_MONGO_CLIENT_CACHE_MAX", "4")
    monkeypatch.setenv("DATAFLOW_MONGO_CLIENT_IDLE_SECONDS", "0")
    port = _refused_port()
    before = _pymongo_threads()
    clients = [
        quick_mongo._mongo_client(f"mongodb://127.0.0.1:{port}/d447_cache_{i}") for i in range(12)
    ]
    mine = [k for k in quick_mongo._mongo_client_cache if f":{port}/d447_cache_" in k]
    assert len(mine) <= 4, f"{len(mine)} cached clients (limit 4)"
    dropped = [c for c in clients if not any(quick_mongo._mongo_client_cache.get(k) is c for k in mine)]
    assert dropped and all(quick_mongo._client_is_closed(c) for c in dropped)
    assert _settle(before + 4 * 2) <= before + 4 * 2


def test_mongo_client_cache_never_closes_a_client_still_in_use(quick_mongo, monkeypatch):
    """A client asked for within the idle window may be mid-transfer: kept."""
    monkeypatch.setenv("DATAFLOW_MONGO_CLIENT_CACHE_MAX", "2")
    monkeypatch.setenv("DATAFLOW_MONGO_CLIENT_IDLE_SECONDS", "3600")
    port = _refused_port()
    clients = [
        quick_mongo._mongo_client(f"mongodb://127.0.0.1:{port}/d447_busy_{i}") for i in range(4)
    ]
    assert not any(quick_mongo._client_is_closed(c) for c in clients)
    assert quick_mongo._mongo_client(f"mongodb://127.0.0.1:{port}/d447_busy_0") is clients[0]


def test_mongo_introspect_closes_its_client_when_the_read_fails(monkeypatch):
    """Plan / introspect on an unreachable or refusing MongoDB: pre-fix the
    client (2 threads per server) was closed only on success and lived on
    until garbage collection noticed it."""
    import connectors.mongodb_common as common
    from services.schema_introspect import _introspect_mongodb

    closed: list[bool] = []

    class _Db:
        def list_collection_names(self):
            raise RuntimeError("ServerSelectionTimeoutError: no servers")

    class _Client:
        def __getitem__(self, name):
            return _Db()

        def close(self):
            closed.append(True)

    monkeypatch.setattr(common, "guarded_mongo_client", lambda *a, **k: _Client())
    out = _introspect_mongodb(host="db.example.com", port=27017, database="d", table="t")
    assert out["ok"] is False
    assert closed == [True]
