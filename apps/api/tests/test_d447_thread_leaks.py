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
        kwargs["heartbeatFrequencyMS"] = 500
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
    own monitor threads, for the life of the process. A client only ever
    leased is closed when it leaves the cache; one handed out plainly is
    dropped, not closed (a caller may still iterate it), and its threads end
    with its last reference (review round)."""
    import gc

    monkeypatch.setenv("DATAFLOW_MONGO_CLIENT_CACHE_MAX", "4")
    monkeypatch.setenv("DATAFLOW_MONGO_CLIENT_IDLE_SECONDS", "0")
    port = _refused_port()
    before = _pymongo_threads()
    leased = []
    for i in range(12):
        with quick_mongo.mongo_client_lease(f"mongodb://127.0.0.1:{port}/d447_cache_{i}") as c:
            leased.append(c)
    mine = [k for k in quick_mongo._mongo_client_cache if f":{port}/d447_cache_" in k]
    assert len(mine) <= 4, f"{len(mine)} cached clients (limit 4)"
    dropped = [c for c in leased if not any(quick_mongo._mongo_client_cache.get(k) is c for k in mine)]
    assert dropped and all(quick_mongo._client_is_closed(c) for c in dropped)
    plain = [quick_mongo._mongo_client(f"mongodb://127.0.0.1:{port}/d447_plain_{i}") for i in range(8)]
    assert not any(quick_mongo._client_is_closed(c) for c in plain)
    del plain, leased, dropped
    gc.collect()
    assert _settle(before + 4 * 2, seconds=30) <= before + 4 * 2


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


# -- the connector executor when no thread can start -------------------------------


def test_connector_pool_recovers_after_threads_could_not_start(monkeypatch):
    """Pre-fix a call whose worker thread could not start stayed counted as in
    flight for its workspace: after six of them every later connector call of
    that workspace was refused "already has 6 connector calls in flight", even
    once threads were free again, until a restart (AC-5)."""
    from services import platform_capacity
    from services.connector_executor import ConnectorExecutor

    platform_capacity.reset_for_tests()
    pool = ConnectorExecutor()
    real_start = threading.Thread.start

    def no_thread(self, *a, **k):
        if self.name.startswith("connector-io"):
            raise RuntimeError("can't start new thread")
        return real_start(self, *a, **k)

    monkeypatch.setattr(threading.Thread, "start", no_thread)
    ran: list[int] = []
    for i in range(pool.workspace_max + 2):
        with pytest.raises(RuntimeError) as caught:
            pool.run("test_connector", lambda i=i: ran.append(i), workspace="ws1", seconds=1,
                     describe_timeout=lambda: "late")
        # Named as Datawrap's capacity, never as the workspace's own calls.
        assert "already has" not in str(caught.value)
    assert platform_capacity.health(spawn_check=False)["exhausted"] == ["worker threads"]

    monkeypatch.setattr(threading.Thread, "start", real_start)
    assert pool.run("test_connector", lambda: "ok", workspace="ws1", seconds=5,
                    describe_timeout=lambda: "late") == "ok"
    time.sleep(0.2)
    # The calls refused while no thread could start never run late.
    assert ran == []
    pool._pool.shutdown(wait=False)


# -- the transfer pool when no thread can start -------------------------------------


class _Leases:
    def __init__(self) -> None:
        self.held: set[str] = set()

    def acquire(self, job_id, ttl_seconds=60):
        self.held.add(job_id)
        return True

    def get_fence(self, job_id):
        return 1

    def release(self, job_id, fence=None):
        self.held.discard(job_id)


@pytest.fixture
def transfer_pool(monkeypatch):
    from services import lease_heartbeat, transfer_scheduler

    leases = _Leases()
    monkeypatch.setattr(lease_heartbeat, "start_lease_heartbeat", lambda *_a, **_k: (lambda: None))
    monkeypatch.setattr(transfer_scheduler, "_lease_store", leases)
    monkeypatch.setattr(transfer_scheduler, "_executor", None)
    monkeypatch.setattr(transfer_scheduler, "_shutdown", False)
    monkeypatch.setenv("DATAFLOW_TRANSFER_WORKERS", "2")
    yield transfer_scheduler, leases
    executor = transfer_scheduler._executor
    if executor is not None:
        executor.shutdown(wait=True, cancel_futures=True)
    transfer_scheduler._executor = None


def test_a_job_refused_for_want_of_a_thread_never_runs_later(transfer_pool, monkeypatch):
    """Pre-fix the job's work item stayed queued after ``submit`` raised and its
    lease was released: it ran later, unleased, when the next job started a
    worker thread (a second writer for a job the orphan sweep may resubmit)."""
    from services import platform_capacity

    platform_capacity.reset_for_tests()
    scheduler, leases = transfer_pool
    real_start = threading.Thread.start

    def no_thread(self, *a, **k):
        if self.name.startswith("df-transfer-"):
            raise RuntimeError("can't start new thread")
        return real_start(self, *a, **k)

    monkeypatch.setattr(threading.Thread, "start", no_thread)
    ran: list[str] = []
    with pytest.raises(RuntimeError) as caught:
        scheduler.submit("job-refused", lambda: ran.append("refused"))
    assert "Datawrap" in str(caught.value)
    assert "job-refused" not in leases.held

    monkeypatch.setattr(threading.Thread, "start", real_start)
    assert scheduler.submit("job-next", lambda: ran.append("next") or "ok").result(5) == "ok"
    time.sleep(0.2)
    assert ran == ["next"]


# -- /api/v1/health names the exhausted resource (AC-3) and recovers (AC-5) ----------


@pytest.fixture
def health_client(monkeypatch):
    from fastapi.testclient import TestClient

    from services import platform_capacity
    from src.main import app

    platform_capacity.reset_for_tests()
    yield TestClient(app)
    platform_capacity.reset_for_tests()


def test_health_is_degraded_while_no_thread_can_start(health_client, monkeypatch):
    """Round 82/83: /api/v1/health said "healthy" for eight hours while every
    job failed "can't start new thread"."""
    from services import platform_capacity

    real_start = platform_capacity._start_probe

    def no_probe_thread():
        raise RuntimeError("can't start new thread")

    monkeypatch.setattr(platform_capacity, "_start_probe", no_probe_thread)
    body = health_client.get("/api/v1/health").json()
    assert body["status"] == "degraded", body
    assert body["ready"] is False
    assert "worker threads" in body["platform_capacity"]["exhausted"]
    assert "worker thread" in body["detail"] and "Datawrap" in body["detail"]

    monkeypatch.setattr(platform_capacity, "_start_probe", real_start)
    monkeypatch.setenv("DATAFLOW_RESOURCE_FAILURE_WINDOW_SECONDS", "0.2")
    time.sleep(0.3)
    platform_capacity._SPAWN_CHECK["at"] = 0.0  # the cached probe answer has aged out
    body = health_client.get("/api/v1/health").json()
    assert body["status"] == "healthy", body


def test_health_is_degraded_near_the_thread_budget_and_new_work_is_refused(health_client, monkeypatch):
    from services import platform_capacity

    monkeypatch.setenv("DATAFLOW_THREAD_BUDGET", str(max(2, threading.active_count())))
    body = health_client.get("/api/v1/health").json()
    assert body["status"] == "degraded"
    assert "near the limit" in body["detail"]
    with pytest.raises(platform_capacity.PlatformCapacityExhausted, match="Datawrap is out of worker threads"):
        platform_capacity.ensure_thread_capacity("test_connector")
    monkeypatch.setenv("DATAFLOW_THREAD_BUDGET", "100000")
    monkeypatch.setenv("DATAFLOW_RESOURCE_FAILURE_WINDOW_SECONDS", "0")
    assert health_client.get("/api/v1/health").json()["status"] == "healthy"
    ready = health_client.get("/health/ready").json()
    assert ready["platform_capacity"]["ok"] is True


# -- a login opened while its endpoint scope was closing ---------------------------------


def test_a_session_opened_after_its_scope_closed_is_not_orphaned():
    """A plan's probe that outlived the plan (abandoned at the deadline, still
    logging in) finished its SFTP login after the scope had closed every
    session it knew. Pre-fix that login was added to the dead scope's list and
    never closed: its paramiko transport thread ran for as long as the server
    kept the connection."""
    import contextvars

    from services import endpoint_session

    closed: list[str] = []
    opening = threading.Event()
    finish = threading.Event()

    class _Login:
        def close(self):
            closed.append("login")

    def slow_login():
        opening.set()
        finish.wait(5)
        return _Login()

    got: dict = {}
    with endpoint_session.endpoint_session_scope(["sftp"]):
        ctx = contextvars.copy_context()

        def probe():
            try:
                got["pair"] = ctx.run(
                    endpoint_session.borrow, "sftp", ("h", 22), slow_login, shared=True
                )
            except RuntimeError as exc:  # the scope's tool call is over
                got["error"] = exc

        worker = threading.Thread(target=probe, daemon=True)
        worker.start()
        assert opening.wait(5)
    finish.set()  # the scope is closed; the late login lands now
    worker.join(5)
    assert closed == ["login"], got
    assert "error" in got and "pair" not in got
