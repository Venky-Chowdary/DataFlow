"""D447 review round: the fixes the independent review asked for, as tests.

Each test failed on b451033cb (the first D447 round) and passes after:

* the public ``/api/v1/health`` body never carries a failure's text (a
  tenant's table, host or address can be in it);
* the MongoDB client cache never closes a client a caller still holds;
* reading an old "can't start new thread" finding, or one job's
  ``MemoryError``, does not mark the process unready, and the health probe
  never waits on a thread;
* the platform-failure rows note states only counted rows, and nothing
  "stays" after a rollback / restore;
* concurrent save-time probes each get their answer (only abandoned ones are
  bounded, per workspace);
* the API claim loop survives a pool that cannot start a thread;
* ``OrderedChunkRunner`` stops and joins its reader after a failed chunk;
* queued scheduler jobs share one heartbeat thread;
* Validate runs, the Accept probe and the export bucket probe are bounded;
* a request that reached its route is not told "nothing reached them";
* the cgroup pids limit is this process's own (v1 / v2) and its parents'.
"""

from __future__ import annotations

import os
import socket
import sqlite3
import threading
import time
import types
import uuid
from pathlib import Path

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")


@pytest.fixture(autouse=True)
def _fresh_capacity():
    from services import platform_capacity

    platform_capacity.reset_for_tests()
    yield
    platform_capacity.reset_for_tests()


# -- 1. the public health body carries no failure text ---------------------------------

_TENANT_TEXT = (
    "Could not read the source `payroll_2026` on acme-prod-db (10.20.30.40:3306): "
    "can't start new thread"
)


def _assert_no_tenant_text(body: str) -> None:
    for secret in ("payroll_2026", "acme-prod-db", "10.20.30.40"):
        assert secret not in body, body[:600]


def test_public_health_body_does_not_echo_a_tenants_error_text():
    from fastapi.testclient import TestClient

    from services.error_taxonomy import classify
    from src.main import app

    classify(RuntimeError(_TENANT_TEXT))
    _assert_no_tenant_text(TestClient(app).get("/api/v1/health").text)  # no credentials


def test_a_live_failure_is_published_as_resource_and_age_only(caplog):
    """Pre-fix ``note_failure`` kept ``str(exc)[:200]`` and ``reason`` echoed it."""
    import logging

    from fastapi.testclient import TestClient

    from services import platform_capacity
    from src.main import app

    caplog.set_level(logging.ERROR, logger="services.platform_capacity")
    platform_capacity.note_failure(platform_capacity.THREADS, RuntimeError(_TENANT_TEXT))
    client = TestClient(app)
    for path in ("/api/v1/health", "/health", "/health/ready"):
        body = client.get(path).text
        _assert_no_tenant_text(body)
    health = client.get("/api/v1/health").json()
    assert health["status"] == "degraded"
    assert health["detail"].startswith("Datawrap ran out of worker threads")
    # The text is in the server log, under a reference.
    record = next(r for r in caplog.records if "payroll_2026" in r.getMessage())
    assert "reference" in record.getMessage()


# -- 2. the MongoDB client cache never closes a client in use --------------------------


def _conn(i: int) -> str:
    return (
        f"mongodb://user{i}:s3cr3t{i}@mongo-{i}.example.com:27017/db"
        "?serverSelectionTimeoutMS=200&connectTimeoutMS=200"
    )


@pytest.fixture
def mc(monkeypatch):
    import connectors.mongodb_common as common
    import services.egress_guard as eg

    monkeypatch.setattr(eg, "assert_connector_dial_allowed", lambda *a, **k: None)
    common.reset_client_cache_for_tests()
    made: list = []
    real_new = common._new_mongo_client

    def tracked(conn_str):
        client = real_new(conn_str)
        made.append(client)
        return client

    monkeypatch.setattr(common, "_new_mongo_client", tracked)
    yield common
    for client in made:
        try:
            client.close()
        except Exception:  # noqa: BLE001
            pass
    common.reset_client_cache_for_tests()


def test_cache_eviction_never_closes_a_client_still_in_use(mc, monkeypatch):
    """A digest / read-back iterating one find() for >15 min never re-asks the
    cache; 33 other connection strings asked for meanwhile evicted and CLOSED
    the client under it (default settings)."""
    clock = [10_000.0]
    monkeypatch.setattr(mc, "time", types.SimpleNamespace(monotonic=lambda: clock[0]))
    held = mc._mongo_client(_conn(0))  # a long continuity digest holds this
    clock[0] += 1200.0  # 20 minutes into iterating its cursor
    for i in range(1, 34):
        mc._mongo_client(_conn(i))
    assert not mc._client_is_closed(held), "the cache closed a client a running caller still holds"
    # It left the cache (the one idle entry past the limit), but was not closed.
    assert _conn(0) not in mc._mongo_client_cache


def test_a_leased_client_is_kept_while_leased_and_closed_on_its_last_release(mc, monkeypatch):
    monkeypatch.setenv("DATAFLOW_MONGO_CLIENT_CACHE_MAX", "1")
    monkeypatch.setenv("DATAFLOW_MONGO_CLIENT_IDLE_SECONDS", "0")
    with mc.mongo_client_lease(_conn(0)) as leased:
        for i in range(1, 4):
            with mc.mongo_client_lease(_conn(i)):
                pass
        assert mc._mongo_client_cache.get(_conn(0)) is leased  # never dropped mid-lease
        assert not mc._client_is_closed(leased)
    # Released and idle: the next client pushes it out and, never handed out
    # plainly, it is closed (its monitor threads end) instead of lingering.
    with mc.mongo_client_lease(_conn(9)):
        pass
    assert _conn(0) not in mc._mongo_client_cache
    assert mc._client_is_closed(leased)


def test_close_mongo_client_waits_for_the_last_lease(mc):
    with mc.mongo_client_lease(_conn(5)) as leased:
        mc.close_mongo_client(_conn(5))
        assert not mc._client_is_closed(leased)
    assert mc._client_is_closed(leased)


def test_cache_eviction_logs_no_password(mc, monkeypatch, caplog):
    import logging

    monkeypatch.setenv("DATAFLOW_MONGO_CLIENT_CACHE_MAX", "1")
    monkeypatch.setenv("DATAFLOW_MONGO_CLIENT_IDLE_SECONDS", "0")
    caplog.set_level(logging.DEBUG)
    for i in range(4):
        mc._mongo_client(_conn(i))
    for i in range(4, 8):
        with mc.mongo_client_lease(_conn(i)):
            pass
    assert "s3cr3t" not in caplog.text


def test_concurrent_get_returns_one_live_client(mc):
    got: list = []
    barrier = threading.Barrier(8)

    def ask():
        barrier.wait()
        got.append(mc._mongo_client(_conn(99)))

    ts = [threading.Thread(target=ask) for _ in range(8)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    assert all(not mc._client_is_closed(c) for c in got)
    assert len({id(c) for c in got}) == 1


def test_the_long_mongo_readers_hold_a_lease(monkeypatch):
    """continuity digest, read-back, reconcile source pages, dedupe and the
    cursor-order probe lease their client for as long as they iterate."""
    import connectors.mongodb_common as common

    seen: list[int] = []
    made: list = []

    def _leases() -> int:
        return sum(common.client_lease_count(c) for c in made)

    class _Coll:
        def find(self, *_a, **_k):
            seen.append(_leases())
            return self

        def sort(self, *_a, **_k):
            return self

        def batch_size(self, *_a, **_k):
            return self

        def limit(self, *_a, **_k):
            return self

        def __iter__(self):
            return iter([])

        def count_documents(self, *_a, **_k):
            return 0

        def aggregate(self, *_a, **_k):
            seen.append(_leases())
            return []

        def find_one(self, *_a, **_k):
            return None

    class _Db(dict):
        def __getitem__(self, _name):
            return _Coll()

    class _Client(dict):
        def __getitem__(self, _name):
            return _Db()

    monkeypatch.setattr(common, "_new_mongo_client", lambda _c: made.append(_Client()) or made[-1])
    common.reset_client_cache_for_tests()
    try:
        from services import continuity_digest, dedupe_postwrite, reconciliation_readback

        continuity_digest._mongodb({"host": "h", "database": "d"}, "t")
        reconciliation_readback.verify_mongodb_collection(host="h", database="d", table_name="t")
        dedupe_postwrite._mongo_duplicate_keys({"host": "h", "database": "d"}, "t", ["k"])
        assert seen and all(n >= 1 for n in seen), seen
        assert made and _leases() == 0  # every lease released
    finally:
        common.reset_client_cache_for_tests()


# -- 3. health degrades only on a live failure, never waits on a thread ----------------


@pytest.mark.parametrize(
    "stored",
    [
        "Datawrap couldn't identify the cause of this failure. The database said: "
        "can't start new thread",
        "Interrupted: resubmitting it failed (can't start new thread)",
    ],
)
def test_reading_an_old_finding_does_not_mark_the_pod_unready(stored):
    from services import platform_capacity
    from services.finding_remedy import connection_error_code

    connection_error_code("", stored)  # approvals inbox GET re-derives the remedy
    health = platform_capacity.health(spawn_check=False)
    assert health["ok"], health["reason"]


def test_one_jobs_memory_error_does_not_unready_the_api():
    from services import platform_capacity
    from services.error_handling import humanize_transfer_failure
    from services.error_taxonomy import classify

    classify(MemoryError(), side="source")  # one job's oversized document
    humanize_transfer_failure(MemoryError(), side="source")
    health = platform_capacity.health(spawn_check=False)
    assert health["ok"], health["reason"]


def test_health_liveness_status_code_is_200_when_degraded():
    from fastapi.testclient import TestClient

    from services import platform_capacity
    from src.main import app

    platform_capacity.note_failure(platform_capacity.THREADS, "can't start new thread")
    client = TestClient(app)
    live = client.get("/api/v1/health")
    assert live.status_code == 200
    assert live.json()["status"] == "degraded"
    assert client.get("/health/ready").status_code == 503


def test_the_health_probe_never_waits_on_a_thread(monkeypatch):
    """Pre-fix the 5 s spawn check joined its probe thread (up to 1 s) on the
    event loop of ``/health``."""
    from services import platform_capacity

    joins: list[str] = []
    real_join = threading.Thread.join

    def watched_join(self, *a, **k):
        joins.append(self.name)
        return real_join(self, *a, **k)

    monkeypatch.setattr(threading.Thread, "join", watched_join)
    health = platform_capacity.health()
    assert health["ok"]
    assert joins == []


# -- 4. the rows note states counted rows only ------------------------------------------


def _fail_with(exc, *, records_processed=29, request=None):
    from tests.test_property2_golden_path_never_blocked import _FakeMongo

    from src.transfer.job_failure import _fail_runtime_job

    class Mongo(_FakeMongo):
        def update_job_fields(self, *a, **k):
            return True

    fake = Mongo()
    job_id = "rev447" + uuid.uuid4().hex[:10]
    fake.update_job_status(job_id, "running", records_processed=records_processed, phase="writing")
    _fail_runtime_job(fake, job_id, exc, request=request)
    return str((fake.get_job(job_id) or {}).get("error") or "")


def _pts_request(sync_mode="overwrite"):
    from src.transfer.models import EndpointConfig, TransferRequest

    return TransferRequest(
        source=EndpointConfig(kind="database", format="qdrant", table="pts"),
        destination=EndpointConfig(kind="database", format="postgresql", table="pts"),
        sync_mode=sync_mode,
    )


def test_rows_note_does_not_contradict_a_restored_overwrite():
    from src.transfer.engine_finish import OVERWRITE_RESTORED_NOTE

    exc = RuntimeError("can't start new thread")
    exc.failed_batch_undo_note = OVERWRITE_RESTORED_NOTE
    exc.destination_restored = True
    exc.write_rolled_back = True
    text = _fail_with(exc, request=_pts_request())
    assert "stay there" not in text, text
    assert OVERWRITE_RESTORED_NOTE in text, text


def test_rows_note_never_states_the_progress_meter_as_committed(monkeypatch):
    """The meter said 29; nothing counted the destination: the number is unknown."""
    import src.transfer.job_failure as jf

    monkeypatch.setattr(jf, "_measure_unmeasured_cancel", lambda *_a, **_k: None)
    text = _fail_with(RuntimeError("can't start new thread"), request=_pts_request("full_refresh_append"))
    assert "29 row(s)" not in text, text
    assert "could not be established" in text, text


def test_rows_note_states_the_counted_rows():
    exc = RuntimeError("can't start new thread")
    exc.destination_rows_by_run = 17
    text = _fail_with(exc, request=_pts_request("full_refresh_append"))
    assert "17 row(s) this run had already committed are in the destination pts (postgresql)" in text


_PG = dict(host="127.0.0.1", port=5432, dbname="dataflow", user="dataflow", password="dataflow")


def _pg_up() -> bool:
    try:
        with socket.create_connection((_PG["host"], _PG["port"]), timeout=1.5):
            return True
    except OSError:
        return False


@pytest.mark.skipif(not _pg_up(), reason="PostgreSQL not reachable")
@pytest.mark.parametrize("sync_mode", ["overwrite", "full_refresh_append", "upsert"])
def test_a_postgres_write_that_fails_mid_load_states_what_the_table_holds(
    sync_mode, tmp_path: Path, monkeypatch
):
    """SQLite -> PostgreSQL, 50,000 rows in 20,000-row batches; the third batch
    fails on Datawrap's thread exhaustion. Pre-fix the job said "40,000 /
    20,000 row(s) ... stay there" from the progress meter while the overwrite
    had dropped its table and the upsert had restored the old one."""
    import re

    import psycopg2

    import connectors.postgresql_writer as pw
    import services.sync_cursor as sc
    import src.transfer.engine as engine_mod
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest
    from tests.test_property2_golden_path_never_blocked import _FakeMongo

    monkeypatch.setenv("DATAFLOW_CONFINE_LOCAL_FILES", "0")
    monkeypatch.setenv("DATAFLOW_SQLITE_PG_COPY", "0")  # the batched row path
    monkeypatch.setenv("DATAFLOW_EGRESS_ALLOWLIST", "127.0.0.0/8,::1/128")
    fake = _FakeMongo()
    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: fake)
    monkeypatch.setattr(sc, "STORE_PATH", tmp_path / "sync_cursors.json")
    monkeypatch.setattr(sc, "_mongo_cursors", lambda: None)
    src = tmp_path / "src.sqlite"
    with sqlite3.connect(src) as conn:
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
        conn.executemany("INSERT INTO t VALUES (?, ?)", [(i, f"v{i}") for i in range(50_000)])
    real_write = pw.write_mapped_rows
    calls = {"n": 0}

    def third_batch_has_no_thread(*a, **k):
        calls["n"] += 1
        if calls["n"] == 3:
            raise RuntimeError("can't start new thread")
        return real_write(*a, **k)

    monkeypatch.setattr(pw, "write_mapped_rows", third_batch_has_no_thread)
    table = "d447_mid_" + uuid.uuid4().hex[:8]
    pg = psycopg2.connect(**_PG)
    pg.autocommit = True
    cur = pg.cursor()
    before = 0
    if sync_mode != "overwrite":
        cur.execute(f'CREATE TABLE public."{table}" (id BIGINT PRIMARY KEY, v TEXT)')
        cur.execute(f'INSERT INTO public."{table}" VALUES (-1, \'x\'), (-2, \'y\')')
        before = 2
    try:
        job_id = "d447" + uuid.uuid4().hex[:12]
        fake.update_job_status(job_id, "pending", transfer_request={})
        request = TransferRequest(
            source=EndpointConfig(kind="database", format="sqlite", database=str(src), table="t"),
            destination=EndpointConfig(
                kind="database", format="postgresql", host=_PG["host"], port=_PG["port"],
                database=_PG["dbname"], username=_PG["user"], password=_PG["password"],
                table=table, schema="public",
            ),
            sync_mode=sync_mode, skip_preflight=True, validation_mode="strict",
        )
        result = UniversalTransferEngine().execute_tracked(request, job_id)
        assert result.success is False
        assert calls["n"] == 3
        cur.execute("SELECT to_regclass(%s)", (f'public."{table}"',))
        exists = cur.fetchone()[0] is not None
        now = 0
        if exists:
            cur.execute(f'SELECT count(*) FROM public."{table}"')
            now = cur.fetchone()[0]
        by_run = now - before
        error = str((fake.get_job(job_id) or {}).get("error") or "")
        assert "Datawrap platform failure" in error, error
        stated = re.search(r"([\d,]+) row\(s\) this run had already committed", error)
        if by_run:
            assert stated and int(stated.group(1).replace(",", "")) == by_run, (by_run, error)
            assert "stay there" in error
        else:
            assert not stated and "stay there" not in error, (by_run, error)
    finally:
        cur.execute(f'DROP TABLE IF EXISTS public."{table}"')
        pg.close()


# -- 5. concurrent save-time probes each get their answer ------------------------------


def _patch_catalog_without_key(monkeypatch, delay: float = 0.6):
    import services.procedure_source as ps
    import services.source_schema_authority as ssa
    import src.transfer.endpoint_intelligence as ei

    ep = types.SimpleNamespace(extra={})
    monkeypatch.setattr(ssa, "_saved_source_endpoint", lambda *a, **k: ep)
    monkeypatch.setattr(ps, "is_callable_source", lambda *_a, **_k: False)

    def slow_catalog(_endpoint):
        time.sleep(delay)  # a healthy but not instant catalog read
        return {"columns": [{"name": "id"}, {"name": "v"}], "primary_key_columns": []}

    monkeypatch.setattr(ei, "introspect_endpoint", slow_catalog)


def _together(n: int, fn) -> list:
    out: list = []
    barrier = threading.Barrier(n)

    def one():
        barrier.wait()
        out.append(fn())

    ts = [threading.Thread(target=one) for _ in range(n)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    return out


def test_upsert_key_door_refuses_every_concurrent_keyless_save(monkeypatch):
    """Six saves at once of an upsert on a table with no key: each is refused
    (422), not waved through as "unknown" because four probes were running."""
    from services.upsert_key_door import UpsertKeyRequired, assert_upsert_key_resolvable

    _patch_catalog_without_key(monkeypatch)

    def save():
        try:
            assert_upsert_key_resolvable(
                sync_mode="upsert", source_connector_id="c1", source_table="orders",
            )
            return "ALLOWED"
        except UpsertKeyRequired:
            return "refused"

    outcomes = _together(6, save)
    assert outcomes.count("refused") == 6, outcomes


def test_schedule_source_probe_finds_missing_tables_under_concurrency(monkeypatch):
    import services.dest_precount as dp
    from services import schedule_source_probe as ssp

    def slow_missing(*_a, **_k):
        time.sleep(0.6)
        return False

    monkeypatch.setattr(dp, "destination_table_exists", slow_missing)
    answers = _together(6, lambda: ssp._bounded_exists("postgresql", {}, "public", "gone"))
    assert answers.count(False) == 6, answers


def test_abandoned_probes_of_one_workspace_do_not_block_another(monkeypatch):
    from services import platform_capacity

    hung = threading.Event()
    try:
        for _ in range(3):
            result = platform_capacity.run_bounded(
                "probe", lambda: hung.wait(30), seconds=0.01, limit=2, scope="ws-slow"
            )
            assert not result[0]
        assert result.why == "busy"  # its own two abandoned probes hold its slots
        other = platform_capacity.run_bounded("probe", lambda: "ok", seconds=2, limit=2, scope="ws-b")
        assert tuple(other) == (True, "ok")
    finally:
        hung.set()


def test_abandoned_probes_stop_at_the_global_ceiling(monkeypatch):
    from services import platform_capacity

    monkeypatch.setenv("DATAFLOW_ABANDONED_HELPER_MAX", "3")
    hung = threading.Event()
    try:
        for ws in ("a", "b", "c"):
            platform_capacity.run_bounded("probe", lambda: hung.wait(30), seconds=0.01, limit=4, scope=ws)
        # Round 2: a quiet workspace is served however full the ceiling is ...
        served = platform_capacity.run_bounded("probe", lambda: "ok", seconds=0.5, limit=4, scope="d")
        assert tuple(served) == (True, "ok")
        # ... one already holding its floor of hanging checks is refused, and told it is the server.
        platform_capacity.run_bounded("probe", lambda: hung.wait(30), seconds=0.01, limit=4, scope="a")
        refused = platform_capacity.run_bounded("probe", lambda: "ok", seconds=0.05, limit=4, scope="a")
        assert refused.why == "server_busy"
        assert "on this server" in platform_capacity.busy_reason(refused.why, "the check")
    finally:
        hung.set()
    deadline = time.monotonic() + 5
    while platform_capacity.health(spawn_check=False)["bounded_helpers"] and time.monotonic() < deadline:
        time.sleep(0.02)
    # A slot freed: the next caller is served, after waiting for it if need be.
    assert tuple(platform_capacity.run_bounded("probe", lambda: 1, seconds=2, limit=4, scope="d")) == (True, 1)


def test_a_schedule_probe_without_a_slot_says_so(monkeypatch):
    from services import schedule_source_probe as ssp

    monkeypatch.setattr(ssp, "_connector_cfg", lambda *_a: {"type": "postgresql", "name": "Warehouse"})
    monkeypatch.setattr(ssp, "_bounded_exists", lambda *_a: (setattr(ssp._WHY, "value", "busy"), None)[1])
    probe = ssp.probe_schedule_source({"source_connector_id": "c1", "source_table": "public.orders"})
    assert probe.status == ssp.UNKNOWN
    assert "still waiting on earlier checks" in probe.detail
    assert "did not answer within" not in probe.detail


# -- 6. the API claim loop survives a submit without a thread ---------------------------


def test_api_claim_loop_survives_a_submit_without_a_thread(monkeypatch):
    import services.worker_fleet as wf

    ran: list[str] = []

    class NoThreadPool:
        def submit(self, fn, *a, **k):
            # ThreadPoolExecutor queues the item before the thread start fails.
            queued.append((fn, a, k))
            raise RuntimeError("can't start new thread")

    queued: list = []
    released: list[str] = []
    requeued: list[str] = []

    class Store:
        worker_id = "w"

        def __init__(self, *_a, **_k):
            pass

        def release(self, job_id, *_a, **_k):
            released.append(job_id)
            return True

    claims = iter(["j1", "j2", None, None, None, None, None, None])
    monkeypatch.setattr(wf, "WorkerLeaseStore", Store)
    monkeypatch.setattr(wf, "fleet_executor", lambda cap: NoThreadPool())
    monkeypatch.setattr(wf, "reclaim_stale_claims", lambda *a, **k: 0)
    monkeypatch.setattr(wf, "claim_next_job", lambda *a, **k: next(claims, None))
    monkeypatch.setattr(wf, "_requeue_claimed_row", lambda jid, _w: requeued.append(jid))
    stop = threading.Event()
    errors: list[BaseException] = []

    def loop():
        try:
            wf.run_fleet_loop(lambda jid: ran.append(jid), poll_seconds=0.01, stop_event=stop,
                              max_inflight=2, drain_seconds=0.1)
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    t = threading.Thread(target=loop, daemon=True)
    t.start()
    time.sleep(2.0)
    alive = t.is_alive()
    stop.set()
    t.join(5)
    assert alive and not errors, errors
    # Each refused job went back on the queue with its lease released ...
    assert requeued == ["j1", "j2"] and released == ["j1", "j2"]
    # ... and its queued work item, if the pool runs it later, does nothing.
    for fn, a, k in queued:
        fn(*a, **k)
    assert ran == []


def test_health_reports_a_dead_claim_loop(monkeypatch):
    from fastapi.testclient import TestClient

    import services.worker_fleet as wf
    from src.main import app

    dead = threading.Thread(target=lambda: None)
    dead.start()
    dead.join()
    monkeypatch.setattr(wf, "_api_claim_thread", dead)
    body = TestClient(app).get("/api/v1/health").json()
    assert body["status"] == "degraded"
    assert "claim loop has stopped" in body["detail"]
    monkeypatch.setattr(wf, "_api_claim_thread", None)
    assert TestClient(app).get("/api/v1/health").json()["status"] == "healthy"


# -- 7. OrderedChunkRunner after a failed chunk -----------------------------------------


def test_ordered_chunk_runner_reader_does_not_outlive_a_failed_run():
    """A chunk that fails ends the run; the reader parked on a full prefetch
    queue must not stay alive (one leaked thread + open source per failed job)."""
    from services.parallel_chunks import OrderedChunkRunner

    before = {t.ident for t in threading.enumerate()}
    closed: list[bool] = []

    def items():
        try:
            for i in range(10_000):
                yield i, i
        finally:
            closed.append(True)

    def process(idx, item):
        if idx == 3:
            raise ValueError("duplicate key")
        return item

    got: list[int] = []
    outcome: list[BaseException] = []

    def drive():
        try:
            with OrderedChunkRunner(max_workers=2, max_prefetch=2) as runner:
                for idx, _ in runner.run(items(), process):
                    got.append(idx)
        except BaseException as exc:  # noqa: BLE001
            outcome.append(exc)

    driver = threading.Thread(target=drive, daemon=True)
    driver.start()
    driver.join(15)
    assert not driver.is_alive(), "the run never ended after its chunk failed"
    assert outcome and isinstance(outcome[0], ValueError)
    # The committed prefix, in order, never past the gap. Chunk 2 may be
    # aborted before it starts when chunk 3 fails first (under load), so the
    # prefix can be shorter than [0, 1, 2]; it is never out of order or past 2.
    assert got == [0, 1, 2][: len(got)], got
    time.sleep(0.3)
    leaked = [t for t in threading.enumerate() if t.ident not in before and t.is_alive()]
    assert not leaked, leaked
    assert closed == [True]  # the source was released


def test_ordered_chunk_runner_consumer_that_stops_early_leaks_nothing():
    from services.parallel_chunks import OrderedChunkRunner

    before = {t.ident for t in threading.enumerate()}
    with OrderedChunkRunner(max_workers=2, max_prefetch=2) as runner:
        for idx, _ in runner.run(((i, i) for i in range(10_000)), lambda i, it: it):
            if idx == 5:
                break
    time.sleep(0.3)
    leaked = [t for t in threading.enumerate() if t.ident not in before and t.is_alive()]
    assert not leaked, leaked


# -- 8. queued scheduler jobs share one heartbeat thread --------------------------------


class _Leases:
    def __init__(self):
        self.held: set[str] = set()
        self.beats: dict[str, int] = {}

    def acquire(self, job_id, ttl_seconds=60):
        self.held.add(job_id)
        return True

    def get_fence(self, job_id):
        return 1

    def heartbeat(self, job_id, ttl_seconds=60, fence=None):
        self.beats[job_id] = self.beats.get(job_id, 0) + 1
        return job_id in self.held

    def release(self, job_id, fence=None):
        self.held.discard(job_id)


def test_threads_stay_flat_while_fifty_jobs_queue_behind_busy_workers(monkeypatch):
    """Pre-fix each queued job started its own ``df-lease-<job>`` thread at submit."""
    from services import transfer_scheduler

    leases = _Leases()
    monkeypatch.setattr(transfer_scheduler, "_lease_store", leases)
    monkeypatch.setattr(transfer_scheduler, "_executor", None)
    monkeypatch.setattr(transfer_scheduler, "_shutdown", False)
    monkeypatch.setenv("DATAFLOW_TRANSFER_WORKERS", "2")
    gate = threading.Event()
    try:
        futures = [transfer_scheduler.submit("busy-0", gate.wait, 30),
                   transfer_scheduler.submit("busy-1", gate.wait, 30)]
        time.sleep(0.2)
        baseline = threading.active_count()
        for i in range(50):
            futures.append(transfer_scheduler.submit(f"queued-{i}", lambda: "ok"))
        time.sleep(0.3)
        # The shared beater's small pool, never a thread per queued job (round 2).
        from services.lease_heartbeat import BEAT_WORKERS

        assert threading.active_count() <= baseline + BEAT_WORKERS + 1, threading.active_count() - baseline
        # Every queued job's lease is still extended while it waits.
        assert all(leases.beats.get(f"queued-{i}") for i in range(50))
        gate.set()
        assert [f.result(10) for f in futures[2:]] == ["ok"] * 50
        assert [f.result(10) for f in futures[:2]] == [True, True]
        deadline = time.monotonic() + 5
        while leases.held and time.monotonic() < deadline:
            time.sleep(0.02)  # the done-callback releases right after the result
        assert not leases.held
    finally:
        gate.set()
        executor = transfer_scheduler._executor
        if executor is not None:
            executor.shutdown(wait=True, cancel_futures=True)
        transfer_scheduler._executor = None


def test_a_shared_heartbeat_reports_a_lost_lease():
    from services.lease_heartbeat import start_lease_heartbeat

    leases = _Leases()
    lost = threading.Event()
    stop = start_lease_heartbeat(leases, "gone", ttl_seconds=15, interval_seconds=0.05,
                                 on_lost=lost.set, fence=1, shared=True)
    try:
        assert lost.wait(2)  # not held: the first beat is refused
    finally:
        stop()
    leases.held.add("kept")
    stop = start_lease_heartbeat(leases, "kept", ttl_seconds=15, interval_seconds=0.05,
                                 on_lost=lambda: None, fence=1, shared=True)
    time.sleep(0.3)
    stop()
    beats = leases.beats["kept"]
    assert beats >= 3
    time.sleep(0.2)
    assert leases.beats["kept"] == beats  # no beat after stop


# -- 9. Validate runs, the Accept probe and the export bucket probe are bounded ---------


def test_plan_preflight_runs_share_a_bounded_pool_and_superseded_runs_never_start(monkeypatch):
    import services.transfer_plan_service as tps
    import services.transfer_plan_store as store
    from services import plan_preflight_job as ppj

    gate = threading.Event()
    started: list[str] = []

    def slow_preflight(plan_id, **_k):
        started.append(plan_id)
        gate.wait(10)
        return {"ok": True}

    monkeypatch.setattr(tps, "run_plan_preflight", slow_preflight)
    monkeypatch.setattr(store, "get_plan", lambda _pid: None)
    monkeypatch.setattr(ppj, "_POOL", None, raising=False)
    before = threading.active_count()
    runs = []
    try:
        for i in range(20):
            runs.append(ppj.start_plan_preflight_job(f"plan-{i % 5}"))
        time.sleep(0.3)
        assert threading.active_count() - before <= 4  # the pool's workers
    finally:
        gate.set()
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline and any(
        (ppj.get_plan_preflight_job(r["plan_id"], r["run_id"]) or {}).get("status") == "running"
        for r in runs
    ):
        time.sleep(0.05)
    states = [ppj.get_plan_preflight_job(r["plan_id"], r["run_id"]) for r in runs]
    assert all(s["status"] in {"complete", "superseded"} for s in states), states
    # Each plan's newest run completed; replaced ones that had not started never ran.
    for i in range(5):
        assert ppj.get_plan_preflight_job(f"plan-{i}")["status"] == "complete"
    assert len(started) < 20
    ppj._POOL.shutdown(wait=True)


def test_the_accept_probe_answers_at_its_deadline(monkeypatch):
    """``with ThreadPoolExecutor`` waited for the probe on exit: a 3 s silent
    source held Accept for 3 s past a 0.3 s ceiling."""
    import services.schedule_runner as sr
    from src.routers.schedules_router import _probe_source_schema_timed

    release = threading.Event()
    monkeypatch.setattr(sr, "probe_schedule_source_schema", lambda _ep: release.wait(3) and {})
    started = time.monotonic()
    try:
        with pytest.raises(TimeoutError, match="did not answer in time"):
            _probe_source_schema_timed(object(), seconds=0.3)
        assert time.monotonic() - started < 1.5
    finally:
        release.set()


def test_the_export_bucket_probe_answers_at_its_deadline_and_is_bounded(monkeypatch):
    import services.export_target as et

    release = threading.Event()

    class _Silent:
        def head_bucket(self, **_k):
            release.wait(10)

    monkeypatch.setattr(et, "target_client", lambda _t: _Silent())
    target = types.SimpleNamespace(connector_name="Lake", connector_id="c", bucket="b",
                                   workspace_id="ws1")
    before = threading.active_count()
    try:
        started = time.monotonic()
        for _ in range(2):
            with pytest.raises(ValueError, match="did not answer"):
                et.probe_bucket(target, timeout=0.1)
        for _ in range(4):  # no slot: not measured, a warning, never a refusal (round 2, item 5)
            assert "still waiting" in et.probe_bucket(target, timeout=0.1)
        assert time.monotonic() - started < 3
        assert threading.active_count() - before <= 2
    finally:
        release.set()


# -- 10. a request that reached its route; the cgroup this process is in ----------------


def test_a_route_that_did_work_then_ran_out_of_memory_is_not_told_nothing_ran():
    from fastapi.testclient import TestClient

    from src.main import app

    did: list[int] = []

    async def half_done():
        did.append(1)  # the request's side effect already happened
        raise MemoryError()

    path = "/api/v1/zz-d447-half-done"
    app.add_api_route(path, half_done, methods=["POST"])
    try:
        resp = TestClient(app, raise_server_exceptions=False).post(path)
        assert did == [1]
        assert not (resp.status_code == 503 and "nothing reached them" in resp.text), resp.text
        if resp.status_code == 503:
            body = resp.json()
            assert body["retriable"] is False and body["outcome"] == "unknown"
            assert body["reference"] in body["detail"]
            assert "Retry-After" not in resp.headers
    finally:
        app.router.routes[:] = [r for r in app.router.routes if getattr(r, "path", "") != path]


def _cgroup(tmp_path: Path, proc: str, files: dict[str, str]) -> tuple[Path, Path]:
    root = tmp_path / "sys"
    for rel, text in files.items():
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    proc_file = tmp_path / "cgroup"
    proc_file.write_text(proc)
    return proc_file, root


def test_cgroup_v2_reads_this_processes_own_cgroup_and_its_parents(tmp_path):
    from services.platform_capacity import _cgroup_pids

    proc, root = _cgroup(tmp_path, "0::/kubepods/pod1/ctr\n", {
        "pids.max": "max",
        "kubepods/pids.max": "max",
        "kubepods/pod1/pids.max": "500",  # the pod's limit binds the container
        "kubepods/pod1/pids.current": "480",
        "kubepods/pod1/ctr/pids.max": "max",
        "kubepods/pod1/ctr/pids.current": "470",
    })
    assert _cgroup_pids(proc, root) == (480, 500)


def test_cgroup_v1_reads_the_pids_controllers_path(tmp_path):
    from services.platform_capacity import _cgroup_pids

    proc, root = _cgroup(tmp_path, "12:cpu,cpuacct:/docker/abc\n7:pids:/docker/abc\n", {
        "pids/pids.max": "max",
        "pids/docker/abc/pids.max": "4096",
        "pids/docker/abc/pids.current": "100",
    })
    assert _cgroup_pids(proc, root) == (100, 4096)


def test_cgroup_without_a_limit_is_unknown(tmp_path):
    from services.platform_capacity import _cgroup_pids

    proc, root = _cgroup(tmp_path, "0::/\n", {"pids.max": "max", "pids.current": "3"})
    assert _cgroup_pids(proc, root) == (0, 0)
