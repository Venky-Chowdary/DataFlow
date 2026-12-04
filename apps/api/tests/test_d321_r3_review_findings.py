"""D321 round 3: the delta review of 2a3cb6ecb, as regression tests.

1. A saved connector test that reached its deadline answered "failed" but
   stored nothing: a dead host stayed green after a reload. The deadline now
   records the failure; a late worker may store a failure, never a success.
2. The stuck caps did not cap: a tenant at 5 stuck calls (cap 6) started a
   burst of 10 that all hung (15 stuck), two tenants held 30 of 32 lane
   threads, and a third tenant was refused. Stuck calls now count against
   the live shares (a tenant holds at most TENANT_MAX < WORKERS threads), and
   tenants that hold stuck calls are refused first when the replacement
   workers are spoken for.
3. Readiness reset on any single fast sample: a pod starved 85% of the time
   never left rotation. Verdicts now come from the share of slow samples in
   the window of an episode.
4. The checkin reset ran after the connection left the call: a reset that
   hung on a silent socket kept its lane worker, beyond the deadline's reach.
5. The deadline answer raced the worker's write: the route said "failed"
   while the badge said green. A worker writing its outcome at the deadline
   is waited for (Validate: the run and its approval likewise).
6. A heartbeat that could not start read as fast, and a sampler that died
   lost its verdicts.
7. ``interrupt_connections`` checked ownership under the lock and shut the
   socket outside it: a connection checked in and out again in between was
   shut under its new holder.
8. The Helm readiness probe had no timeout of its own.
9. ``/health/ready`` waited for the dependency checks even when its answer
   was already 503 (2.5 s under load, past the probe's timeout).
"""

from __future__ import annotations

import asyncio
import collections
import os
import socket
import sys
import threading
import time
from pathlib import Path

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

httpx = pytest.importorskip("httpx")

_TESTS = Path(__file__).resolve().parent
if str(_TESTS) not in sys.path:
    sys.path.insert(0, str(_TESTS))

from tenancy_world import EDITOR_A, tenancy_world  # noqa: E402,F401

from tests.test_d321_api_pool_isolation import LANE_ENV, _client, _router, placed  # noqa: E402,F401
from tests.test_d321_r2_review_findings import fresh_lane, ready_app  # noqa: E402,F401

POOL_ENV = (
    "DATAFLOW_API_POOL_SAMPLE_SECONDS",
    "DATAFLOW_API_POOL_PROBE_SECONDS",
    "DATAFLOW_API_POOL_NOT_READY_SECONDS",
    "DATAFLOW_API_POOL_RECOVER_SECONDS",
)


def _bound(ws: str, actor: str = ""):
    from services.workspace_filter import WorkspaceFilter, bound_workspace_filter

    return bound_workspace_filter(WorkspaceFilter.only(ws), ws, actor)


async def _route(ws: str, fn, seconds: float, actor: str = ""):
    from services import connector_lane

    with _bound(ws, actor):
        coro = connector_lane.run_connector_route(
            "probe", fn, seconds=seconds, on_timeout=lambda _m: "deadline", what="Validate"
        )
        return await asyncio.create_task(coro)


def _hang(gate: threading.Event):
    def fn():
        gate.wait(60)  # ignores interrupts: the uninterruptible shape
        return "late"

    return fn


def _fast_pool_env(monkeypatch, **values) -> None:
    from services import api_pool_health

    for name in POOL_ENV:
        monkeypatch.delenv(name, raising=False)
    for name, value in values.items():
        monkeypatch.setenv(name, str(value))
    api_pool_health._WATCHERS.clear()


def _saved_connector(world, name: str) -> str:
    created = world.a.post("/api/v1/connectors/saved", json={
        "name": name, "type": "postgresql", "role": "source", "host": "127.0.0.1", "port": 5432,
        "database": "x", "username": "u", "password": "p", "ssl": False, "schema": "public"})
    assert created.status_code in (200, 201), created.text[:300]
    return created.json().get("id") or created.json().get("connector", {}).get("id")


def _stored_badge(world, cid: str):
    listed = world.a.get("/api/v1/connectors/saved").json()
    rows = listed if isinstance(listed, list) else listed.get("connectors", [])
    return next((x for x in rows if x.get("id") == cid), {}).get("last_test_ok")


# -- 1. a timed-out saved test records the failure it answered ---------------


def test_a_timed_out_saved_test_records_the_failure_and_never_a_late_success(
    tenancy_world, monkeypatch, fresh_lane  # noqa: F811
):
    """Probe test_r1_saved_test_late_write_and_over_suppression."""
    import services.connector_probe as probe_mod

    sr = _router("saved_connectors_router")
    monkeypatch.setenv("DATAFLOW_SAVED_TEST_DEADLINE_SECONDS", "1")
    world = tenancy_world
    cid = _saved_connector(world, "dead-later-pg")
    marks: list = []
    real = sr.mark_tested_if_newer  # round 4: the saved test's writes compare-and-set
    monkeypatch.setattr(sr, "mark_tested_if_newer", lambda c, ok, **kw: (marks.append(ok), real(c, ok, **kw))[1])

    monkeypatch.setattr(probe_mod, "probe_saved_connector", lambda *a, **k: (True, "Connected", {}))
    assert world.a.post(f"/api/v1/connectors/saved/{cid}/test").json()["success"] is True
    green = _stored_badge(world, cid)

    def dead(*_a, **_k):
        time.sleep(2.0)  # the host stopped answering: past the 1 s deadline
        return False, "no answer", {}

    monkeypatch.setattr(probe_mod, "probe_saved_connector", dead)
    dead_answer = world.a.post(f"/api/v1/connectors/saved/{cid}/test").json()
    at_answer = _stored_badge(world, cid)  # before the late worker ends
    time.sleep(1.5)
    after_dead = _stored_badge(world, cid)

    def slow_ok(*_a, **_k):
        time.sleep(2.0)
        return True, "Connected", {}

    monkeypatch.setattr(probe_mod, "probe_saved_connector", slow_ok)
    slow_answer = world.a.post(f"/api/v1/connectors/saved/{cid}/test").json()
    time.sleep(1.5)
    after_slow = _stored_badge(world, cid)
    print(f"\nD321r3[1] green={green} dead: answer={dead_answer.get('success')} stored at answer="
          f"{at_answer} later={after_dead} | slow: answer={slow_answer.get('success')} "
          f"stored={after_slow} | marks={marks}")
    assert green is True
    assert dead_answer["success"] is False and at_answer is False, (dead_answer, at_answer)
    assert after_dead is False
    assert slow_answer["success"] is False and after_slow is False, (slow_answer, after_slow)
    assert True not in marks[1:], ("a late success turned the badge green behind a failed answer", marks)


# -- 2. stuck calls count against the shares; one tenant never takes the replacements


def test_stuck_calls_never_exhaust_the_replacement_workers(fresh_lane):  # noqa: F811
    """Probe test_s_two_tenants_hold_the_replacement_workers.

    Each tenant first leaves 5 calls stuck (under its stuck share of 6), then
    bursts 10 more that hang too. A third tenant then runs 6 quick calls.
    """
    lane = fresh_lane.get_lane()
    gate = threading.Event()
    peaks: dict = collections.defaultdict(int)

    def watch() -> None:
        with lane._lock:
            per_ws: dict = collections.Counter(c.workspace for c in lane._calls if not c.child)
            per_t: dict = collections.Counter(c.tenant for c in lane._calls if not c.child)
            stuck = sum(1 for c in lane._calls if c.abandoned and c.started is not None)
        for key, n in per_ws.items():
            peaks["ws:" + key] = max(peaks["ws:" + key], n)
        for key, n in per_t.items():
            peaks["t:" + key] = max(peaks["t:" + key], n)
        peaks["stuck"] = max(peaks["stuck"], stuck)

    async def wave(actor: str, spec) -> collections.Counter:
        jobs = [_route(ws, _hang(gate), 0.3, actor) for ws, n in spec for _ in range(n)]
        results = await asyncio.gather(*jobs, return_exceptions=True)
        watch()
        return collections.Counter(r if isinstance(r, str) else type(r).__name__ for r in results)

    async def main():
        out = {}
        for actor, p in (("tenant-a@x.example", "a"), ("tenant-b@x.example", "b")):
            first = await wave(actor, [(p + "1", 2), (p + "4", 2), (p + "5", 1)])
            burst = await wave(actor, [(p + "2", 6), (p + "3", 4)])
            out[actor] = (first, burst)
        third = await asyncio.gather(
            *[_route(f"c{i % 2}", lambda: time.sleep(0.2) or "ok", 5, "tenant-c@x.example") for i in range(6)],
            return_exceptions=True,
        )
        out["third"] = collections.Counter(x if isinstance(x, str) else type(x).__name__ for x in third)
        snap = lane.snapshot()
        out["final"] = {k: snap[k] for k in ("stuck_workers", "in_flight", "max_workers")}
        gate.set()
        return out

    try:
        out = asyncio.run(main())
    finally:
        gate.set()
    tenants = {k: v for k, v in peaks.items() if k.startswith("t:")}
    workspaces = {k: v for k, v in peaks.items() if k.startswith("ws:")}
    print(f"\nD321r3[2] {out} tenant peaks={tenants} workspace peaks={workspaces} stuck peak={peaks['stuck']}")
    # The bound enforced: a tenant holds at most tenant_max (< max_workers)
    # lane threads, a workspace at most workspace_max, stuck calls included.
    assert lane.tenant_max < lane.max_workers
    assert max(tenants.values()) <= lane.tenant_max, tenants
    assert max(workspaces.values()) <= lane.workspace_max, workspaces
    # Every replacement worker is never spoken for by the two stuck tenants.
    assert peaks["stuck"] <= lane.max_workers, peaks
    assert out["third"] == collections.Counter({"ok": 6}), out["third"]


# -- 3. oscillating starvation takes the pod out ------------------------------


def test_a_pod_starved_most_of_the_time_leaves_rotation(fresh_lane, ready_app, monkeypatch):  # noqa: F811
    """Probe test_h_oscillating_starvation_escapes (compressed timings)."""
    from starlette.concurrency import run_in_threadpool

    _fast_pool_env(
        monkeypatch,
        DATAFLOW_API_POOL_SAMPLE_SECONDS=0.2,
        DATAFLOW_API_POOL_PROBE_SECONDS=0.1,
        DATAFLOW_API_POOL_NOT_READY_SECONDS=3,
        DATAFLOW_API_POOL_RECOVER_SECONDS=2,
    )

    async def main():
        codes: list = []
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=ready_app), base_url="http://a") as c:
            await c.get("/health")
            started = time.monotonic()
            while time.monotonic() - started < 12:
                release = threading.Event()
                hogs = [asyncio.ensure_future(run_in_threadpool(release.wait, 10)) for _ in range(45)]
                burst = time.monotonic()
                while time.monotonic() - burst < 2.6:  # starved 2.6 s ...
                    codes.append((await c.get("/health/ready")).status_code)
                    await asyncio.sleep(0.2)
                release.set()
                await asyncio.gather(*hogs)
                await asyncio.sleep(0.45)  # ... then a short gap
        return codes

    codes = asyncio.run(main())
    print(f"\nD321r3[3] 503s {codes.count(503)} of {len(codes)}")
    assert codes.count(503) > 0, "a pod starved 85% of the time never left rotation"


# -- 4. a checkin reset on a silent socket stays interruptible ----------------


def test_a_checkin_reset_that_hangs_is_ended_by_the_calls_deadline(fresh_lane):  # noqa: F811
    """Probe test_c_checkin_reset_on_a_silent_socket_stays_interruptible (live PG)."""
    psycopg2 = pytest.importorskip("psycopg2")
    sa = pytest.importorskip("sqlalchemy")
    from conftest import pg_test_cfg

    cfg = {"type": "postgresql", **pg_test_cfg(), "ssl": False}
    try:
        psycopg2.connect(
            host=cfg["host"], port=cfg["port"], dbname=cfg["database"],
            user=cfg["username"], password=cfg["password"], connect_timeout=3,
        ).close()
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"live PostgreSQL not available: {type(exc).__name__}")
    from connectors.generic_sql import _engine
    from services import statement_budget

    statement_budget.install()
    real = statement_budget._execute

    def silent_reset(conn, statement, *, outside_transaction=False):
        if statement.startswith("RESET statement_timeout"):
            cur = conn.cursor()
            cur.execute("SET statement_timeout = 0")
            cur.execute("SELECT pg_sleep(8)")  # stands in for a socket that went silent
            cur.close()
            return None
        return real(conn, statement, outside_transaction=outside_transaction)

    def body():
        with _engine(cfg).connect() as conn:
            conn.execute(sa.text("select 1"))
        return "done"

    lane = fresh_lane.get_lane()
    assert asyncio.run(_route("wsreset", body, 10, "reset@x.example")) == "done"  # warm the engine
    statement_budget._execute = silent_reset
    try:

        async def main():
            answer = await _route("wsreset", body, 0.6, "reset@x.example")
            started = time.monotonic()
            while time.monotonic() - started < 6 and lane.snapshot()["stuck_workers"]:
                await asyncio.sleep(0.1)
            return answer, round(time.monotonic() - started, 1), lane.snapshot()["stuck_workers"]

        answer, freed_in, stuck = asyncio.run(main())
    finally:
        statement_budget._execute = real
        _engine(cfg).dispose()
    print(f"\nD321r3[4] answer={answer} worker freed {freed_in}s after the answer, stuck={stuck}")
    assert answer == "deadline"
    assert stuck == 0 and freed_in < 3, ("the hung checkin reset kept its lane worker", freed_in, stuck)


# -- 5. the deadline answer and the stored state never disagree ---------------


def test_a_saved_test_writing_at_the_deadline_is_waited_for(tenancy_world, monkeypatch, fresh_lane):  # noqa: F811
    """Probe test_w_race_route_answers_while_worker_writes, made deterministic:
    the probe ends just before the deadline and its store write spans it."""
    import services.connector_probe as probe_mod

    sr = _router("saved_connectors_router")
    monkeypatch.setenv("DATAFLOW_SAVED_TEST_DEADLINE_SECONDS", "0.5")
    world = tenancy_world
    cid = _saved_connector(world, "race-pg")
    sr.mark_tested(cid, False)
    real = sr.mark_tested_if_newer  # round 4: the saved test's writes compare-and-set

    def slow_mark(connector_id, ok, **kw):
        if ok:
            time.sleep(0.6)  # the write is still running at the deadline
        return real(connector_id, ok, **kw)

    monkeypatch.setattr(sr, "mark_tested_if_newer", slow_mark)
    monkeypatch.setattr(
        probe_mod, "probe_saved_connector", lambda *a, **k: (time.sleep(0.3), (True, "Connected", {}))[1]
    )
    answer = world.a.post(f"/api/v1/connectors/saved/{cid}/test").json()
    time.sleep(1.0)
    stored = _stored_badge(world, cid)
    print(f"\nD321r3[5] answer={answer.get('success')} stored={stored}")
    assert answer.get("success") is stored, ("the answer and the stored badge disagree", answer, stored)


def test_a_validate_recording_its_approval_at_the_deadline_is_waited_for(placed, monkeypatch):  # noqa: F811
    from src.ai.copilot import tool_deadline

    pr = _router("preflight_router")
    monkeypatch.setenv("DATAFLOW_PREFLIGHT_DEADLINE_SECONDS", "1")
    monkeypatch.setattr(tool_deadline, "ANSWER_RESERVE_SECONDS", 0.1)
    approvals: list = []

    def quick_pass(body, http_request):
        time.sleep(0.8)  # the gates pass just before the deadline
        return {"passed": True, "gates": [], "blockers": []}

    def slow_approval(body, result):
        time.sleep(0.8)  # ... and the approval write spans it
        approvals.append(result)

    monkeypatch.setattr(pr, "_run_preflight_blocking", quick_pass)
    monkeypatch.setattr(pr, "_record_validate_approval", slow_approval)
    r = _client().post("/api/v1/preflight/run", json={
        "columns": ["ID"], "mappings": [{"source": "ID", "target": "ID"}],
        "source_kind": "database", "source_type": "postgresql", "source_table": "t",
        "source_config": {"type": "postgresql", "host": "127.0.0.1", "port": 1, "database": "x",
                          "username": "u", "password": "p"},
        "dest_kind": "file_export", "dest_type": "csv", "sync_mode": "full_refresh_append",
    })
    time.sleep(1.0)
    passed = r.json().get("passed")
    print(f"\nD321r3[5b] answer passed={passed} approvals={len(approvals)}")
    assert r.status_code == 200, r.text[:300]
    assert passed is bool(approvals), ("the Validate answer and its recorded approval disagree", passed, approvals)


# -- 6. a missing heartbeat is slow; a dead sampler keeps its verdicts ---------


def test_a_heartbeat_that_cannot_start_is_slow_and_a_restarted_sampler_keeps_the_verdict(monkeypatch):
    from services import api_pool_health

    _fast_pool_env(
        monkeypatch,
        DATAFLOW_API_POOL_SAMPLE_SECONDS=0.1,
        DATAFLOW_API_POOL_NOT_READY_SECONDS=0.6,
        DATAFLOW_API_POOL_RECOVER_SECONDS=0.6,
    )

    def no_thread(self, name):
        def start(_fn):
            raise RuntimeError("can't start new thread")

        return start

    monkeypatch.setattr(api_pool_health._Watcher, "_start", no_thread)

    async def main():
        api_pool_health.health()
        await asyncio.sleep(1.5)
        before = api_pool_health.health()
        watcher = api_pool_health._WATCHERS[asyncio.get_running_loop()]
        watcher.task.cancel()  # the sampler dies
        await asyncio.sleep(0.05)
        after = api_pool_health.health()  # ... and is restarted here
        task_alive = not api_pool_health._WATCHERS[asyncio.get_running_loop()].task.done()
        return before, after, task_alive

    before, after, task_alive = asyncio.run(main())
    pools = before["pools"]
    print(f"\nD321r3[6] before={ {k: (v['saturated'], v['starved']) for k, v in pools.items()} } "
          f"after ready={after['ready']} task alive={task_alive}")
    assert pools["threadpool"]["saturated"] and pools["threadpool"]["starved"], pools
    assert before["ready"] is False
    assert after["ready"] is False and after["pools"]["threadpool"]["starved"], after
    assert task_alive


def test_a_sample_that_raises_does_not_end_the_sampler(monkeypatch):
    from services import api_pool_health

    _fast_pool_env(monkeypatch, DATAFLOW_API_POOL_SAMPLE_SECONDS=0.05)
    calls: list = []

    def broken(self):
        calls.append(1)
        raise ValueError("boom")

    async def main():
        api_pool_health.health()
        monkeypatch.setattr(api_pool_health._Watcher, "sample", broken)
        await asyncio.sleep(0.5)
        return api_pool_health._WATCHERS[asyncio.get_running_loop()].task.done()

    done = asyncio.run(main())
    print(f"\nD321r3[6b] samples tried={len(calls)} sampler ended={done}")
    assert not done and len(calls) >= 3


# -- 7. an interrupt never shuts a connection someone else holds now ----------


class _Conn:
    """A driver connection whose socket the interrupt shuts (pymysql shape)."""

    closed = False

    def __init__(self, sock: socket.socket) -> None:
        self._sock = sock


def test_an_interrupt_never_shuts_a_connection_checked_out_again_meanwhile():
    """Between the ownership check and the shutdown, the session is checked
    in and checked out by another call that pings it: that call must never
    lose a socket its ping found alive."""
    from src.ai.copilot import tool_deadline as td

    near, far = socket.socketpair()
    conn = _Conn(near)
    old, new = td._Progress(limit=30), td._Progress(limit=30)
    seen: dict = {}

    def other_call() -> None:
        token = td._progress.set(new)
        try:
            td.register_connection(conn)  # checkout by another call
            try:
                near.sendall(b"p")
                seen["ping"] = far.recv(1) == b"p"
            except OSError:
                seen["ping"] = False
        finally:
            td._progress.reset(token)

    real = td._interrupt_connection
    other = threading.Thread(target=other_call)

    def interleaved(entry):
        other.start()
        other.join(0.5)  # the other call's checkout happens now, if it can
        return real(entry)

    token = td._progress.set(old)
    try:
        td.register_connection(conn)
    finally:
        td._progress.reset(token)
    td._interrupt_connection = interleaved
    try:
        td.interrupt_connections(old)
    finally:
        td._interrupt_connection = real
    other.join(5)
    try:
        near.sendall(b"q")
        alive = far.recv(1) == b"q"
    except OSError:
        alive = False
    finally:
        near.close()
        far.close()
    print(f"\nD321r3[7] other call's ping ok={seen.get('ping')} socket alive afterwards={alive}")
    assert not (seen.get("ping") and not alive), "a socket another call had just pinged was shut under it"


# -- 8. the readiness probe has its own timeout -------------------------------


def test_the_api_readiness_probe_has_a_short_timeout_and_a_failure_threshold():
    from tests._helm_lite import render_chart
    from tests.test_helm_chart_static import CHART, OPERATOR_CHOICE

    objects = render_chart(CHART, overrides=OPERATOR_CHOICE)
    api = next(
        o for o in objects
        if o.get("kind") == "Deployment" and o["metadata"]["name"].endswith("-api")
    )
    probe = api["spec"]["template"]["spec"]["containers"][0]["readinessProbe"]
    print(f"\nD321r3[8] readinessProbe={probe}")
    assert 1 <= int(probe.get("timeoutSeconds", 0)) <= 2, probe
    assert int(probe.get("failureThreshold", 0)) >= 2, probe


# -- 9. a pod that cannot serve answers readiness at once ---------------------


def test_readiness_answers_503_at_once_while_the_dependency_checks_are_slow(fresh_lane, monkeypatch):  # noqa: F811
    """Flake test_a_saturated_api_pool...: the 503 waited for cached_health."""
    import src.main as main_mod
    from services import api_pool_health

    def slow_checks():
        time.sleep(3.0)  # MongoDB slow under load
        return {"status": "healthy", "services": {"api": "up"}}

    starved = {
        "ok": False, "ready": False, "reason": "API threadpool starved", "probe_bound_seconds": 0.5,
        "pools": {"threadpool": {"busy": 40, "max": 40, "waiting": 5, "probe_wait_seconds": 20.0,
                                 "saturated": True, "starved": True}},
    }
    monkeypatch.setattr(main_mod.health_service, "cached_health", slow_checks)
    monkeypatch.setattr(api_pool_health, "health", lambda: starved)
    monkeypatch.setattr(main_mod, "_capacity_with_claim_loop", lambda: {"ok": True, "reason": "", "exhausted": []})
    previous = getattr(main_mod.app.state, "ready", False)
    main_mod.app.state.ready = True

    async def main():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main_mod.app), base_url="http://a") as c:
            started = time.monotonic()
            r = await c.get("/health/ready")
            return r.status_code, round(time.monotonic() - started, 2), r.json()

    try:
        status, took, body = asyncio.run(main())
    finally:
        main_mod.app.state.ready = previous
    print(f"\nD321r3[9] /health/ready {status} in {took}s")
    assert status == 503 and body["api_pool"]["ready"] is False
    assert took < 1.0, ("a starved pod's readiness waited for the dependency checks", took)
