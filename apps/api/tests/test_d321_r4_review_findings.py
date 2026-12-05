"""D321 round 4: the delta review of 4ab3269d2, as regression tests.

1. ``interrupt_connections`` ran the driver's interrupt under the global
   ownership lock that every pooled checkout and checkin takes: a blocking
   ``cancel()`` (python-oracledb) stalled every checkout in the process for
   as long as it blocked, and the event loop that ran it. Ownership now ends
   under the lock with an "interrupting" mark, the driver call runs outside
   it (off the loop), and a checkout of that one connection waits for it and
   is discarded by its pool.
2. "Tenants without stuck calls keep the base workers" was false: three
   tenants whose bursts all hung left a healthy tenant 1 of 8 calls, and a
   tenant with a single stuck call was refused for good. Once stuck calls
   hold half the replacement workers every share shrinks to half the free
   workers, with a floor.
3. A store write slower than the commit grace still contradicted the
   answer: the saved test's late success landed after the deadline's
   failure, and a client that went away during the grace skipped the
   abandon. The saved test's write is a compare-and-set on its stamp; a
   Validate run saved past the grace is withdrawn.
4. The per-loop pool watcher held its loop: every ``asyncio.run`` in a
   worker thread leaked its loop.
5. The MCP connector pool let one workspace fill it with stuck calls.
6. Refusal copy said "1 calls".
"""

from __future__ import annotations

import asyncio
import collections
import gc
import os
import sys
import threading
import time
from pathlib import Path

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

httpx = pytest.importorskip("httpx")
sa = pytest.importorskip("sqlalchemy")

_TESTS = Path(__file__).resolve().parent
if str(_TESTS) not in sys.path:
    sys.path.insert(0, str(_TESTS))

from tenancy_world import EDITOR_A, tenancy_world  # noqa: E402,F401

from tests.test_d321_api_pool_isolation import _client, _router, placed  # noqa: E402,F401
from tests.test_d321_r2_connection_ownership import live_pg  # noqa: E402,F401
from tests.test_d321_r2_review_findings import fresh_lane  # noqa: E402,F401
from tests.test_d321_r3_review_findings import (  # noqa: E402
    _bound,
    _hang,
    _route,
    _saved_connector,
    _stored_badge,
)


def _outcomes(results) -> collections.Counter:
    return collections.Counter(r if isinstance(r, str) else type(r).__name__ for r in results)


class _SlowCancelConn:
    """A driver connection with no socket whose ``cancel()`` blocks (a thick-driver break)."""

    def __init__(self, seconds: float) -> None:
        self.seconds = seconds
        self.cancelled_at: float | None = None

    def cancel(self) -> None:
        self.cancelled_at = time.monotonic()
        time.sleep(self.seconds)


def _private_engine(cfg: dict):
    url = sa.engine.URL.create(
        "postgresql+psycopg2", username=cfg["username"], password=cfg["password"],
        host=cfg["host"], port=int(cfg["port"]), database=cfg["database"],
    )
    return sa.create_engine(url, pool_size=1, max_overflow=0, pool_pre_ping=True)


# -- 1. a blocking driver interrupt stalls nothing else -----------------------


def test_a_blocking_driver_cancel_never_stalls_other_checkouts_or_the_loop(live_pg, fresh_lane):  # noqa: F811
    """Probe N1: a lane call abandoned at its deadline holds a connection whose
    cancel() blocks 3 s; a transfer job checks connections out and in meanwhile."""
    from src.ai.copilot.tool_deadline import register_connection

    eng = _private_engine(live_pg)
    with eng.connect() as c:
        c.execute(sa.text("select 1"))
    fake = _SlowCancelConn(3.0)
    stop = threading.Event()
    latencies: list[tuple[float, float]] = []

    def job() -> None:  # outside any tool call
        while not stop.is_set():
            t = time.monotonic()
            with eng.connect() as c:
                c.execute(sa.text("select 1"))
            latencies.append((t, time.monotonic() - t))
            time.sleep(0.02)

    def body():
        register_connection(fake)
        time.sleep(4.0)
        return "late"

    async def main():
        lags: list[float] = []

        async def ticker() -> None:
            while not stop.is_set():
                t = time.monotonic()
                await asyncio.sleep(0.05)
                lags.append(time.monotonic() - t - 0.05)

        tick = asyncio.create_task(ticker())
        answer = await _route("r4n1", body, 0.5, "n1@x.example")
        await asyncio.sleep(1.5)
        stop.set()
        await tick
        return answer, max(lags)

    worker = threading.Thread(target=job)
    worker.start()
    try:
        answer, lag = asyncio.run(main())
    finally:
        stop.set()
        worker.join(30)
        eng.dispose()
    assert fake.cancelled_at is not None, "the abandoned call's connection was never interrupted"
    during = [d for t, d in latencies if t <= fake.cancelled_at + 3 and t + d >= fake.cancelled_at]
    worst = max(during or [0.0])
    print(f"\nD321r4[1] answer={answer} job checkouts during the cancel={len(during)} "
          f"worst={worst:.3f}s event-loop lag max={lag:.3f}s")
    assert answer == "deadline"
    assert len(during) >= 10, during
    assert worst < 0.5, f"a job checkout waited {worst:.2f}s on another connection's cancel()"
    assert lag < 1.0, f"the event loop stalled {lag:.2f}s while the driver's cancel() blocked"


def test_a_connection_drawn_while_it_is_interrupted_is_discarded_not_handed_out(live_pg):  # noqa: F811
    """Ownership check, checkin and checkout again all happen while the
    interrupt's driver call runs: the job that draws that connection waits for
    the interrupt and gets a fresh session, never the shut one."""
    from src.ai.copilot import tool_deadline as td

    eng = _private_engine(live_pg)
    progress = td._Progress(limit=30)
    held = threading.Event()
    checked_in = threading.Event()
    in_interrupt = threading.Event()
    release = threading.Event()
    out: dict = {}

    def call() -> None:
        with td.deadline_scope(30, progress):
            with eng.connect() as c:
                out["call_pid"] = c.execute(sa.text("select pg_backend_pid()")).scalar()
                held.set()
                in_interrupt.wait(10)
        checked_in.set()

    def job() -> None:
        checked_in.wait(10)
        started = time.monotonic()
        try:
            with eng.connect() as c:
                out["job_pid"] = c.execute(sa.text("select pg_backend_pid()")).scalar()
            out["job"] = "ok"
        except Exception as exc:  # noqa: BLE001
            out["job"] = f"{type(exc).__name__}: {str(exc).splitlines()[0]}"
        out["job_seconds"] = time.monotonic() - started

    real = td._interrupt_connection

    def slow_interrupt(entry):
        in_interrupt.set()
        release.wait(10)  # the driver call is still running
        return real(entry)

    threads = [threading.Thread(target=call), threading.Thread(target=job)]
    threads[0].start()
    held.wait(10)
    td._interrupt_connection = slow_interrupt
    try:
        interrupter = threading.Thread(target=td.interrupt_connections, args=(progress,))
        interrupter.start()
        threads[1].start()
        checked_in.wait(10)
        time.sleep(0.5)  # the job is drawing the connection being interrupted
        release.set()
        interrupter.join(10)
        for t in threads:
            t.join(15)
    finally:
        td._interrupt_connection = real
        release.set()
        eng.dispose()
    print(f"\nD321r4[1b] {out}")
    assert out.get("job") == "ok", out
    assert out.get("job_pid") != out.get("call_pid"), "the interrupted session was handed to the job"


# -- 2. shares shrink under pressure; a healthy tenant keeps a floor ----------


def test_tenants_whose_systems_hang_leave_a_floor_for_a_healthy_tenant(fresh_lane):  # noqa: F811
    """Probe N5: tenant A leaves one stuck call; B, C and D each send a burst of
    10 that all hang; then healthy tenant E sends 8 and A sends 2 more."""
    lane = fresh_lane.get_lane()
    gate = threading.Event()

    async def burst(actor: str, prefix: str, n: int = 10) -> collections.Counter:
        return _outcomes(await asyncio.gather(
            *[_route(f"{prefix}{i % 2}", _hang(gate), 0.3, actor) for i in range(n)],
            return_exceptions=True,
        ))

    async def main():
        out: dict = {"A_one_stuck": await burst("a@x.example", "r4a", 1)}
        for actor, prefix in (("b@x.example", "r4b"), ("c@x.example", "r4c"), ("d@x.example", "r4d")):
            out[actor] = await burst(actor, prefix)
        out["stuck"] = lane.snapshot()["stuck_workers"]
        out["E"] = _outcomes(await asyncio.gather(
            *[_route(f"r4e{i % 2}", lambda: time.sleep(0.2) or "ok", 5, "e@x.example") for i in range(8)],
            return_exceptions=True,
        ))
        out["A_again"] = _outcomes(await asyncio.gather(
            *[_route("r4a9", lambda: "ok", 5, "a@x.example") for _ in range(2)], return_exceptions=True
        ))
        gate.set()
        return out

    try:
        out = asyncio.run(main())
    finally:
        gate.set()
    floor = getattr(lane, "pressure_floor", 3)  # a fifth of the 16 workers
    print(f"\nD321r4[2] {out} floor={floor}")
    assert out["E"]["ok"] >= floor, out["E"]
    assert out["A_again"]["ok"] >= 1, ("a tenant with one stuck call is refused for others' stuck calls", out)
    assert out["stuck"] < 2 * lane.max_workers - floor, out


# -- 3. a late write never contradicts the answer -----------------------------


def test_a_saved_test_write_slower_than_the_grace_never_overwrites_the_deadline_failure(
    tenancy_world, monkeypatch, fresh_lane  # noqa: F811
):
    """Probe N4 (grace shortened): the probe passes before the deadline, its
    success write outlives the grace and lands after the route's failure."""
    import services.connector_probe as probe_mod
    from src.ai.copilot import tool_deadline

    sr = _router("saved_connectors_router")
    monkeypatch.setenv("DATAFLOW_SAVED_TEST_DEADLINE_SECONDS", "0.5")
    monkeypatch.setattr(tool_deadline, "COMMIT_GRACE_SECONDS", 0.5)
    world = tenancy_world
    cid = _saved_connector(world, "grace-pg")
    writes: list = []

    def slowed(real):
        def write(connector_id, ok, **kw):
            if ok:
                time.sleep(1.5)  # longer than the grace
            writes.append(ok)
            return real(connector_id, ok, **kw)
        return write

    monkeypatch.setattr(sr, "mark_tested", slowed(sr.mark_tested))
    if hasattr(sr, "mark_tested_if_newer"):
        monkeypatch.setattr(sr, "mark_tested_if_newer", slowed(sr.mark_tested_if_newer))
    monkeypatch.setattr(
        probe_mod, "probe_saved_connector", lambda *a, **k: (time.sleep(0.3), (True, "Connected", {}))[1]
    )
    answer = world.a.post(f"/api/v1/connectors/saved/{cid}/test").json()
    time.sleep(2.0)  # the late write has landed (or been refused)
    stored = _stored_badge(world, cid)
    print(f"\nD321r4[3] answer={answer.get('success')} stored={stored} writes={writes}")
    assert answer.get("success") is False
    assert True in writes, "the slow success write never ran"
    assert stored is False, ("the deadline answered 'failed'; a late success turned the badge green", stored)


def test_a_validate_run_saved_after_the_grace_is_withdrawn(placed, monkeypatch):  # noqa: F811
    from services.preflight_run_store import get_preflight_run, save_preflight_run
    from src.ai.copilot import tool_deadline

    pr = _router("preflight_router")
    monkeypatch.setenv("DATAFLOW_PREFLIGHT_DEADLINE_SECONDS", "1")
    monkeypatch.setattr(tool_deadline, "ANSWER_RESERVE_SECONDS", 0.1)
    monkeypatch.setattr(tool_deadline, "COMMIT_GRACE_SECONDS", 0.5)
    late: dict = {}

    def passes_then_saves_slowly(body, http_request):
        time.sleep(0.8)  # the gates pass just before the deadline
        if not tool_deadline.begin_commit():
            return {"passed": False}
        saved = save_preflight_run({"passed": True, "gates": [], "blockers": []}, source_label="r4")
        late["run_id"] = saved["run_id"]
        time.sleep(1.2)  # ... and the save is acknowledged long after the grace
        return saved

    monkeypatch.setattr(pr, "_run_preflight_blocking", passes_then_saves_slowly)
    r = _client().post("/api/v1/preflight/run", json={
        "columns": ["ID"], "mappings": [{"source": "ID", "target": "ID"}],
        "source_kind": "database", "source_type": "postgresql", "source_table": "t",
        "source_config": {"type": "postgresql", "host": "127.0.0.1", "port": 1, "database": "x",
                          "username": "u", "password": "p"},
        "dest_kind": "file_export", "dest_type": "csv", "sync_mode": "full_refresh_append",
    })
    time.sleep(1.5)
    stored = get_preflight_run(late.get("run_id", ""))
    print(f"\nD321r4[3b] answer passed={r.json().get('passed')} late run passed="
          f"{(stored or {}).get('passed')} superseded={(stored or {}).get('superseded')}")
    assert r.status_code == 200, r.text[:300]
    assert r.json().get("passed") is False
    assert stored is not None
    assert stored.get("passed") is False, ("a passing run outlived the 'blocked' answer", stored)


def test_a_client_that_goes_away_during_the_grace_still_abandons_and_interrupts(fresh_lane):  # noqa: F811
    from src.ai.copilot.tool_deadline import committing, register_connection

    lane = fresh_lane.get_lane()
    conn = _SlowCancelConn(0.0)
    done = threading.Event()

    def writes_at_the_deadline():
        register_connection(conn)
        time.sleep(0.25)
        with committing():
            time.sleep(2.0)  # a store write
        done.set()
        return "committed"

    async def main():
        task = asyncio.create_task(_route("r4c", writes_at_the_deadline, 0.3, "c@x.example"))
        await asyncio.sleep(0.6)  # past the deadline, inside the grace
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        await asyncio.sleep(0.3)
        return lane.snapshot()

    snap = asyncio.run(main())
    print(f"\nD321r4[3c] stuck={snap['stuck_workers']} in_flight={snap['in_flight']} "
          f"interrupted={conn.cancelled_at is not None}")
    done.wait(5)
    assert snap["stuck_workers"] == 1, ("a call whose client left during the grace was not abandoned", snap)
    assert conn.cancelled_at is not None, "its connections were not interrupted"


# -- 4. a closed event loop takes its watcher with it -------------------------


def test_the_pool_watcher_of_a_closed_loop_is_released():
    """Probe N2. Only the loops this test runs are counted (D321 r5): a loop
    another test left behind (an AnyIO worker thread, a finished
    run_in_threadpool task) is not this module's to release."""
    import weakref

    from services import api_pool_health

    loops: list = []
    watchers: list = []

    async def once():
        api_pool_health.health()
        loop = asyncio.get_running_loop()
        loops.append(weakref.ref(loop))
        watchers.append(weakref.ref(api_pool_health._WATCHERS[loop]))
        await asyncio.sleep(0.05)

    for _ in range(25):
        asyncio.run(once())
    gc.collect()
    alive_loops = sum(1 for ref in loops if ref() is not None)
    alive_watchers = sum(1 for ref in watchers if ref() is not None)
    print(f"\nD321r4[4] of 25 loops run here: loops alive={alive_loops} watchers alive={alive_watchers}")
    assert len(loops) == 25 and len(watchers) == 25
    assert alive_loops == 0 and alive_watchers == 0, (alive_loops, alive_watchers)


# -- 5. the MCP connector pool: one workspace cannot fill it ------------------


def test_one_workspace_cannot_fill_the_mcp_pool_with_stuck_calls(monkeypatch):
    """Probe N6: seven waves of six calls to a dead host from one workspace."""
    from services import connector_executor
    from src.ai.copilot.tool_deadline import run_with_deadline

    monkeypatch.delenv("DATAFLOW_CONNECTOR_POOL_WORKERS", raising=False)
    monkeypatch.delenv("DATAFLOW_CONNECTOR_WORKSPACE_MAX", raising=False)
    connector_executor.reset_for_tests()
    gate = threading.Event()

    def wave(ws: str, n: int) -> list:
        res: list = []

        def one() -> None:
            with _bound(ws, "dead@x.example"):
                res.append(run_with_deadline(
                    "sample_connector_object", lambda: gate.wait(60) and "late",
                    lambda m: "deadline:" + m[:40], seconds=0.3,
                ))

        threads = [threading.Thread(target=one) for _ in range(n)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(10)
        return res

    try:
        for _ in range(7):
            wave("r4-mcp-dead", 6)
        executor = connector_executor.get_executor()
        snap = executor.snapshot()
        with _bound("r4-mcp-other", "ok@x.example"):
            other = run_with_deadline(
                "sample_connector_object", lambda: "ok", lambda m: "refused:" + m[:90], seconds=5
            )
        print(f"\nD321r4[5] stuck={snap['stuck_workers']} max={snap['max_workers']} other={other}")
        assert other == "ok", other
        assert snap["stuck_workers"] <= executor.max_workers, snap
    finally:
        gate.set()
        time.sleep(0.3)
        connector_executor.reset_for_tests()


# -- 6. refusal copy counts correctly ------------------------------------------


def test_refusal_copy_says_one_call_not_one_calls(fresh_lane):  # noqa: F811
    from services.connector_executor import ConnectorShareExceeded
    from services.connector_lane import _busy

    texts = [
        str(_busy(ConnectorShareExceeded("x", scope="workspace", held=1), "Validate")),
        str(_busy(ConnectorShareExceeded("x", scope="tenant", stuck=True, held=1, past_deadline=1), "Validate")),
        str(_busy(ConnectorShareExceeded("x", scope="tenant", stuck=True, held=2, past_deadline=1), "Validate")),
    ]
    print("\nD321r4[6] " + " | ".join(texts))
    for text in texts:
        assert "1 calls" not in text and "1 of them past their" not in text, text
    assert "1 call waiting" in texts[0], texts[0]
    assert "those calls" not in texts[0] and "those calls" not in texts[1], texts[:2]
    from services.connector_executor import _calls, _past_deadline

    assert _calls(1) == "1 connector call" and _calls(2) == "2 connector calls"
    assert "1 connector call past its deadline" in _past_deadline(1)
