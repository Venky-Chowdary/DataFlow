"""D321 round 5: the follow-ups of the review of 36070e339, as regression tests.

Q1. A checkout that drew a connection while another call's interrupt of it
    was still running waited ``INTERRUPT_WAIT_SECONDS`` (30 s), past the
    checking-out call's own deadline. The wait is now bounded by that
    deadline; the checkout then fails over and the pool draws another.
Q2. Every missed deadline started a raw thread for its interrupt (31 threads
    for 30 misses), and a thread that could not start answered 500. Interrupts
    now run on a small fixed pool; when it is full or no thread can start the
    caller still gets its deadline answer and the failure is recorded (D447).
Q4. The MCP pool's pressure share was per workspace: one organization over
    six workspaces left 31 calls stuck. It is keyed by organization (else the
    account) as on the lane.
"""

from __future__ import annotations

import asyncio
import collections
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

from tests.test_d321_r2_connection_ownership import live_pg  # noqa: E402,F401
from tests.test_d321_r2_review_findings import fresh_lane  # noqa: E402,F401
from tests.test_d321_r3_review_findings import _bound, _route  # noqa: E402
from tests.test_d321_r4_review_findings import _private_engine  # noqa: E402


def _outcomes(results) -> collections.Counter:
    return collections.Counter(r if isinstance(r, str) else type(r).__name__ for r in results)


# -- Q1. the wait for another call's interrupt ends at the caller's deadline --


def test_a_checkout_waits_for_an_interrupt_no_longer_than_its_own_deadline(live_pg, monkeypatch):  # noqa: F811
    from src.ai.copilot import tool_deadline as td

    monkeypatch.setattr(td, "INTERRUPT_WAIT_SECONDS", 5.0)
    eng = _private_engine(live_pg)
    first = td._Progress(limit=30)
    held, in_interrupt, release = threading.Event(), threading.Event(), threading.Event()
    out: dict = {}

    def abandoned_call() -> None:
        with td.deadline_scope(30, first):
            with eng.connect() as c:
                out["call_pid"] = c.execute(sa.text("select pg_backend_pid()")).scalar()
                held.set()
                in_interrupt.wait(10)
        # checked in: the interrupt of this connection is still running

    real = td._interrupt_connection

    def hanging_interrupt(entry):
        in_interrupt.set()
        release.wait(10)  # a driver cancel() that hangs
        return real(entry)

    caller = threading.Thread(target=abandoned_call)
    caller.start()
    held.wait(10)
    monkeypatch.setattr(td, "_interrupt_connection", hanging_interrupt)
    interrupter = threading.Thread(target=td.interrupt_connections, args=(first,))
    interrupter.start()
    caller.join(10)
    try:
        started = time.monotonic()
        with td.deadline_scope(0.6, td._Progress(limit=0.6)):  # another lane call
            try:
                with eng.connect() as c:
                    out["pid"] = c.execute(sa.text("select pg_backend_pid()")).scalar()
                out["result"] = "ok"
            except Exception as exc:  # noqa: BLE001
                out["result"] = f"{type(exc).__name__}: {str(exc).splitlines()[0]}"
        out["seconds"] = round(time.monotonic() - started, 2)
    finally:
        release.set()
        interrupter.join(10)
        eng.dispose()
    print(f"\nD321r5[Q1] {out}")
    assert out["result"] == "ok", out
    assert out["pid"] != out["call_pid"], "the connection being interrupted was handed out"
    assert out["seconds"] < 2.0, f"the checkout waited {out['seconds']}s, past its 0.6 s deadline"


# -- Q2. a fixed interrupt pool; no thread is not a 500 -----------------------


def _blocking_body(gate: threading.Event):
    from src.ai.copilot import tool_deadline as td

    class Conn:
        def cancel(self) -> None:
            gate.wait(5)  # a driver cancel() that blocks

    def body():
        td.register_connection(Conn())
        gate.wait(10)
        return "late"

    return body


def test_a_burst_of_missed_deadlines_uses_a_fixed_number_of_interrupt_threads(fresh_lane, monkeypatch):  # noqa: F811
    for name, value in (("WORKERS", 32), ("WORKSPACE_MAX", 32), ("TENANT_MAX", 31),
                        ("WORKSPACE_STUCK_MAX", 32), ("TENANT_STUCK_MAX", 31)):
        monkeypatch.setenv(f"DATAFLOW_CONNECTOR_LANE_{name}", str(value))
    fresh_lane.reset_for_tests()
    gate = threading.Event()
    body = _blocking_body(gate)
    peak = [0]

    async def main():
        stop = asyncio.Event()

        async def watch() -> None:
            while not stop.is_set():
                n = sum(1 for t in threading.enumerate() if t.name.startswith("connector-interrupt"))
                peak[0] = max(peak[0], n)
                await asyncio.sleep(0.05)

        watcher = asyncio.create_task(watch())
        answers = await asyncio.gather(
            *[_route(f"r5q2{i % 4}", body, 0.3, f"q2{i}@x.example") for i in range(30)],
            return_exceptions=True,
        )
        await asyncio.sleep(0.3)
        stop.set()
        await watcher
        return _outcomes(answers)

    try:
        answers = asyncio.run(main())
    finally:
        gate.set()
    print(f"\nD321r5[Q2a] {dict(answers)} peak interrupt threads={peak[0]}")
    assert answers == collections.Counter({"deadline": 30}), answers
    assert peak[0] <= 4, f"{peak[0]} interrupt threads for one burst"


def test_an_interrupt_thread_that_cannot_start_still_gives_the_deadline_answer(fresh_lane, monkeypatch):  # noqa: F811
    from services import platform_capacity

    gate = threading.Event()
    body = _blocking_body(gate)
    real_start = threading.Thread.start

    def no_interrupt_thread(self, *a, **k):
        if self.name.startswith("connector-interrupt"):
            raise RuntimeError("can't start new thread")
        return real_start(self, *a, **k)

    monkeypatch.setattr(threading.Thread, "start", no_interrupt_thread)

    async def one():
        try:
            return await _route("r5q2f", body, 0.3, "q2f@x.example")
        except Exception as exc:  # noqa: BLE001
            return f"{type(exc).__name__}: {exc}"

    try:
        answer = asyncio.run(one())
        recorded = platform_capacity.THREADS in platform_capacity._LAST_FAILURE
    finally:
        monkeypatch.setattr(threading.Thread, "start", real_start)
        gate.set()
        platform_capacity.reset_for_tests()
    print(f"\nD321r5[Q2b] answer={answer!r} recorded as a thread failure={recorded}")
    assert answer == "deadline", answer
    assert recorded, "the failed interrupt thread was not recorded for /health (D447)"


# -- Q4. the MCP pool's pressure share is the organization's ------------------


def test_one_account_across_six_workspaces_cannot_fill_the_mcp_pool(monkeypatch):
    """Probe Q4: one account (no organization) retries a dead host from six workspaces."""
    from services import connector_executor, connector_lane
    from src.ai.copilot.tool_deadline import run_with_deadline

    monkeypatch.delenv("DATAFLOW_CONNECTOR_POOL_WORKERS", raising=False)
    monkeypatch.delenv("DATAFLOW_CONNECTOR_WORKSPACE_MAX", raising=False)
    connector_executor.reset_for_tests()
    connector_lane.reset_for_tests()
    gate = threading.Event()

    def wave(ws: str, n: int) -> None:
        def one() -> None:
            with _bound(ws, "r5-org-user@x.example"):
                run_with_deadline("sample_connector_object", lambda: gate.wait(60) and "late",
                                  lambda m: "deadline", seconds=0.3)

        threads = [threading.Thread(target=one) for _ in range(n)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(10)

    try:
        for _ in range(4):
            for w in range(6):
                wave(f"r5-org-ws{w}", 6)
        executor = connector_executor.get_executor()
        snap = executor.snapshot()
        with _bound("r5-innocent", "r5-ok@x.example"):
            other = run_with_deadline("sample_connector_object", lambda: "ok",
                                      lambda m: "refused:" + m[:80], seconds=5)
        print(f"\nD321r5[Q4] stuck={snap['stuck_workers']} max={snap['max_workers']} innocent={other!r}")
        assert other == "ok", other
        assert snap["stuck_workers"] <= executor.max_workers, snap
    finally:
        gate.set()
        time.sleep(0.3)
        connector_executor.reset_for_tests()
        connector_lane.reset_for_tests()
