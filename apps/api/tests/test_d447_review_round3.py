"""D447 round 3: the reviewer's adversarial probes, then the further round-3 tests.

Each failed against d01ad6a8b except the walk-generator probe (fixed in round 2)."""
from __future__ import annotations

import gc
import os
import threading
import time
import types

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")


# --- Floor: is there still a global ceiling on abandoned helpers? -----------

def test_r3_floor_global_total_is_bounded_by_ceiling(monkeypatch):
    """100 workspaces each with a hung slow target: total abandoned helpers
    (= threads stuck forever) should stay near abandoned_helper_max()."""
    from services import platform_capacity as pc

    monkeypatch.setenv("DATAFLOW_ABANDONED_HELPER_MAX", "32")
    pc.reset_for_tests()
    hang = threading.Event()
    try:
        for i in range(100):
            for _ in range(3):
                pc.run_bounded("export-target-probe", lambda: hang.wait(60), seconds=0.005,
                               limit=2, scope=f"ws-{i}")
        total = pc._total_abandoned()
        alive = sum(1 for t in threading.enumerate() if t.name == "df-export-target-probe")
        assert total <= pc.abandoned_helper_max() * 2, (total, alive)
    finally:
        hang.set()
        time.sleep(0.3)
        pc.reset_for_tests()


def test_r3_concurrent_burst_in_one_workspace_respects_its_cap(monkeypatch):
    """20 concurrent calls of one workspace against a hung target, limit 2:
    in-flight helpers are not counted, so all pass the slot check."""
    from services import platform_capacity as pc

    pc.reset_for_tests()
    hang = threading.Event()
    try:
        barrier = threading.Barrier(20)

        def call():
            barrier.wait()
            pc.run_bounded("export-target-probe", lambda: hang.wait(60), seconds=0.5,
                           limit=2, scope="ws-burst")

        ts = [threading.Thread(target=call) for _ in range(20)]
        for t in ts:
            t.start()
        for t in ts:
            t.join(10)
        assert pc._ABANDONED.get(("export-target-probe", "ws-burst"), 0) <= 2, dict(pc._ABANDONED)
    finally:
        hang.set()
        time.sleep(0.3)
        pc.reset_for_tests()


# --- Validate: two tenants with hung sources freeze Validate for everyone ---

def test_r3_two_hung_tenants_do_not_block_a_third_tenants_validate(monkeypatch):
    import services.plan_preflight_job as ppj
    import services.transfer_plan_service as tps
    import services.transfer_plan_store as store

    ppj.reset_plan_preflight_jobs()
    monkeypatch.setattr(ppj, "_POOL", None)
    release = threading.Event()
    ws_of = {"a1": "ws-a", "a2": "ws-a", "b1": "ws-b", "b2": "ws-b", "c1": "ws-c"}

    def fake_run(plan_id, **_k):
        if plan_id != "c1":
            release.wait(30)  # a source that never answers, no progress heartbeat
        return {"ok": True}

    monkeypatch.setattr(tps, "run_plan_preflight", fake_run)
    monkeypatch.setattr(store, "get_plan", lambda pid: types.SimpleNamespace(
        workspace_id=ws_of[pid], row_count_estimate=0))
    monkeypatch.setattr(ppj, "bound_allows", lambda _w: True, raising=False)
    try:
        for pid in ("a1", "a2", "b1", "b2"):
            ppj.start_plan_preflight_job(pid)
        time.sleep(0.3)
        other = ppj.start_plan_preflight_job("c1")
        time.sleep(2.0)
        with ppj._LOCK:
            job = ppj._BY_RUN[other["run_id"]]
            status, phase = job["status"], job.get("phase")
        assert status == "complete", (status, phase)
    finally:
        release.set()
        time.sleep(0.5)
        ppj.reset_plan_preflight_jobs()


def test_r3_superseded_walk_generator_is_closed_promptly(monkeypatch):
    """ValidateSuperseded raised at a heartbeat: the source walk's finally
    (close_table_scan, spool release) must run when the run ends, not at GC."""
    import services.plan_preflight_job as ppj
    import services.transfer_plan_service as tps
    import services.transfer_plan_store as store

    ppj.reset_plan_preflight_jobs()
    monkeypatch.setattr(ppj, "_POOL", None)
    closed = threading.Event()
    go = threading.Event()

    def walk():
        try:
            i = 0
            while True:
                i += 1
                yield {"n": i}
                time.sleep(0.01)
        finally:
            closed.set()

    def fake_run(plan_id, **_k):
        if go.is_set():
            return {"ok": True}
        rows = walk()
        for row in rows:
            ppj.report_plan_preflight_progress(plan_id, rows_scanned=row["n"])
        return {"ok": True}

    monkeypatch.setattr(tps, "run_plan_preflight", fake_run)
    monkeypatch.setattr(store, "get_plan", lambda pid: types.SimpleNamespace(
        workspace_id="ws-a", row_count_estimate=0))
    monkeypatch.setattr(ppj, "bound_allows", lambda _w: True, raising=False)
    gc_was = gc.isenabled()
    gc.disable()
    try:
        first = ppj.start_plan_preflight_job("p")
        time.sleep(0.3)
        go.set()
        second = ppj.start_plan_preflight_job("p")
        assert closed.wait(3), "walk generator was not closed when its run was superseded"
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            with ppj._LOCK:
                s1 = ppj._BY_RUN[first["run_id"]]["status"]
                s2 = ppj._BY_RUN[second["run_id"]]["status"]
            if s2 != "running":
                break
            time.sleep(0.05)
        assert (s1, s2) == ("superseded", "complete"), (s1, s2)
    finally:
        if gc_was:
            gc.enable()
        ppj.reset_plan_preflight_jobs()


# --- Shared heartbeat: a slow on_lost runs on the single beater thread -------

class _Store:
    def __init__(self, bad: str) -> None:
        self.bad = bad
        self.beats: dict[str, list[float]] = {}
        self.lock = threading.Lock()

    def heartbeat(self, job_id, ttl_seconds=None, fence=None):  # noqa: ANN001
        if job_id == self.bad:
            raise ConnectionError("this lease's document is unreachable")
        with self.lock:
            self.beats.setdefault(job_id, []).append(time.monotonic())
        return True


def test_r3_slow_on_lost_of_one_lease_does_not_lose_healthy_leases(monkeypatch):
    """One lease expires (its beats error); its on_lost is a store write that
    takes 4 s (slow store). Healthy leases (TTL 3, beat 1 s) must not be
    declared lost meanwhile."""
    import services.worker_leases as wl
    from services.lease_heartbeat import start_lease_heartbeat

    monkeypatch.setattr(wl, "active_fence", lambda _j: None, raising=False)
    store = _Store("bad")
    lost: list[str] = []

    def slow_lost():
        lost.append("bad")
        time.sleep(4.0)

    stops = [start_lease_heartbeat(store, "bad", ttl_seconds=2, interval_seconds=0.5, fence=1,
                                   on_lost=slow_lost, shared=True)]
    for i in range(5):
        stops.append(start_lease_heartbeat(
            store, f"ok{i}", ttl_seconds=3, interval_seconds=1.0, fence=1,
            on_lost=lambda i=i: lost.append(f"ok{i}"), shared=True))
    try:
        time.sleep(8.0)
        assert lost == ["bad"], lost
    finally:
        for s in stops:
            s()


def test_r3_sync_validate_of_a_plan_is_not_stopped_by_a_superseded_async_run(monkeypatch):
    """POST /preflight without async_run runs run_plan_preflight on a request
    thread (no _CURRENT). Its progress heartbeat falls back to the plan's
    entry in _RUNNING; if that entry is a superseded async run still holding
    its worker, ValidateSuperseded (a BaseException) is raised into the
    synchronous request path."""
    import services.plan_preflight_job as ppj
    import services.transfer_plan_service as tps
    import services.transfer_plan_store as store

    ppj.reset_plan_preflight_jobs()
    monkeypatch.setattr(ppj, "_POOL", None)
    release = threading.Event()

    def fake_run(plan_id, **_k):
        release.wait(30)  # hung source, no progress heartbeat
        return {"ok": True}

    monkeypatch.setattr(tps, "run_plan_preflight", fake_run)
    monkeypatch.setattr(store, "get_plan", lambda pid: types.SimpleNamespace(
        workspace_id="ws-a", row_count_estimate=0))
    monkeypatch.setattr(ppj, "bound_allows", lambda _w: True, raising=False)
    try:
        ppj.start_plan_preflight_job("p")
        time.sleep(0.2)
        ppj.start_plan_preflight_job("p")  # Studio re-post: the first is superseded
        box: dict = {}

        def sync_request_thread():
            try:
                ppj.report_plan_preflight_progress("p", rows_scanned=10, phase="scanning")
            except BaseException as exc:  # noqa: BLE001
                box["exc"] = exc

        t = threading.Thread(target=sync_request_thread)
        t.start()
        t.join(5)
        assert "exc" not in box, f"sync Validate path got {type(box.get('exc')).__name__}"
    finally:
        release.set()
        time.sleep(0.5)
        ppj.reset_plan_preflight_jobs()


# --- Round 3, further: a queued Validate run has a deadline; stop never waits
# --- out a hung beat ---------------------------------------------------------


def test_r3_a_validate_run_that_waits_past_its_deadline_ends_with_the_reason(monkeypatch):
    import services.plan_preflight_job as ppj
    import services.transfer_plan_service as tps
    import services.transfer_plan_store as store

    ppj.reset_plan_preflight_jobs()
    monkeypatch.setattr(ppj, "_POOL", None)
    monkeypatch.setenv("DATAFLOW_VALIDATE_QUEUE_WAIT_SECONDS", "0.5")
    release = threading.Event()

    def fake_run(plan_id, **_k):
        release.wait(30)
        return {"ok": True}

    monkeypatch.setattr(tps, "run_plan_preflight", fake_run)
    monkeypatch.setattr(store, "get_plan", lambda pid: types.SimpleNamespace(
        workspace_id="ws-a", row_count_estimate=0))
    monkeypatch.setattr(ppj, "bound_allows", lambda _w: True, raising=False)
    try:
        for pid in ("a1", "a2"):  # the workspace's share, both hung
            ppj.start_plan_preflight_job(pid)
        waiting = ppj.start_plan_preflight_job("a3")
        time.sleep(0.8)
        view = ppj.get_plan_preflight_job("a3", waiting["run_id"])
        assert view["status"] == "failed", view
        assert view.get("reason") == "queued_timeout", view
        assert "could not start this Validate run" in view["error"]
    finally:
        release.set()
        time.sleep(0.5)
        ppj.reset_plan_preflight_jobs()


def test_r3_a_lease_stop_does_not_wait_out_a_hung_beat():
    """stop() waited on the lease's lock while a store call hung, so the job's
    completion waited as long as the store did."""
    from services.lease_heartbeat import start_lease_heartbeat

    hang = threading.Event()
    calls: list[int] = []

    class _HangingStore:
        def heartbeat(self, *_a, **_k):
            calls.append(1)
            if len(calls) > 1:
                hang.wait(30)
            return True

    stop = start_lease_heartbeat(_HangingStore(), "hung-beat", ttl_seconds=30, interval_seconds=0.2,
                                 fence=1, shared=True)
    try:
        deadline = time.monotonic() + 5
        while len(calls) < 2 and time.monotonic() < deadline:
            time.sleep(0.02)
        assert len(calls) >= 2  # a beat is now hung inside the store call
        stopper = threading.Thread(target=stop, daemon=True)
        started = time.monotonic()
        stopper.start()
        stopper.join(6)
        assert not stopper.is_alive(), "stop() waited out a hung store call"
        assert time.monotonic() - started < 6
    finally:
        hang.set()
