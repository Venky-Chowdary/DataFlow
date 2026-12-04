"""D447 round 4: the reviewer's probes, then a store outage longer than the TTL.

The store-error and per-job late-beat probes fail on 0caf20976; the rest pass on both."""
from __future__ import annotations

import os
import threading
import time
import types

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")


# (b0) The real WorkerLeaseStore: a transient Mongo error is a refusal, not an error.
def test_r4_real_store_heartbeat_error_is_not_reported_as_refused(monkeypatch):
    from pymongo.errors import AutoReconnect

    import services.worker_leases as wl

    class Coll:
        def find_one_and_update(self, *a, **k):
            raise AutoReconnect("primary stepped down")

    store = wl.WorkerLeaseStore("w1")
    monkeypatch.setattr(store, "_mongo_collection", lambda: Coll())
    for env in ("memory", "mongodb"):
        monkeypatch.setenv("DATAFLOW_JOB_STORE", env)
        try:
            ok = store.heartbeat("job-x", ttl_seconds=60, fence=1)
        except Exception:
            continue  # raising = "not a beat, retried soon": what lease_heartbeat expects
        assert ok is not False, f"JOB_STORE={env}: a transient store error reads as 'lease taken'"


def test_r4_one_transient_store_error_does_not_cancel_the_job(monkeypatch):
    """End to end through the shared beater: one AutoReconnect on one beat."""
    from pymongo.errors import AutoReconnect

    import services.worker_leases as wl
    from services.lease_heartbeat import start_lease_heartbeat

    monkeypatch.setattr(wl, "active_fence", lambda _j: None, raising=False)
    calls = {"n": 0}

    class Coll:
        def find_one_and_update(self, *a, **k):
            calls["n"] += 1
            if calls["n"] == 2:
                raise AutoReconnect("primary stepped down")
            return {"_id": "j"}

    store = wl.WorkerLeaseStore("w1")
    monkeypatch.setattr(store, "_mongo_collection", lambda: Coll())
    lost = []
    stop = start_lease_heartbeat(store, "j-transient", ttl_seconds=5, interval_seconds=0.3, fence=1,
                                 on_lost=lambda: lost.append(1), shared=True)
    try:
        time.sleep(2.0)
        assert not lost, "one transient store error cancelled the job as 'lease lost'"
    finally:
        stop()


# (b) A beat in flight when stop() returns must not report the lease lost.
def test_r4_late_beat_after_stop_never_reports_lost(monkeypatch):
    import services.worker_leases as wl
    from services.lease_heartbeat import start_lease_heartbeat

    monkeypatch.setattr(wl, "active_fence", lambda _j: None, raising=False)
    entered = threading.Event()

    class Store:
        n = 0

        def heartbeat(self, job_id, ttl_seconds=None, fence=None):
            Store.n += 1
            if Store.n >= 2:
                entered.set()
                time.sleep(4.0)
                return False  # the lease was released meanwhile: no match
            return True

    lost = []
    stop = start_lease_heartbeat(Store(), "j-late", ttl_seconds=30, interval_seconds=0.2, fence=1,
                                 on_lost=lambda: lost.append(1), shared=True)
    assert entered.wait(5)
    t = time.monotonic()
    stop()
    assert time.monotonic() - t < 3.0
    time.sleep(4.5)
    assert not lost, "a beat that landed after stop() reported the released lease lost"


# (c) Both df-lease-lost workers stuck: further losses queue, beats go on.
def test_r4_stuck_lost_pool_does_not_block_beats(monkeypatch):
    import services.worker_leases as wl
    from services.lease_heartbeat import start_lease_heartbeat

    monkeypatch.setattr(wl, "active_fence", lambda _j: None, raising=False)

    class Store:
        def __init__(self):
            self.beats: dict[str, list[float]] = {}

        def heartbeat(self, job_id, ttl_seconds=None, fence=None):
            if job_id.startswith("bad"):
                return False
            self.beats.setdefault(job_id, []).append(time.monotonic())
            return True

    store = Store()
    lost: list[str] = []
    started = time.monotonic()
    stops = [start_lease_heartbeat(store, f"bad{i}", ttl_seconds=3, interval_seconds=0.5, fence=1,
                                   on_lost=lambda i=i: (lost.append(f"bad{i}"), time.sleep(5.0)),
                                   shared=True) for i in range(4)]
    stops += [start_lease_heartbeat(store, f"ok{i}", ttl_seconds=3, interval_seconds=1.0, fence=1,
                                    on_lost=lambda i=i: lost.append(f"ok{i}"), shared=True)
              for i in range(5)]
    try:
        time.sleep(7.0)
        assert not [x for x in lost if x.startswith("ok")], lost
        for i in range(5):
            times = [started] + store.beats.get(f"ok{i}", [])
            assert max(b - a for a, b in zip(times, times[1:])) < 3, f"ok{i} starved"
        assert sorted(lost) == [f"bad{i}" for i in range(4)], lost  # each reported once
    finally:
        for s in stops:
            s()
    names = [t.name for t in threading.enumerate() if t.name.startswith("df-lease-lost")]
    assert len(names) <= 2, names


# (d) Hard max under a concurrent burst across many workspaces.
def test_r4_hard_max_never_exceeded_under_concurrency(monkeypatch):
    from services import platform_capacity as pc

    monkeypatch.setenv("DATAFLOW_ABANDONED_HELPER_MAX", "8")
    pc.reset_for_tests()
    hang = threading.Event()
    peak = {"n": 0}
    lock = threading.Lock()
    live = {"n": 0}

    def fn():
        with lock:
            live["n"] += 1
            peak["n"] = max(peak["n"], live["n"])
        try:
            hang.wait(30)
        finally:
            with lock:
                live["n"] -= 1

    barrier = threading.Barrier(120)

    def call(i):
        barrier.wait()
        pc.run_bounded("export-target-probe", fn, seconds=0.3, limit=2, scope=f"ws-{i % 40}")

    ts = [threading.Thread(target=call, args=(i,)) for i in range(120)]
    try:
        for t in ts:
            t.start()
        for t in ts:
            t.join(20)
        assert peak["n"] <= pc.helper_hard_max(), (peak["n"], pc.helper_hard_max())
        assert sum(pc._LIVE.values()) <= pc.helper_hard_max()
    finally:
        hang.set()
        time.sleep(0.5)
        assert sum(pc._LIVE.values()) == 0, dict(pc._LIVE)
        assert sum(pc._ABANDONED.values()) == 0, dict(pc._ABANDONED)
        pc.reset_for_tests()


def test_r4_live_released_on_exception_and_on_spawn_failure(monkeypatch):
    from services import platform_capacity as pc

    pc.reset_for_tests()

    def boom():
        raise KeyError("x")

    with pytest.raises(KeyError):
        pc.run_bounded("export-target-probe", boom, seconds=2, limit=2, scope="ws-e")
    assert sum(pc._LIVE.values()) == 0

    def no_start(self):
        raise RuntimeError("can't start new thread")

    monkeypatch.setattr(threading.Thread, "start", no_start)
    r = pc.run_bounded("export-target-probe", lambda: 1, seconds=1, limit=2, scope="ws-e")
    monkeypatch.undo()
    assert r.why == "no_thread"
    assert sum(pc._LIVE.values()) == 0, dict(pc._LIVE)
    pc.reset_for_tests()


# (e) Queue deadline: a run dispatched just at the deadline is never also ended queued_timeout.
def test_r4_queue_deadline_never_double_ends(monkeypatch):
    import services.plan_preflight_job as ppj
    import services.transfer_plan_service as tps
    import services.transfer_plan_store as store

    ppj.reset_plan_preflight_jobs()
    monkeypatch.setattr(ppj, "_POOL", None)
    monkeypatch.setattr(ppj, "queue_wait_seconds", lambda: 0.3)
    release = threading.Event()
    ends: dict[str, list[str]] = {}
    orig_end = ppj._end_locked

    def spy(job, status, **kw):
        ends.setdefault(job["run_id"], []).append(status)
        return orig_end(job, status, **kw)

    monkeypatch.setattr(ppj, "_end_locked", spy)

    def fake_run(plan_id, **_k):
        if plan_id.startswith("hang"):
            release.wait(30)
        return {"ok": True}

    monkeypatch.setattr(tps, "run_plan_preflight", fake_run)
    monkeypatch.setattr(store, "get_plan", lambda pid: types.SimpleNamespace(
        workspace_id=pid.split(":")[0] if ":" in pid else "ws-" + pid, row_count_estimate=0))
    monkeypatch.setattr(ppj, "bound_allows", lambda _w: True, raising=False)
    try:
        # fill: 4 normal + 4 reserve with hung runs from 6 workspaces
        for pid in ("hang-a1", "hang-a2"):
            pass
        hung = ["wa:hang1", "wa:hang2", "wb:hang1", "wb:hang2", "wc:hang1", "wd:hang1", "we:hang1", "wf:hang1"]
        for pid in hung:
            ppj.start_plan_preflight_job(pid)
        waiting = [ppj.start_plan_preflight_job(f"wz{i}:p") for i in range(10)]
        stop = threading.Event()

        def poller():
            while not stop.is_set():
                for w in waiting:
                    ppj.get_plan_preflight_job(f"wz{waiting.index(w)}:p", w["run_id"])

        pt = [threading.Thread(target=poller) for _ in range(3)]
        for t in pt:
            t.start()
        time.sleep(0.28)
        release.set()  # workers free up right at the deadline
        time.sleep(1.5)
        stop.set()
        for t in pt:
            t.join(5)
        double = {k: v for k, v in ends.items() if len(v) > 1}
        assert not double, double
        with ppj._LOCK:
            statuses = [ppj._BY_RUN[w["run_id"]]["status"] for w in waiting]
        assert all(s in ("complete", "failed") for s in statuses), statuses
    finally:
        release.set()
        time.sleep(0.5)
        ppj.reset_plan_preflight_jobs()


def test_r4_reserve_does_not_let_one_workspace_exceed_its_share(monkeypatch):
    import services.plan_preflight_job as ppj
    import services.transfer_plan_service as tps
    import services.transfer_plan_store as store

    ppj.reset_plan_preflight_jobs()
    monkeypatch.setattr(ppj, "_POOL", None)
    release = threading.Event()
    monkeypatch.setattr(tps, "run_plan_preflight", lambda plan_id, **_k: release.wait(30) and {"ok": True})
    monkeypatch.setattr(store, "get_plan", lambda pid: types.SimpleNamespace(
        workspace_id=pid.split(":")[0], row_count_estimate=0))
    monkeypatch.setattr(ppj, "bound_allows", lambda _w: True, raising=False)
    try:
        for pid in ("wa:1", "wa:2", "wb:1", "wb:2"):
            ppj.start_plan_preflight_job(pid)
        for i in range(6):
            ppj.start_plan_preflight_job(f"wn:{i}")
        for i in range(6):
            ppj.start_plan_preflight_job(f"wm:{i}")
        time.sleep(0.5)
        with ppj._LOCK:
            per_ws: dict[str, int] = {}
            for (ws, _p) in ppj._RUNNING:
                per_ws[ws] = per_ws.get(ws, 0) + 1
            total = len(ppj._RUNNING)
        assert max(per_ws.values()) <= ppj.WORKSPACE_MAX, per_ws
        assert total <= ppj.WORKERS + ppj.RESERVE, total
        assert per_ws.get("wn", 0) == 1 and per_ws.get("wm", 0) == 1, per_ws  # one reserve slot each
    finally:
        release.set()
        time.sleep(0.5)
        ppj.reset_plan_preflight_jobs()


def test_r4_per_job_late_beat_after_stop_never_reports_lost(monkeypatch):
    """worker_fleet's per-job heartbeat (shared=False): stop() joins for at most
    max(1, interval); a beat still in the store then lands False (released)."""
    import services.worker_leases as wl
    from services.lease_heartbeat import start_lease_heartbeat

    monkeypatch.setattr(wl, "active_fence", lambda _j: None, raising=False)
    entered = threading.Event()

    class Store:
        n = 0

        def heartbeat(self, job_id, ttl_seconds=None, fence=None):
            Store.n += 1
            if Store.n >= 2:
                entered.set()
                time.sleep(2.5)
                return False
            return True

    lost = []
    stop = start_lease_heartbeat(Store(), "j-late-perjob", ttl_seconds=30, interval_seconds=0.2,
                                 on_lost=lambda: lost.append(1), shared=False)
    assert entered.wait(5)
    stop()  # returns after ~1 s; the beat lands ~1.5 s later
    time.sleep(3.0)
    assert not lost, "per-job heartbeat reported a released lease lost after stop()"


@pytest.mark.parametrize("shared", [False, True])
def test_r4_a_store_outage_longer_than_the_ttl_still_reports_the_lease_lost(monkeypatch, shared):
    """Store errors are retried, never a refusal; but once no beat has landed
    for a whole TTL the lease may be another worker's: the job is told (no
    double run)."""
    from pymongo.errors import AutoReconnect

    import services.worker_leases as wl
    from services.lease_heartbeat import start_lease_heartbeat

    monkeypatch.setattr(wl, "active_fence", lambda _j: None, raising=False)
    monkeypatch.setenv("DATAFLOW_JOB_STORE", "mongodb")
    calls = {"n": 0}

    class Coll:
        def find_one_and_update(self, *a, **k):
            calls["n"] += 1
            if calls["n"] == 1:
                return {"_id": "j"}
            raise AutoReconnect("no primary")

    store = wl.WorkerLeaseStore("w1")
    monkeypatch.setattr(store, "_mongo_collection", lambda: Coll())
    lost = threading.Event()
    reports: list[int] = []
    started = time.monotonic()
    stop = start_lease_heartbeat(store, f"j-outage-{shared}", ttl_seconds=2, interval_seconds=0.3,
                                 fence=1, on_lost=lambda: (reports.append(1), lost.set()),
                                 shared=shared)
    try:
        assert lost.wait(6), "a store outage longer than the TTL never reported the lease lost"
        assert time.monotonic() - started >= 1.5  # not at the first error: after the TTL
        assert calls["n"] > 2  # the errors were retried meanwhile
        time.sleep(0.5)
        assert reports == [1]
    finally:
        stop()
