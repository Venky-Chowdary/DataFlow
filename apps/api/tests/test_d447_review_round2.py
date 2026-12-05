"""D447 re-review (round 2): the reviewer's adversarial tests, then one per further site.

Each failed against 5159a434e (see the commit message for the fail-first run)."""

from __future__ import annotations

import os
import threading
import time
import types

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")


# ---------------------------------------------------------------------------
# Shared heartbeat: one slow store call must not push other leases past TTL
# ---------------------------------------------------------------------------


class _SlowStore:
    def __init__(self, delay: float) -> None:
        self.delay = delay
        self.beats: dict[str, list[float]] = {}
        self.lock = threading.Lock()

    def heartbeat(self, job_id, ttl_seconds=None, fence=None):  # noqa: ANN001
        time.sleep(self.delay)
        with self.lock:
            self.beats.setdefault(job_id, []).append(time.monotonic())
        return True


@pytest.mark.parametrize("shared", [False, True])
def test_no_lease_goes_longer_than_its_ttl_between_beats(shared):
    """20 jobs, store answering in 0.2 s (loaded but healthy), TTL 3 s, beat
    every 1 s: each lease must be extended well inside its TTL."""
    from services.lease_heartbeat import start_lease_heartbeat

    store = _SlowStore(0.2)
    ttl, n = 3, 20
    t0 = time.monotonic()
    stops = [
        start_lease_heartbeat(store, f"hb{shared}{i}", ttl_seconds=ttl, interval_seconds=1.0,
                              fence=1, shared=shared)
        for i in range(n)
    ]
    time.sleep(7.0)
    for s in stops:
        s()
    worst = 0.0
    for i in range(n):
        times = [t0] + store.beats.get(f"hb{shared}{i}", [])
        gaps = [b - a for a, b in zip(times, times[1:])]
        worst = max([worst, *gaps, time.monotonic() - times[-1] - 0.5])
    assert worst < ttl, f"a lease went {worst:.1f}s without a beat (ttl {ttl}s, shared={shared})"


# ---------------------------------------------------------------------------
# Validate pool: one plan re-posted against a hung source must not block others
# ---------------------------------------------------------------------------


def test_one_hung_plan_reposted_does_not_block_other_tenants_validate(monkeypatch):
    import services.plan_preflight_job as ppj
    import services.transfer_plan_service as tps
    import services.transfer_plan_store as store

    ppj.reset_plan_preflight_jobs()
    monkeypatch.setattr(ppj, "_POOL", None)
    release = threading.Event()

    def fake_run(plan_id, **_k):
        if plan_id == "slow":
            release.wait(30)
        return {"ok": True}

    monkeypatch.setattr(tps, "run_plan_preflight", fake_run)
    monkeypatch.setattr(store, "get_plan", lambda pid: types.SimpleNamespace(
        workspace_id="ws-a" if pid == "slow" else "ws-b", row_count_estimate=0))
    monkeypatch.setattr(ppj, "bound_allows", lambda _w: True, raising=False)
    try:
        for _ in range(ppj.WORKERS):  # the user clicks Validate again while it hangs
            ppj.start_plan_preflight_job("slow")
            time.sleep(0.2)
        other = ppj.start_plan_preflight_job("fast")
        time.sleep(1.5)
        with ppj._LOCK:
            job = ppj._BY_RUN[other["run_id"]]
            status, phase = job["status"], job.get("phase")
        assert status == "complete", (status, phase)
    finally:
        release.set()


# ---------------------------------------------------------------------------
# run_bounded: other workspaces' abandoned helpers fill the global ceiling
# ---------------------------------------------------------------------------


def test_a_quiet_workspace_is_not_starved_by_others_abandoned_helpers(monkeypatch):
    from services import platform_capacity as pc

    pc.reset_for_tests()
    hang = threading.Event()
    try:
        # Three busy workspaces each abandon their per-kind limit of slow checks.
        for ws in ("ws-1", "ws-2", "ws-3"):
            for name, limit in (("upsert-key-door", 4), ("schedule-source-probe", 4),
                                ("schedule-accept-probe", 2), ("export-target-probe", 2)):
                for _ in range(limit):
                    r = pc.run_bounded(name, lambda: hang.wait(60), seconds=0.01, limit=limit,
                                       scope=ws)
                    assert r.why in ("timeout", "busy", "server_busy")  # server_busy: round-2 wording
        t = time.monotonic()
        r = pc.run_bounded("upsert-key-door", lambda: "answer", seconds=1.0, limit=4,
                           scope="ws-quiet")
        assert r[0] and r[1] == "answer", (r.why, round(time.monotonic() - t, 2))
    finally:
        hang.set()
        time.sleep(0.2)
        pc.reset_for_tests()


# ---------------------------------------------------------------------------
# outcome-unknown 503 must not carry a "Try again" / retriable envelope
# ---------------------------------------------------------------------------


def test_outcome_unknown_503_envelope_does_not_say_retry():
    from fastapi.testclient import TestClient

    from src.main import app

    async def half_done():
        raise MemoryError()

    path = "/api/v1/zz-rev447b-half"
    app.add_api_route(path, half_done, methods=["POST"])
    try:
        resp = TestClient(app, raise_server_exceptions=False).post(path)
        body = resp.json()
        assert body.get("outcome") == "unknown"
        err = body.get("error") or {}
        assert err.get("retriable") is not True, err
        assert (err.get("action") or {}).get("ui") != "retry", err
        assert body.get("reference") == err.get("reference"), (body.get("reference"), err.get("reference"))
    finally:
        app.router.routes[:] = [r for r in app.router.routes if getattr(r, "path", "") != path]


# ---------------------------------------------------------------------------
# claim loop: a submit refused for want of a thread must not also run the job
# ---------------------------------------------------------------------------


def test_a_refused_claim_is_not_both_run_here_and_requeued(monkeypatch):
    import concurrent.futures

    import services.worker_fleet as wf

    ran: list[str] = []
    requeued: list[str] = []

    real_start = threading.Thread.start

    def slow_failing_start(self, *a, **k):
        if self.name.startswith("ThreadPoolExecutor") or "df-fleet" in self.name:
            time.sleep(0.4)  # the busy worker frees up meanwhile and takes the item
            raise RuntimeError("can't start new thread")
        return real_start(self, *a, **k)

    pool = concurrent.futures.ThreadPoolExecutor(max_workers=2, thread_name_prefix="df-fleet")

    class Store:
        worker_id = "w"

        def __init__(self, *_a, **_k):
            pass

        def release(self, *_a, **_k):
            return True

    state = {"n": 0}

    def claim(*_a, **_k):
        state["n"] += 1
        if state["n"] != 3:
            return None
        pool.submit(lambda: time.sleep(0.15))  # a running job, about to finish
        threading.Thread.start = slow_failing_start  # from now on no thread starts
        return "j1"

    monkeypatch.setattr(wf, "WorkerLeaseStore", Store, raising=False)
    monkeypatch.setattr(wf, "fleet_executor", lambda cap: pool)
    monkeypatch.setattr(wf, "reclaim_stale_claims", lambda *a, **k: 0, raising=False)
    monkeypatch.setattr(wf, "claim_next_job", claim)
    monkeypatch.setattr(wf, "_requeue_claimed_row", lambda jid, *_a, **_k: requeued.append(jid),
                        raising=False)
    monkeypatch.setattr(wf, "_run_with_lease_heartbeat",
                        lambda _s, jid, _h, _t=None: ran.append(jid))
    stop = threading.Event()

    def loop():
        wf.run_fleet_loop(lambda *_a: None, poll_seconds=0.05, stop_event=stop,
                          max_inflight=2, drain_seconds=0.2)

    t = threading.Thread(target=loop, daemon=True)
    t.start()
    try:
        time.sleep(1.5)
    finally:
        threading.Thread.start = real_start
    stop.set()
    t.join(5)
    assert not ("j1" in ran and "j1" in requeued), (ran, requeued)


# ---------------------------------------------------------------------------
# Round 2, further sites: a store error is not a beat; the same refused-start
# race in the scheduler, the connector pool and the Validate pool; per-client
# cache state that a new client cannot inherit from a dead one.
# ---------------------------------------------------------------------------


class _ErroringStore:
    def heartbeat(self, job_id, ttl_seconds=None, fence=None):  # noqa: ANN001
        raise ConnectionError("lease store unreachable")


@pytest.mark.parametrize("shared", [False, True])
def test_a_lease_whose_store_keeps_failing_is_reported_lost_once_it_could_have_expired(shared):
    """5159a434e counted a store error as a landed beat (shared) or let it end
    the heartbeat thread (per job): either way the lease expired, another
    worker could reclaim the job, and this writer was never told to stop."""
    from services.lease_heartbeat import start_lease_heartbeat

    lost = threading.Event()
    calls: list[int] = []

    def on_lost():
        calls.append(1)
        lost.set()

    stop = start_lease_heartbeat(_ErroringStore(), f"err{shared}", ttl_seconds=2, interval_seconds=0.5,
                                 fence=1, on_lost=on_lost, shared=shared)
    try:
        assert lost.wait(6), "a lease with no beat landed for its whole TTL was never reported lost"
        time.sleep(1.0)
        assert calls == [1]
    finally:
        stop()


def _pool_that_frees_up_while_no_thread_starts(monkeypatch, pool, prefix):
    """``pool`` with one busy worker about to finish, and no new thread of
    ``prefix`` able to start: the next submit raises after the freed worker
    has already taken the queued item."""
    real_start = threading.Thread.start

    def slow_failing_start(self, *a, **k):
        if self.name.startswith(prefix):
            time.sleep(0.4)
            raise RuntimeError("can't start new thread")
        return real_start(self, *a, **k)

    pool.submit(lambda: time.sleep(0.15))
    time.sleep(0.02)  # its worker thread is up and busy
    monkeypatch.setattr(threading.Thread, "start", slow_failing_start)


def test_a_refused_scheduler_submit_is_not_both_run_and_released(monkeypatch):
    import concurrent.futures

    from services import platform_capacity as pc
    from services import transfer_scheduler as ts

    released: list[str] = []
    ran: list[str] = []

    class _Store:
        def acquire(self, *_a, **_k):
            return True

        def get_fence(self, *_a, **_k):
            return 1

        def heartbeat(self, *_a, **_k):
            return True

        def release(self, job_id, **_k):
            released.append(job_id)
            return True

    pool = concurrent.futures.ThreadPoolExecutor(max_workers=2, thread_name_prefix="df-transfer-")
    monkeypatch.setattr(ts, "_executor", pool)
    monkeypatch.setattr(ts, "_shutdown", False)
    monkeypatch.setattr(ts, "_draining", False)
    monkeypatch.setattr(ts, "_closed_for_exit", False)
    monkeypatch.setattr(ts, "_lease_store", _Store())
    refused = False
    with monkeypatch.context() as m:
        _pool_that_frees_up_while_no_thread_starts(m, pool, "df-transfer-")
        try:
            future = ts.submit("rs1", lambda: (time.sleep(0.6), ran.append("rs1")))
        except (RuntimeError, pc.PlatformCapacityExhausted):
            refused = True
    time.sleep(1.2)
    try:
        if refused:
            assert not ran, "told the job was not started, yet it ran"
        else:
            future.result(timeout=5)
            assert ran == ["rs1"]
        # The lease was released once, after the run (never under a running job).
        assert released == ["rs1"], released
    finally:
        pool.shutdown(wait=True)
        pc.reset_for_tests()


def test_a_refused_connector_call_is_not_both_run_and_reported_not_started(monkeypatch):
    from services import connector_executor as ce
    from services import platform_capacity as pc

    monkeypatch.setenv("DATAFLOW_CONNECTOR_POOL_WORKERS", "2")
    ex = ce.ConnectorExecutor()
    ran: list[int] = []
    with monkeypatch.context() as m:
        _pool_that_frees_up_while_no_thread_starts(m, ex._pool, "connector-io")
        try:
            value = ex.run("probe", lambda: ran.append(1) or "answer", workspace="ws", seconds=5,
                           describe_timeout=lambda: "slow")
        except pc.PlatformCapacityExhausted:
            value = None
    time.sleep(0.5)
    try:
        assert (value == "answer") == bool(ran), (value, ran)  # refused means it never ran
    finally:
        ex._pool.shutdown(wait=True)
        pc.reset_for_tests()


def test_a_refused_validate_run_is_not_both_run_and_reported_failed(monkeypatch):
    import concurrent.futures

    import services.plan_preflight_job as ppj
    import services.transfer_plan_service as tps
    import services.transfer_plan_store as store
    from services import platform_capacity as pc

    ppj.reset_plan_preflight_jobs()
    ran: list[str] = []
    monkeypatch.setattr(tps, "run_plan_preflight", lambda plan_id, **_k: ran.append(plan_id) or {"ok": True})
    monkeypatch.setattr(store, "get_plan", lambda _pid: None)
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=2, thread_name_prefix="plan-preflight")
    monkeypatch.setattr(ppj, "_POOL", pool)
    with monkeypatch.context() as m:
        _pool_that_frees_up_while_no_thread_starts(m, pool, "plan-preflight")
        accepted = ppj.start_plan_preflight_job("race")
    time.sleep(0.5)
    try:
        with ppj._LOCK:
            job = dict(ppj._BY_RUN[accepted["run_id"]])
        assert (job["status"] == "complete") == bool(ran), (job["status"], job["error"], ran)
    finally:
        pool.shutdown(wait=True)
        ppj.reset_plan_preflight_jobs()
        pc.reset_for_tests()


def test_a_new_client_does_not_inherit_a_dead_clients_cache_state(monkeypatch):
    """5159a434e kept leases / plain / retired by ``id(client)``. Tests (and
    eviction) drop clients; a new client at a dead one's address inherited
    "handed out plainly", so the cache never closed it when it was evicted,
    and its monitor threads lived for the life of the process."""
    import gc

    import connectors.mongodb_common as common

    class _Client:
        def __init__(self):
            self.closed = False

        def close(self):
            self.closed = True

    monkeypatch.setattr(common, "_new_mongo_client", lambda _c: _Client())
    monkeypatch.setattr(common, "_client_is_closed", lambda c: c.closed)
    monkeypatch.setenv("DATAFLOW_MONGO_CLIENT_CACHE_MAX", "1")
    monkeypatch.setenv("DATAFLOW_MONGO_CLIENT_IDLE_SECONDS", "0")
    saved = dict(common._mongo_client_cache)
    common._mongo_client_cache.clear()
    leased = []
    try:
        for i in range(40):
            common._mongo_client(f"mongodb://h/plain-{i}")  # handed out plainly, then dropped
            common._mongo_client_cache.clear()  # what a test (or an eviction) does
            gc.collect()
            client = common.lease_mongo_client(f"mongodb://h/leased-{i}")  # likely the dead one's address
            common.release_mongo_client(client)
            leased.append(client)
            common.lease_mongo_client(f"mongodb://h/next-{i}")  # evicts leased-{i}: idle, only ever leased
            common._mongo_client_cache.clear()
        kept_open = [i for i, c in enumerate(leased) if not c.closed]
        assert not kept_open, f"{len(kept_open)} only-ever-leased clients evicted but never closed"
    finally:
        common._mongo_client_cache.clear()
        common._mongo_client_cache.update(saved)
