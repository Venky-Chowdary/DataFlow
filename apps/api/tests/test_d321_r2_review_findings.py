"""D321 round 2: the independent review's findings on 8f7265407, as regression tests.

1. HIGH readiness: ``/health/ready`` answered 503 on connector-lane state alone
   (16 live 3 s calls, one workspace's abandoned calls, one over-age call) and
   on an instantaneous API-pool burst. Helm probes every 5 s across replicas:
   one customer's dead tunnel retried across pods drained every pod. Readiness
   now fails only on *sustained* API-pool starvation (with hysteresis); lane
   and pool saturation are "degraded", ready.
3. MEDIUM fairness: one editor in 3 workspaces held all 16 workers; one
   workspace built up 32 stuck calls and every tenant was refused.
4. MEDIUM introspect became a hard 504 at the 45 s tool deadline.
5. MEDIUM a CDC cleanup past its deadline dropped slots with no audit record,
   and its 504 said nothing was staged.
6. MEDIUM the public health bodies named workspaces, hosts and ports.
7. LOW an abandoned saved-connector test (and Validate) wrote its outcome
   after the route had already answered.
8. LOW timeout copy named internal tool ids; Map fell back silently.
9. LOW the saved test took a lane slot before its 404/403; the heartbeat
   counted itself as waiting.

(Finding 2, the deadline interrupt shutting another request's connection, is
``test_d321_r2_connection_ownership.py``.)
"""

from __future__ import annotations

import asyncio
import os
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

from tests.test_d321_api_pool_isolation import (  # noqa: E402,F401
    LANE_ENV,
    _client,
    _oracle_endpoint,
    _router,
    placed,
)


@pytest.fixture
def fresh_lane(monkeypatch):
    from services import connector_executor, connector_lane

    for name in LANE_ENV:
        monkeypatch.delenv(name, raising=False)
    connector_lane.reset_for_tests()
    connector_executor.reset_for_tests()
    yield connector_lane
    connector_lane.reset_for_tests()
    connector_executor.reset_for_tests()


@pytest.fixture
def ready_app(monkeypatch):
    """The app with its dependency checks green, so readiness reflects D321 only."""
    import src.main as main_mod

    monkeypatch.setattr(
        main_mod.health_service, "cached_health",
        lambda: {"status": "healthy", "services": {"api": "up", "mongodb": "up"}},
    )
    monkeypatch.setattr(
        main_mod, "_capacity_with_claim_loop", lambda: {"ok": True, "reason": "", "exhausted": []}
    )
    previous = getattr(main_mod.app.state, "ready", False)
    main_mod.app.state.ready = True
    yield main_mod.app
    main_mod.app.state.ready = previous


def _hang_until(gate: threading.Event):
    def fn():
        gate.wait(60)  # ignores interrupts: the uninterruptible shape
        return "late"

    return fn


def _bound(ws: str):
    from services.workspace_filter import WorkspaceFilter, bound_workspace_filter

    return bound_workspace_filter(WorkspaceFilter.only(ws), ws, "")


async def _run(ws: str, fn, seconds: float, what: str = "Validate"):
    from services import connector_lane

    with _bound(ws):
        coro = connector_lane.run_connector_route(
            "probe", fn, seconds=seconds, on_timeout=lambda _m: "deadline", what=what
        )
        return await asyncio.create_task(coro)


async def _drain(lane, seconds: float = 10.0) -> None:
    end = time.monotonic() + seconds
    while time.monotonic() < end and lane.snapshot()["in_flight"]:
        await asyncio.sleep(0.05)


# -- 1. readiness fails only on sustained API-pool starvation -----------------


def test_sixteen_live_lane_calls_from_four_workspaces_keep_the_pod_ready(fresh_lane, ready_app):
    """Probe dbg_ready_normal_load: 16 healthy 3 s calls were a 503."""

    async def main():
        calls = [
            asyncio.create_task(_run(f"ws{i % 4}", lambda: time.sleep(3) or "ok", 30))
            for i in range(16)
        ]
        await asyncio.sleep(0.6)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=ready_app), base_url="http://api") as c:
            ready = await c.get("/health/ready")
            health = (await c.get("/health")).json()
            jobs = await c.get("/api/v1/jobs")
            snap = fresh_lane.snapshot()
            results = set(await asyncio.gather(*calls))
        return ready, health, jobs, snap, results

    ready, health, jobs, snap, results = asyncio.run(main())
    print(f"\nD321r2[1a] ready={ready.status_code} lane_in_flight={snap['in_flight']} status={health['status']}")
    assert snap["in_flight"] == 16 and results == {"ok"}
    assert jobs.status_code == 200
    assert ready.status_code == 200, ready.text[:400]
    assert health["ready"] is True and health["connector_lane"]["saturated"] is True, health
    assert health["status"] == "degraded" and "connector lane" in health["detail"]


def test_one_workspaces_dead_tunnel_and_an_over_age_call_never_pull_the_pod(
    fresh_lane, ready_app, monkeypatch
):
    """Probe test_p5_one_workspace_hang_makes_pod_not_ready."""
    gate = threading.Event()

    async def main():
        out = {}
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=ready_app), base_url="http://api") as c:
            for _ in range(3):  # rounds of calls that hang past a 0.2 s deadline
                await asyncio.gather(
                    *[_run("tenant-with-dead-tunnel", _hang_until(gate), 0.2) for _ in range(6)],
                    return_exceptions=True,
                )
            out["stuck"] = fresh_lane.snapshot()["stuck_workers"]
            out["after_stuck"] = (await c.get("/health/ready")).status_code
            gate.set()
            await _drain(fresh_lane)
            gate.clear()
            monkeypatch.setenv("DATAFLOW_CONNECTOR_READY_MAX_AGE_SECONDS", "1")
            await _run("t2", _hang_until(gate), 0.2)
            await asyncio.sleep(1.5)
            ready = await c.get("/health/ready")
            out["over_age"] = (ready.status_code, ready.json().get("status"))
            gate.set()
            await _drain(fresh_lane)
        return out

    try:
        out = asyncio.run(main())
    finally:
        gate.set()
    print(f"\nD321r2[1b] {out}")
    assert out["after_stuck"] == 200, out
    assert out["over_age"] == (200, "degraded"), out


def test_normal_load_and_a_short_burst_never_flip_readiness(fresh_lane, ready_app):
    """Probe test_p5_heartbeat_under_normal_load: a 60 x 50 ms burst was a 503."""
    from starlette.concurrency import run_in_threadpool

    async def main():
        codes, starved = [], []
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=ready_app), base_url="http://api") as c:
            await c.get("/health")
            for _ in range(5):
                reqs = [c.get("/api/v1/jobs") for _ in range(10)] + [
                    c.get("/api/v1/connectors/saved") for _ in range(10)
                ]
                results = await asyncio.gather(c.get("/health/ready"), *reqs)
                codes.append(results[0].status_code)
            for _ in range(5):
                hogs = [asyncio.ensure_future(run_in_threadpool(time.sleep, 0.05)) for _ in range(60)]
                await asyncio.sleep(0.01)
                r = await c.get("/health/ready")
                codes.append(r.status_code)
                starved.append(any(p.get("starved", False) for p in r.json()["api_pool"]["pools"].values()))
                await asyncio.gather(*hogs)
        return codes, starved

    codes, starved = asyncio.run(main())
    print(f"\nD321r2[1c] ready codes={codes}")
    assert set(codes) == {200}, codes
    assert not any(starved)


def test_sustained_api_pool_starvation_takes_the_pod_out_with_hysteresis(fresh_lane, ready_app, monkeypatch):
    """Not ready only after the window of consecutive slow samples; ready again
    only after the recovery window of fast ones (windows lowered, never raised)."""
    from starlette.concurrency import run_in_threadpool

    monkeypatch.setenv("DATAFLOW_API_POOL_SAMPLE_SECONDS", "0.2")
    monkeypatch.setenv("DATAFLOW_API_POOL_NOT_READY_SECONDS", "2")
    monkeypatch.setenv("DATAFLOW_API_POOL_RECOVER_SECONDS", "1")
    release = threading.Event()

    async def main():
        timeline: list[tuple[float, str, int]] = []
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=ready_app), base_url="http://api") as c:
            await c.get("/health/ready")
            hogs = [asyncio.ensure_future(run_in_threadpool(release.wait, 30)) for _ in range(45)]
            started = time.monotonic()
            # Hold until the pod leaves rotation (or a generous deadline): the
            # 2 s sustain is measured from the monitor's own samples, which a
            # loaded CI runner can start late (PR #450: the first poll after the
            # hogs took 1.6 s and the 503 came at ~3.6 s, just past a fixed
            # 3.5 s window). The burst rule below still pins the early 200s.
            while time.monotonic() - started < 10.0:
                r = await c.get("/health/ready")
                timeline.append((round(time.monotonic() - started, 2), "held", r.status_code))
                if r.status_code == 503 and time.monotonic() - started >= 2.0:
                    break
                await asyncio.sleep(0.25)
            release.set()
            await asyncio.gather(*hogs)
            freed = time.monotonic()
            while time.monotonic() - freed < 3.0:
                r = await c.get("/health/ready")
                timeline.append((round(time.monotonic() - freed, 2), "freed", r.status_code))
                await asyncio.sleep(0.2)
        return timeline

    try:
        timeline = asyncio.run(main())
    finally:
        release.set()
    print(f"\nD321r2[1d] {timeline}")
    held = [(t, code) for t, phase, code in timeline if phase == "held"]
    freed = [(t, code) for t, phase, code in timeline if phase == "freed"]
    assert all(code == 200 for t, code in held if t < 1.5), held  # a burst is not starvation
    assert held[-1][1] == 503, held  # sustained: out of rotation
    first_ok = next((t for t, code in freed if code == 200), None)
    assert first_ok is not None and first_ok >= 0.8, freed  # hysteresis, then back
    assert freed[-1][1] == 200, freed


# -- 3. fairness: tenant share and stuck shares -------------------------------


def test_one_editor_in_three_workspaces_cannot_take_the_whole_lane(tenancy_world, monkeypatch):  # noqa: F811
    """Probe test_p3_one_user_with_three_workspaces_takes_the_whole_lane."""
    from services import connector_lane

    pr = _router("preflight_router")
    for name in LANE_ENV:
        monkeypatch.delenv(name, raising=False)
    connector_lane.reset_for_tests()
    world = tenancy_world
    extra = []
    for name in ("Tenancy workspace C", "Tenancy workspace D"):
        ws = world.admin.post("/api/v1/team/workspaces", json={"name": name}).json()["workspace"]["id"]
        world.add_membership(EDITOR_A, ws, "editor")
        extra.append(ws)
    gate = threading.Event()

    def fake_blocking(body, http_request):
        gate.wait(20)
        return {"passed": True, "blockers": [], "warnings": []}

    monkeypatch.setattr(pr, "_run_preflight_blocking", fake_blocking)
    monkeypatch.setattr(pr, "_record_validate_approval", lambda *a, **k: None)
    token_a = world.a.headers["Authorization"]
    body = {
        "columns": ["ID"], "mappings": [{"source": "ID", "target": "ID"}],
        "source_kind": "database", "source_type": "postgresql", "source_table": "t",
        "source_config": {"type": "postgresql", "host": "127.0.0.1", "port": 1, "database": "x",
                          "username": "u", "password": "p"},
        "dest_kind": "file_export", "dest_type": "csv", "sync_mode": "full_refresh_append",
    }

    async def main():
        transport = httpx.ASGITransport(app=world.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://api", timeout=60) as c:
            hogs = [
                asyncio.create_task(c.post(
                    "/api/v1/preflight/run", json=body,
                    headers={"Authorization": token_a, "X-Workspace-Id": ws},
                ))
                for ws in [world.workspace_a, *extra] * 6
            ]
            await asyncio.sleep(2.0)
            snap = connector_lane.snapshot()
            other = asyncio.create_task(c.post("/api/v1/preflight/run", json=body, headers=dict(world.b.headers)))
            await asyncio.sleep(1.0)
            with_other = connector_lane.snapshot()["in_flight"]
            gate.set()
            return snap, with_other, await other, await asyncio.gather(*hogs)

    try:
        snap, with_other, other, done = asyncio.run(main())
    finally:
        gate.set()
        connector_lane.reset_for_tests()
    codes = sorted(r.status_code for r in done)
    print(f"\nD321r2[3a] editor A in flight={snap['in_flight']} with B={with_other} B={other.status_code} A codes={codes}")
    assert other.status_code == 200, other.text[:300]
    assert snap["in_flight"] == 10, snap  # the tenant share, not the 16 workers
    refused = [r.json()["error"] for r in done if r.status_code == 503]
    assert len(refused) == 8 and {e["scope"] for e in refused} == {"tenant"}, refused


def test_stuck_calls_are_capped_per_workspace_and_per_tenant(fresh_lane, monkeypatch):
    """Probe test_p4: one workspace built up 32 stuck calls and refused everyone."""
    from services import connector_lane

    monkeypatch.setattr(connector_lane, "_org_of", lambda ws: "org-dead" if ws.startswith("dead") else "", raising=False)
    connector_lane.reset_for_tests()
    gate = threading.Event()

    async def main():
        busy = []
        for _ in range(6):  # one workspace keeps retrying a dead tunnel
            results = await asyncio.gather(
                *[_run("deadA", _hang_until(gate), 0.2) for _ in range(6)], return_exceptions=True
            )
            busy += [r for r in results if isinstance(r, connector_lane.ConnectorLaneBusy)]
        one_ws = fresh_lane.snapshot()["stuck_workers"]
        for ws in ("deadB", "deadC", "deadD", "deadE"):  # the same organization's other workspaces
            for _ in range(3):
                results = await asyncio.gather(
                    *[_run(ws, _hang_until(gate), 0.2) for _ in range(6)], return_exceptions=True
                )
                busy += [r for r in results if isinstance(r, connector_lane.ConnectorLaneBusy)]
        snap = fresh_lane.snapshot()
        started = time.monotonic()
        other = await _run("healthy-tenant", lambda: 7, 5)
        took = time.monotonic() - started
        gate.set()
        await _drain(fresh_lane)
        return one_ws, snap, busy, other, took

    try:
        one_ws, snap, busy, other, took = asyncio.run(main())
    finally:
        gate.set()
    print(f"\nD321r2[3b] one workspace stuck={one_ws} tenant stuck={snap['stuck_workers']} refusals={len(busy)}")
    lane = connector_lane.get_lane()
    # The bound enforced (round 3): a workspace holds at most workspace_max
    # lane threads and a tenant at most tenant_max (< max_workers), stuck
    # calls included.
    assert one_ws <= lane.workspace_max, one_ws
    assert snap["stuck_workers"] <= lane.tenant_max < lane.max_workers, snap
    assert other == 7 and took < 1.0, (other, took)
    assert busy and {b.retry_after_sec for b in busy if b.extra.get("scope") != "server"} <= {5, 30}
    assert any(b.extra.get("scope") == "tenant" for b in busy), [b.extra for b in busy]
    assert any(b.extra.get("scope") == "workspace" and b.retry_after_sec == 30 for b in busy)


def test_an_organizations_workspaces_share_one_tenant_share(fresh_lane, monkeypatch):
    from services import connector_lane

    monkeypatch.setattr(connector_lane, "_org_of", lambda ws: "org-1" if ws.startswith("o1") else "org-2", raising=False)
    gate = threading.Event()

    async def main():
        calls = [asyncio.create_task(_run(ws, _hang_until(gate), 10)) for ws in ("o1-a", "o1-b", "o1-c") * 5]
        await asyncio.sleep(0.5)
        snap = fresh_lane.snapshot()
        other = await _run("o2-a", lambda: "other org", 5)
        gate.set()
        results = await asyncio.gather(*calls, return_exceptions=True)
        return snap, other, results

    try:
        snap, other, results = asyncio.run(main())
    finally:
        gate.set()
    refused = [r for r in results if isinstance(r, connector_lane.ConnectorLaneBusy)]
    assert snap["in_flight"] == 10 and other == "other org", snap
    assert len(refused) == 5 and all(r.extra["scope"] == "tenant" for r in refused)


# -- 4. introspect has its own deadline, under the web's 180 s ----------------


def test_introspect_slow_but_alive_is_not_cut_at_the_tool_deadline(placed, monkeypatch):  # noqa: F811
    """A Snowflake cold start (scaled: tool deadline 1 s, probe 1.5 s) answered 504."""
    monkeypatch.setenv("DATAFLOW_TOOL_DEADLINE_SECONDS", "1")

    def slow(endpoint, *a, **k):
        time.sleep(1.5)
        return {"tables": [{"name": "T"}]}

    monkeypatch.setattr("src.transfer.endpoint_intelligence.introspect_endpoint", slow)
    body = {"source": _oracle_endpoint(1), "destination": {"kind": "file_export", "format": "csv"}}
    r = _client().post("/api/v1/transfer/introspect", json=body)
    assert r.status_code == 200, r.text[:300]
    from src.ai.copilot.tool_deadline import introspect_deadline_seconds

    assert 120 <= introspect_deadline_seconds() < 180  # the web waits 180 s
    monkeypatch.setenv("DATAFLOW_INTROSPECT_DEADLINE_SECONDS", "1")
    r = _client().post("/api/v1/transfer/introspect", json=body)
    assert r.status_code == 504, r.text[:300]
    detail = r.json()["detail"]
    assert "introspect_connector_schema" not in detail and "_" not in detail.split(":")[0], detail


# -- 5. a destructive call past its deadline is audited, its outcome unknown --


def test_cdc_cleanup_past_its_deadline_is_audited_and_says_the_outcome_is_unknown(placed, monkeypatch):  # noqa: F811
    monkeypatch.setenv("DATAFLOW_QUERY_TOOL_DEADLINE_SECONDS", "1")
    dropped: list[str] = []

    def slow_cleanup(cfg, **kw):
        dropped.append("df_slot_1")  # the DROP already ran on the source
        time.sleep(2.0)
        return {"dropped": ["df_slot_1"], "results": [{"slot": "df_slot_1", "dropped": True}]}

    events: list[tuple[str, str, dict]] = []
    monkeypatch.setattr("services.cdc_capture_inventory.cleanup_pg_captures", slow_cleanup)
    import services.audit_coverage as ac

    real = ac.record_security_event

    def spy(name, **kw):
        events.append((name, kw.get("outcome"), dict(kw.get("details") or {})))
        return real(name, **kw)

    monkeypatch.setattr(ac, "record_security_event", spy)
    r = _client().post("/api/v1/ops/cdc-captures/cleanup", json={
        "connector_id": placed.pg.id, "slot_names": ["df_slot_1"], "dry_run": False, "reason": "x"})
    end = time.monotonic() + 5
    while time.monotonic() < end and not any(o == "succeeded" for _, o, _ in events):
        time.sleep(0.1)
    print(f"\nD321r2[5] {r.status_code} events={[(n, o) for n, o, _ in events]}")
    assert r.status_code == 504, r.text[:300]
    detail = r.json()["detail"]
    assert "unknown" in detail and "dry_run" in detail and "Nothing was staged" not in detail, detail
    outcomes = {o: d for n, o, d in events if n == "cdc.capture.cleanup"}
    assert "unknown" in outcomes, events
    assert outcomes.get("succeeded", {}).get("dropped") == ["df_slot_1"], events
    assert outcomes["succeeded"].get("after_deadline") is True, outcomes


# -- 6. public health bodies carry counts and booleans only -------------------


def test_public_health_bodies_name_no_workspace_host_or_port(fresh_lane, monkeypatch):
    """Probes test_p5_health_field_leak and dbg_health_leak (and the pool's own leak)."""
    from services import connector_executor, connector_lane
    from src.ai.copilot.tool_deadline import note_step, run_with_deadline
    from src.main import app

    monkeypatch.setenv("DATAFLOW_CONNECTOR_LANE_WORKERS", "2")
    monkeypatch.setenv("DATAFLOW_CONNECTOR_POOL_WORKERS", "2")
    connector_lane.reset_for_tests()
    connector_executor.reset_for_tests()
    gate = threading.Event()

    def fn():
        note_step("reading rows", {"host": "secret-customer-db.internal.acme", "port": 45871}, role="source")
        gate.wait(30)

    async def main():
        for ws in ("ws-acme-secret", "ws-acme-secret-2"):  # two tenants: both lane workers stuck
            with _bound(ws):
                await connector_lane.run_connector_route(
                    "sample", fn, seconds=0.2, on_timeout=lambda m: m, what="Validate"
                )
        with _bound("ws-acme-secret"):
            for _ in range(2):  # the MCP connector pool, through its own deadline
                await asyncio.to_thread(run_with_deadline, "sample_connector_object", fn, lambda m: m, seconds=0.2)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://api") as c:
            return [(await c.get(u)).text for u in ("/health", "/api/v1/health", "/health/ready")]

    try:
        bodies = asyncio.run(main())
    finally:
        gate.set()
    leaks = {
        url: [s for s in ("secret-customer-db", "ws-acme-secret", "45871") if s in body]
        for url, body in zip(("/health", "/api/v1/health", "/health/ready"), bodies)
    }
    print(f"\nD321r2[6] leaks={leaks}")
    assert not any(leaks.values()), leaks
    import json

    body = json.loads(bodies[0])
    assert body["connector_lane"]["stuck_workers"] == 2 and body["connector_pool"]["stuck_workers"] == 2
    for field in ("per_workspace", "per_tenant", "stuck_calls"):
        assert field not in body["connector_lane"] and field not in body["connector_pool"], field


# -- 7. an abandoned call never persists an outcome after the route answered --


def test_an_abandoned_saved_test_never_marks_the_connector_afterwards(tenancy_world, monkeypatch):  # noqa: F811
    """Probe test_p2_abandoned_saved_test_writes_mark_tested_after_route_answered."""
    from services import connector_lane
    import services.connector_probe as probe_mod

    sr = _router("saved_connectors_router")
    for name in LANE_ENV:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("DATAFLOW_QUERY_TOOL_DEADLINE_SECONDS", "1")
    monkeypatch.setenv("DATAFLOW_SAVED_TEST_DEADLINE_SECONDS", "1")
    connector_lane.reset_for_tests()
    world = tenancy_world
    created = world.a.post("/api/v1/connectors/saved", json={
        "name": "slow-pg", "type": "postgresql", "role": "source", "host": "127.0.0.1", "port": 5432,
        "database": "x", "username": "u", "password": "p", "ssl": False, "schema": "public"})
    assert created.status_code in (200, 201), created.text[:300]
    cid = created.json().get("id") or created.json().get("connector", {}).get("id")
    marks: list = []
    real_mark = sr.mark_tested_if_newer  # round 4: the saved test's writes compare-and-set

    def slow_probe(connector_id, **kw):
        time.sleep(2.5)  # slow but alive: the interrupt finds no socket to end
        return True, "Connected", {}

    def spy_mark(connector_id, ok, **kw):
        marks.append(ok)
        return real_mark(connector_id, ok, **kw)

    monkeypatch.setattr(probe_mod, "probe_saved_connector", slow_probe)
    monkeypatch.setattr(sr, "mark_tested_if_newer", spy_mark)
    r = world.a.post(f"/api/v1/connectors/saved/{cid}/test")
    time.sleep(3.0)
    connector_lane.reset_for_tests()
    print(f"\nD321r2[7] answered={r.json()} late marks={marks}")
    assert r.json().get("success") is False, r.text[:300]
    # Round 3: the deadline records the failure it answered; the late
    # success behind it is never stored.
    assert marks == [False], ("the stored badge disagrees with the answer", marks)
    from src.ai.copilot.tool_deadline import saved_test_deadline_seconds

    monkeypatch.delenv("DATAFLOW_SAVED_TEST_DEADLINE_SECONDS")
    assert saved_test_deadline_seconds() < 60  # under the web's 60 s


def test_an_abandoned_validate_records_no_approval_and_no_second_run(placed, monkeypatch):  # noqa: F811
    pr = _router("preflight_router")
    monkeypatch.setenv("DATAFLOW_PREFLIGHT_DEADLINE_SECONDS", "1")
    approvals: list = []

    def slow_preflight(body, http_request):
        time.sleep(6.0)  # past the 1 s deadline and the 4 s answer reserve
        return {"passed": True, "gates": [], "blockers": []}

    monkeypatch.setattr(pr, "_run_preflight_blocking", slow_preflight)
    monkeypatch.setattr(pr, "_record_validate_approval", lambda body, result: approvals.append(result))
    r = _client().post("/api/v1/preflight/run", json={
        "columns": ["ID"], "mappings": [{"source": "ID", "target": "ID"}],
        "source_kind": "database", "source_type": "postgresql", "source_table": "t",
        "source_config": {"type": "postgresql", "host": "127.0.0.1", "port": 1, "database": "x",
                          "username": "u", "password": "p"},
        "dest_kind": "file_export", "dest_type": "csv", "sync_mode": "full_refresh_append",
    })
    time.sleep(2.5)
    print(f"\nD321r2[7b] passed={r.json().get('passed')} late approvals={len(approvals)}")
    assert r.status_code == 200 and r.json()["passed"] is False, r.text[:300]
    assert approvals == [], "a Validate the route refused at its deadline recorded an approval"


# -- 8. user copy: Map says what it fell back from ----------------------------


def test_map_says_when_it_fell_back_because_the_lane_was_busy(placed, monkeypatch):  # noqa: F811
    from services import connector_lane

    async def busy(*_a, **_k):
        raise connector_lane.ConnectorLaneBusy("busy", scope="server", retry_after=5)

    monkeypatch.setattr(connector_lane, "run_connector_route", busy)
    r = _client().post("/api/v1/transfer/map", json={
        "source_columns": ["id"], "target_columns": ["id"], "target_key_columns": ["id"],
        "destination": {**_oracle_endpoint(1), "format": "postgresql"}, "use_llm": False,
    })
    assert r.status_code == 200, r.text[:300]
    notes = r.json().get("destination_probe_fallbacks")
    assert notes and notes[0]["probe"] == "destination_keys" and notes[0]["reason"] == "busy", notes
    assert "busy" in notes[0]["message"] and "_" not in notes[0]["message"], notes


# -- 9. authz before admission; the heartbeat is not a waiter -----------------


def test_a_refused_saved_test_never_takes_a_lane_slot(placed, monkeypatch):  # noqa: F811
    from services import connector_lane

    calls: list = []
    real = connector_lane.run_connector_route

    async def spy(*a, **k):
        calls.append(a[0] if a else k.get("tool"))
        return await real(*a, **k)

    monkeypatch.setattr(connector_lane, "run_connector_route", spy)
    r = _client().post("/api/v1/connectors/saved/no-such-connector/test")
    assert r.status_code == 404, r.text[:300]
    assert calls == [], calls


def test_the_heartbeat_does_not_count_itself_as_waiting(fresh_lane, ready_app):
    from starlette.concurrency import run_in_threadpool

    release = threading.Event()

    async def main():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=ready_app), base_url="http://api") as c:
            await c.get("/health")
            await asyncio.sleep(0.1)
            hogs = [asyncio.ensure_future(run_in_threadpool(release.wait, 30)) for _ in range(40)]
            await asyncio.sleep(0.3)
            first = (await c.get("/health")).json()
            await asyncio.sleep(2.0)  # the sampler's heartbeat now waits for a token
            second = await c.get("/health")
            release.set()
            await asyncio.gather(*hogs)
            return first, second.json(), second.text

    try:
        first, second, text = asyncio.run(main())
    finally:
        release.set()
    pool = second["api_pool"]["pools"]["threadpool"]
    print(f"\nD321r2[9] threadpool={pool}")
    assert pool["busy"] == 40 and pool["waiting"] == 0, pool  # no request waits: only our heartbeat
    assert pool["saturated"] is True  # but the heartbeat did wait, past the bound
    assert "-0.0" not in text
