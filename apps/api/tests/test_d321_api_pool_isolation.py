"""D321: connector calls never starve the threads /api/v1, its middlewares and /health need.

Verify sweep (4871b9699 and 194281a86, live): with 45 Validates against a
host that accepts and never answers, every route, ``/api/v1/health`` and root
``/health`` included, answered after 16.7-18.2 s, and ``/health`` still said
``healthy``. Validate ran on Starlette's thread pool (anyio's 40 tokens) and
kept its thread past its deadline (``asyncio.shield``); the tenant, auth and
audit middlewares need a token of the same pool for every request. Introspect
ran on the loop's default executor (8 threads here) with no deadline and
starved ``GET /jobs`` the same way.

These tests saturate the pools for real (black hole = a local TCP listener
that accepts and never sends a byte; the real process thread limits) and
assert on *counts* first: who holds which threads, how many calls the lane
runs, how many were refused, then that health and the metadata routes answer
within a small bound and that ``/health`` reports the saturation. The hole is
released after ``RELEASE_AFTER`` so pre-fix code fails on what it measures
instead of hanging the suite.
"""

from __future__ import annotations

import ast
import asyncio
import os
import socket
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

pytest.importorskip("oracledb")
httpx = pytest.importorskip("httpx")

API = Path(__file__).resolve().parents[1]

#: When the black hole lets go: pre-fix, the metadata routes wait until then.
RELEASE_AFTER = 20.0
#: An answer the operator calls "the API is up" (AC-1).
FAST = 1.0
#: Absolute ceiling for a route on a loaded runner, far below RELEASE_AFTER.
CEILING = 2.5
#: Longest wait for the hung calls to take their threads.
SETTLE_MAX = 10.0
LANE_ENV = (
    "DATAFLOW_CONNECTOR_POOL_WORKERS",
    "DATAFLOW_CONNECTOR_WORKSPACE_MAX",
    "DATAFLOW_CONNECTOR_LANE_WORKERS",
    "DATAFLOW_CONNECTOR_LANE_WORKSPACE_MAX",
    "DATAFLOW_CONNECTOR_LANE_TENANT_MAX",
    "DATAFLOW_CONNECTOR_LANE_WORKSPACE_STUCK_MAX",
    "DATAFLOW_CONNECTOR_LANE_TENANT_STUCK_MAX",
    "DATAFLOW_CONNECTOR_READY_MAX_AGE_SECONDS",
    "DATAFLOW_PREFLIGHT_DEADLINE_SECONDS",
    "DATAFLOW_TOOL_DEADLINE_SECONDS",
    "DATAFLOW_QUERY_TOOL_DEADLINE_SECONDS",
    "DATAFLOW_INTROSPECT_DEADLINE_SECONDS",
    "DATAFLOW_SAVED_TEST_DEADLINE_SECONDS",
    "DATAFLOW_API_POOL_PROBE_SECONDS",
    "DATAFLOW_API_POOL_SAMPLE_SECONDS",
    "DATAFLOW_API_POOL_NOT_READY_SECONDS",
    "DATAFLOW_API_POOL_RECOVER_SECONDS",
)


class _BlackHole:
    """Accepts TCP connections and never sends a byte; ``close`` lets go."""

    def __init__(self) -> None:
        self.server = socket.socket()
        self.server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server.bind(("127.0.0.1", 0))
        self.server.listen(256)
        self.server.settimeout(0.1)
        self.port = self.server.getsockname()[1]
        self.held: list[socket.socket] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._accept, daemon=True)
        self._thread.start()

    def _accept(self) -> None:
        while not self._stop.is_set():
            try:
                conn, _ = self.server.accept()
                self.held.append(conn)
            except OSError:
                continue

    def close(self) -> None:
        self._stop.set()
        self._thread.join(2)
        for conn in list(self.held):
            try:
                conn.close()
            except OSError:
                pass
        self.server.close()


def _lane_module():
    try:
        from services import connector_lane
    except ImportError:  # pre-fix: no lane; the test fails on what it measures
        return None
    return connector_lane


def _reset_pools() -> None:
    from services import connector_executor

    connector_executor.reset_for_tests()
    lane = _lane_module()
    if lane is not None:
        lane.reset_for_tests()


def _lane_snapshot() -> dict:
    lane = _lane_module()
    return lane.snapshot() if lane is not None else {}


def _busy_workers() -> int:
    from services import connector_executor

    return int(_lane_snapshot().get("in_flight") or 0) + int(
        connector_executor.snapshot()["in_flight"]
    )


@pytest.fixture
def hole(monkeypatch):
    for name in LANE_ENV:
        monkeypatch.delenv(name, raising=False)
    _reset_pools()
    black_hole = _BlackHole()
    timer = threading.Timer(RELEASE_AFTER, black_hole.close)
    timer.start()
    try:
        yield black_hole
    finally:
        timer.cancel()
        black_hole.close()
        # Nothing outlives the test: every worker ends once the far end is gone.
        end = time.monotonic() + 30
        while time.monotonic() < end and _busy_workers():
            time.sleep(0.2)
        left = _busy_workers()
        _reset_pools()
        assert left == 0, f"{left} connector workers still running after the test"


def _oracle_flat(port: int) -> dict:
    return {
        "type": "oracle",
        "host": "127.0.0.1",
        "port": port,
        "database": "ORCL",
        "username": "u",
        "password": "p",
    }


def _oracle_endpoint(port: int) -> dict:
    return {
        "kind": "database",
        "format": "oracle",
        "host": "127.0.0.1",
        "port": port,
        "database": "ORCL",
        "schema": "U",
        "table": "T",
        "username": "u",
        "password": "p",
    }


def _preflight_body(port: int) -> dict:
    return {
        "columns": ["ID"],
        "mappings": [{"source": "ID", "target": "ID"}],
        "source_kind": "database",
        "source_type": "oracle",
        "source_table": "T",
        "source_config": _oracle_flat(port),
        "dest_kind": "database",
        "dest_type": "oracle",
        "dest_host": "127.0.0.1",
        "dest_port": port,
        "dest_database": "ORCL",
        "dest_username": "u",
        "dest_password": "p",
        "sync_mode": "full_refresh_append",
    }


def _mcp(name: str) -> dict:
    return {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": name, "arguments": {}},
    }


PROBES = {
    "root_health": ("GET", "/health", {}),
    "health": ("GET", "/api/v1/health", {}),
    "jobs": ("GET", "/api/v1/jobs", {}),
    "connectors_saved": ("GET", "/api/v1/connectors/saved", {}),
    "mcp_list_jobs": ("POST", "/api/v1/mcp", {"json": _mcp("list_jobs")}),
}


async def _timed(client, method: str, url: str, **kw) -> tuple[float, object, dict]:
    started = time.monotonic()
    try:
        response = await asyncio.wait_for(client.request(method, url, **kw), RELEASE_AFTER + 10)
    except asyncio.TimeoutError:
        return round(time.monotonic() - started, 2), "timeout", {}
    try:
        body = response.json()
    except ValueError:
        body = {}
    return round(time.monotonic() - started, 2), response.status_code, body


async def _metadata(client, names=tuple(PROBES)) -> dict:
    results = await asyncio.gather(*[_timed(client, *PROBES[n][:2], **PROBES[n][2]) for n in names])
    return dict(zip(names, results))


def _executor_numbers(loop) -> dict:
    executor = getattr(loop, "_default_executor", None)
    if executor is None:
        return {"busy": 0, "waiting": 0}
    idle = int(getattr(getattr(executor, "_idle_semaphore", None), "_value", 0) or 0)
    return {"busy": max(0, len(executor._threads) - idle), "waiting": executor._work_queue.qsize()}


def _occupancy(loop) -> dict:
    """Who holds which threads right now (read on the loop, takes no thread)."""
    import anyio.to_thread

    stats = anyio.to_thread.current_default_thread_limiter().statistics()
    return {
        "anyio_borrowed": stats.borrowed_tokens,
        "anyio_waiting": stats.tasks_waiting,
        "default_executor": _executor_numbers(loop),
        "lane": _lane_snapshot(),
        "lane_threads": _lane_threads(),
    }


def _lane_threads() -> int:
    """Threads the current lane started (alive), whatever earlier tests left."""
    lane = _lane_module()
    if lane is None:
        return 0
    return sum(1 for t in lane.get_lane()._pool._threads if t.is_alive())


def _scenario(hole: _BlackHole, make_request, n: int, *, min_hung: int):
    """Fire ``n`` connector-bound requests at the hole; measure while they hang."""
    from src.main import app

    async def main():
        loop = asyncio.get_running_loop()
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://api", timeout=120
        ) as client:
            await _metadata(client)  # warm: first-call imports are not a hang
            baseline = await _metadata(client)
            answers: dict[int, tuple] = {}

            async def fire(i: int) -> None:
                started = time.monotonic()
                response = await make_request(client, i)
                answers[i] = (response, time.monotonic() - started)

            hung = [asyncio.create_task(fire(i)) for i in range(n)]
            # Count, not time: settled once the hole holds the hung calls and
            # nothing has changed for a second.
            end = time.monotonic() + SETTLE_MAX
            last, stable_since = None, time.monotonic()
            while time.monotonic() < end:
                await asyncio.sleep(0.1)
                now = (len(answers), len(hole.held))
                if now != last:
                    last, stable_since = now, time.monotonic()
                elif len(hole.held) >= min_hung and time.monotonic() - stable_since >= 1.0:
                    break
            occupancy = _occupancy(loop)
            answered_early = dict(answers)
            during = await _metadata(client)
            await asyncio.gather(*hung, return_exceptions=True)
            return baseline, occupancy, during, answered_early, answers

    return asyncio.run(main())


def _report(name: str, baseline: dict, occ: dict, during: dict, early: dict) -> None:
    """Before/after numbers for the PR (shown with ``-s``)."""
    lane = occ.get("lane") or {}
    print(f"\nD321[{name}] baseline={ {k: v[:2] for k, v in baseline.items()} }")
    print(f"D321[{name}] during={ {k: v[:2] for k, v in during.items()} }")
    print(
        f"D321[{name}] anyio={occ['anyio_borrowed']}+{occ['anyio_waiting']} waiting "
        f"default_executor={occ['default_executor']} lane_in_flight={lane.get('in_flight')} "
        f"lane_threads={occ['lane_threads']} refused_503={len(_refused(early))} "
        f"health={during['health'][2].get('status')}"
    )


def _limit(baseline: dict) -> float:
    """FAST, widened for a slow runner by its own warm latency, never CEILING."""
    return min(CEILING, max(FAST, 4 * max(v[0] for v in baseline.values())))


def _assert_answers(during: dict, baseline: dict, routes=tuple(PROBES)) -> None:
    limit = _limit(baseline)
    slow = {r: during[r][:2] for r in routes if during[r][1] != 200 or during[r][0] >= limit}
    assert not slow, {
        "slow": slow,
        "limit": limit,
        "baseline": {k: v[:2] for k, v in baseline.items()},
    }


def _refused(answers: dict) -> list:
    return [(r, t) for r, t in answers.values() if r.status_code == 503]


def _assert_busy_503(refused: list, scope: str) -> None:
    for response, seconds in refused:
        error = response.json()["error"]
        assert error["code"] == "CONNECTOR_LANE_BUSY", error
        assert error["scope"] == scope and error["retriable"] is True, error
        assert int(response.headers["Retry-After"]) > 0
        # Refused at once, never queued behind the hung calls.
        assert seconds < CEILING, seconds


def _many_tenants(monkeypatch) -> None:
    """Every call its own tenant: one tenant is held below the worker count
    (D321 round 3), so only many tenants can fill the whole lane."""
    import itertools

    from services import connector_lane

    ids = itertools.count()

    async def own_tenant(_workspace: str) -> str:
        return f"account:caller-{next(ids)}"

    monkeypatch.setattr(connector_lane, "_tenant_key", own_tenant)


def test_45_hung_validates_fill_the_lane_not_the_api_pool(hole, monkeypatch):
    """45 Validates against a silent host (many tenants: no per-workspace cap).

    The lane runs its 16 workers, the 29 others are refused 503 at once, no
    anyio token and no default-executor thread is taken, every metadata
    route and both healths answer fast, and /health says degraded. The pod
    stays ready: a saturated lane is customers' systems, not this pod
    (round 2; D281 AC-3).
    """
    monkeypatch.setenv("DATAFLOW_CONNECTOR_LANE_WORKSPACE_MAX", "64")
    _many_tenants(monkeypatch)
    _reset_pools()

    async def validate(client, _i):
        return await client.post("/api/v1/preflight/run", json=_preflight_body(hole.port))

    baseline, occ, during, early, answers = _scenario(hole, validate, 45, min_hung=6)
    _report("preflight x45, many tenants", baseline, occ, during, early)
    lane = occ["lane"]
    # Count first: the hung Validates hold lane threads only.
    assert occ["anyio_borrowed"] <= 1 and occ["anyio_waiting"] == 0, occ
    assert occ["default_executor"]["waiting"] == 0, occ
    assert lane.get("in_flight") == lane.get("max_workers") == 16, occ
    assert occ["lane_threads"] == 16, occ
    refused = _refused(early)
    assert len(refused) == 45 - 16 == len(early), (len(refused), len(early))
    _assert_busy_503(refused, "server")
    _assert_answers(during, baseline)
    # The saturation is reported; liveness stays 200 and the API pools are
    # fine, so the pod stays ready (informational, round 2).
    for name in ("root_health", "health"):
        _latency, status, body = during[name]
        assert status == 200
        assert body["status"] == "degraded", body
        assert body["api_pool"]["ready"] is True, body["api_pool"]
        assert body["connector_lane"]["ok"] is False, body["connector_lane"]
        assert "connector lane" in body["detail"], body["detail"]
    # Every Validate got an answer; the hung ones once the host let go.
    assert len(answers) == 45


def test_45_hung_validates_in_one_workspace_take_only_its_share(hole):
    """Defaults: one workspace runs its 6 lane calls; the other 39 are a 503
    naming the workspace's share, and the API answers as before."""

    async def validate(client, _i):
        return await client.post("/api/v1/preflight/run", json=_preflight_body(hole.port))

    baseline, occ, during, early, _answers = _scenario(hole, validate, 45, min_hung=6)
    _report("preflight x45, one workspace", baseline, occ, during, early)
    lane = occ["lane"]
    assert occ["anyio_borrowed"] <= 1 and occ["anyio_waiting"] == 0, occ
    assert lane.get("in_flight") == lane.get("workspace_max") == 6, occ
    assert sum(lane.get("per_workspace", {}).values()) == 6, lane
    refused = _refused(early)
    assert len(refused) == 39 == len(early), len(refused)
    _assert_busy_503(refused, "workspace")
    _assert_answers(during, baseline)


def test_hung_introspects_never_take_the_default_executor(hole, monkeypatch):
    """The probe's {'jobs': (17.3, 200)}: introspect held the 8 default-executor
    threads GET /jobs needs. Now 24 of them fill the lane, 8 are refused."""
    monkeypatch.setenv("DATAFLOW_CONNECTOR_LANE_WORKSPACE_MAX", "64")
    _many_tenants(monkeypatch)
    _reset_pools()

    async def introspect(client, _i):
        return await client.post(
            "/api/v1/transfer/introspect",
            json={
                "source": _oracle_endpoint(hole.port),
                "destination": {"kind": "file_export", "format": "csv"},
            },
        )

    baseline, occ, during, early, _answers = _scenario(hole, introspect, 24, min_hung=8)
    _report("introspect x24, many tenants", baseline, occ, during, early)
    assert occ["default_executor"] == {"busy": 0, "waiting": 0}, occ
    assert occ["anyio_borrowed"] <= 1, occ
    assert occ["lane"].get("in_flight") == 16, occ
    refused = _refused(early)
    assert len(refused) == 8 == len(early)
    _assert_busy_503(refused, "server")
    _assert_answers(during, baseline)
    assert during["health"][2]["status"] == "degraded"


def test_a_saturated_api_pool_is_reported_and_middlewares_do_not_wait_for_it(monkeypatch):
    """AC-2 and middleware isolation, with anyio's default pool held for real.

    45 blocking calls hold all 40 tokens (5 more wait). /health answers fast
    and says degraded at once; held past the not-ready window (lowered for
    the test, never raised) it says not ready and /health/ready is 503. GET
    /jobs, which passes the tenant, auth and audit middlewares and needs no
    anyio token, answers fast throughout: middleware work no longer queues
    behind route work.
    """
    import anyio.to_thread
    from starlette.concurrency import run_in_threadpool

    from src.main import app

    monkeypatch.setenv("DATAFLOW_API_POOL_SAMPLE_SECONDS", "0.2")
    monkeypatch.setenv("DATAFLOW_API_POOL_NOT_READY_SECONDS", "1.5")
    release = threading.Event()

    async def main():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://api", timeout=60
        ) as client:
            await _metadata(client, ("root_health", "jobs"))
            await _timed(client, "GET", "/health/ready")  # warm its shared cache (M-8)
            baseline = await _metadata(client, ("root_health", "jobs"))
            hogs = [
                asyncio.ensure_future(run_in_threadpool(release.wait, RELEASE_AFTER))
                for _ in range(45)
            ]
            await asyncio.sleep(0.8)
            stats = anyio.to_thread.current_default_thread_limiter().statistics()
            try:
                early = await _metadata(client, ("root_health", "health", "jobs"))
                await asyncio.sleep(2.0)  # past the not-ready window
                during = await _metadata(client, ("root_health", "health", "jobs"))
                ready = await _timed(client, "GET", "/health/ready")
            finally:
                release.set()
                await asyncio.gather(*hogs)
            return baseline, stats, early, during, ready

    baseline, stats, early, during, ready = asyncio.run(main())
    print(
        f"\nD321[api pool held] anyio={stats.borrowed_tokens}/{stats.total_tokens} "
        f"waiting={stats.tasks_waiting} during={ {k: v[:2] for k, v in during.items()} } "
        f"ready={ready[:2]} status={during['root_health'][2].get('status')}"
    )
    # The limiter's own count may include the sampler's heartbeat (one at
    # most); the reported count is the requests' alone (D321 round 2, #9).
    assert stats.borrowed_tokens == stats.total_tokens and stats.tasks_waiting in (5, 6), stats
    assert early["health"][2]["api_pool"]["pools"]["threadpool"]["waiting"] == 5, early["health"][2]
    widened = {**baseline, "health": baseline["root_health"]}
    for measured in (early, during):
        _assert_answers(measured, widened, ("root_health", "health", "jobs"))
    for name in ("root_health", "health"):
        body = early[name][2]
        assert body["status"] == "degraded", body
        pools = body["api_pool"]["pools"]
        assert pools["threadpool"]["saturated"] is True, pools
        assert pools["middleware"]["saturated"] is False, pools
        body = during[name][2]
        assert body["status"] == "degraded" and body["ready"] is False, body
        assert body["api_pool"]["pools"]["threadpool"]["starved"] is True, body["api_pool"]
    latency, status, body = ready
    # A starved pod answers readiness at once, without waiting for the
    # dependency checks (round 3: that wait was the 2.5 s flake's cause).
    assert status == 503 and body["api_pool"]["ready"] is False, body
    assert str(body.get("dependencies", "")).startswith("not checked"), body
    assert latency < CEILING, (latency, status)


def test_abandoned_lane_threads_are_counted_capped_and_refused_past_the_cap(monkeypatch):
    """Python cannot kill a thread: an abandoned call keeps its lane worker.

    With 2 workers the lane starts one replacement per abandoned call, up to
    2 more. Four uninterruptible calls past their deadline hold 4 lane
    threads and no anyio token; the fifth call is refused at once (503,
    Retry-After 30 via the route helper). When they end the lane is whole.
    """
    import anyio.to_thread

    from services import connector_lane
    from services.connector_executor import ConnectorCallTimeout, ConnectorPoolSaturated

    monkeypatch.setenv("DATAFLOW_CONNECTOR_LANE_WORKERS", "2")
    _reset_pools()
    gate = threading.Event()
    lane = connector_lane.get_lane()

    async def main():
        for i in range(4):
            with pytest.raises(ConnectorCallTimeout):
                await lane.run_async(
                    "hang",
                    lambda: gate.wait(30),
                    workspace=f"w{i}",
                    seconds=0.2,
                    describe_timeout=lambda: "hung",
                )
        snap = lane.snapshot()
        threads = _lane_threads()
        borrowed = anyio.to_thread.current_default_thread_limiter().statistics().borrowed_tokens
        started = time.monotonic()
        with pytest.raises(ConnectorPoolSaturated):
            await lane.run_async(
                "next", lambda: 1, workspace="w9", seconds=5, describe_timeout=lambda: "x"
            )
        refused_in = time.monotonic() - started
        with pytest.raises(connector_lane.ConnectorLaneBusy) as busy:
            await connector_lane.run_connector_route(
                "next", lambda: 1, seconds=5, on_timeout=lambda m: m, what="Validate"
            )
        gate.set()
        end = time.monotonic() + 10
        while lane.snapshot()["in_flight"] and time.monotonic() < end:
            await asyncio.sleep(0.05)
        after = await lane.run_async(
            "next", lambda: 7, workspace="w9", seconds=5, describe_timeout=lambda: "x"
        )
        return snap, threads, borrowed, refused_in, busy.value, after, lane.snapshot()

    try:
        snap, threads, borrowed, refused_in, busy, after, final = asyncio.run(main())
    finally:
        gate.set()
    assert snap["stuck_workers"] == snap["in_flight"] == 4 == 2 * snap["max_workers"], snap
    assert snap["per_workspace"] == {}, snap  # past the deadline: off every workspace's share
    assert threads == 4 and borrowed == 0
    assert refused_in < 0.5
    assert busy.status_code == 503 and busy.code == "CONNECTOR_LANE_BUSY"
    assert busy.retry_after_sec == connector_lane.STUCK_RETRY_AFTER_SECONDS
    assert after == 7 and final["stuck_workers"] == 0 and final["in_flight"] == 0
    _reset_pools()


def test_a_validate_past_its_deadline_stops_counting_and_holds_no_api_thread(hole, monkeypatch):
    """Validate's deadline used to leave its thread running (``asyncio.shield``).

    Lowered for a quick test, never raised: the answer is a blocked
    preflight naming the deadline, the call leaves its workspace's share at
    once, and no anyio token is held while the host is still silent.
    """
    monkeypatch.setenv("DATAFLOW_PREFLIGHT_DEADLINE_SECONDS", "2")
    from src.main import app

    async def main():
        import anyio.to_thread

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://api", timeout=60
        ) as client:
            started = time.monotonic()
            answers = await asyncio.gather(
                *[
                    client.post("/api/v1/preflight/run", json=_preflight_body(hole.port))
                    for _ in range(3)
                ]
            )
            took = time.monotonic() - started
            borrowed = anyio.to_thread.current_default_thread_limiter().statistics().borrowed_tokens
            return answers, took, borrowed, _lane_snapshot()

    answers, took, borrowed, lane = asyncio.run(main())
    assert took < RELEASE_AFTER - 5, took
    for response in answers:
        assert response.status_code == 200, response.text[:300]
        assert response.json()["passed"] is False
    assert borrowed == 0
    assert lane.get("per_workspace") == {}, lane


# --------------------------------------------------------------------------
# Every moved route runs its connector work on a lane thread (placement).
# --------------------------------------------------------------------------


@pytest.fixture
def placed(tmp_path, monkeypatch):
    """Isolated stores, a saved PostgreSQL and Oracle connector, thread recorder."""
    from tests import r4_route_harness as h

    h.isolate(tmp_path, monkeypatch)
    for name in LANE_ENV:
        monkeypatch.delenv(name, raising=False)
    _reset_pools()
    from services.connector_store import create_connector

    pg = create_connector(
        {
            "name": "d321-pg",
            "type": "postgresql",
            "role": "source",
            "workspace_id": "",
            "ssl": False,
            "host": "127.0.0.1",
            "port": 5432,
            "database": "x",
            "username": "u",
            "password": "p",
            "schema": "public",
        }
    )
    seen: list[str] = []

    def record(value):
        def fn(*_a, **_k):
            seen.append(threading.current_thread().name)
            return value

        return fn

    yield SimpleNamespace(pg=pg, seen=seen, record=record, monkeypatch=monkeypatch)
    _reset_pools()


def _client():
    from fastapi.testclient import TestClient

    from src.main import app

    return TestClient(app)


def _router(name: str):
    """The router *module* (``src.routers`` re-exports the APIRouter objects by name)."""
    import importlib

    return importlib.import_module(f"src.routers.{name}")


def _on_lane(seen: list[str]) -> None:
    assert seen and all(name.startswith("connector-lane") for name in seen), seen


def test_saved_connector_test_runs_on_the_lane(placed):
    placed.monkeypatch.setattr(
        "services.connector_probe.probe_saved_connector", placed.record((False, "silent host", {}))
    )
    r = _client().post(f"/api/v1/connectors/saved/{placed.pg.id}/test")
    assert r.status_code == 200 and r.json()["success"] is False, r.text
    _on_lane(placed.seen)


def test_query_schema_probe_runs_on_the_lane(placed):
    placed.monkeypatch.setattr(
        _router("query_router"), "_schemas_probe", placed.record((False, "silent host"))
    )
    r = _client().post("/api/v1/query/schemas", json={"connector_id": placed.pg.id})
    assert r.status_code == 200 and r.json()["connected"] is False, r.text
    _on_lane(placed.seen)


def test_cdc_capture_inventory_runs_on_the_lane(placed):
    placed.monkeypatch.setattr(
        "services.cdc_capture_inventory.inventory_pg_captures",
        placed.record({"slots": [], "publications": []}),
    )
    r = _client().get("/api/v1/ops/cdc-captures", params={"connector_id": placed.pg.id})
    assert r.status_code == 200, r.text
    _on_lane(placed.seen)


def test_transfer_introspect_runs_on_the_lane(placed):
    placed.monkeypatch.setattr(
        "src.transfer.endpoint_intelligence.introspect_endpoint", placed.record({"tables": []})
    )
    r = _client().post(
        "/api/v1/transfer/introspect",
        json={
            "source": _oracle_endpoint(1),
            "destination": {"kind": "file_export", "format": "csv"},
        },
    )
    assert r.status_code == 200, r.text
    _on_lane(placed.seen)


def test_validate_runs_on_the_lane(placed):
    preflight = _router("preflight_router")
    placed.monkeypatch.setattr(
        preflight,
        "_run_preflight_blocking",
        placed.record({"passed": False, "gates": [], "blockers": []}),
    )
    placed.monkeypatch.setattr(preflight, "_record_validate_approval", lambda *_a, **_k: None)
    r = _client().post("/api/v1/preflight/run", json=_preflight_body(1))
    assert r.status_code == 200, r.text
    _on_lane(placed.seen)


def test_shape_preview_against_a_live_destination_runs_on_the_lane(placed):
    placed.monkeypatch.setattr(
        _router("shape_router"), "_preview_sync", placed.record({"rows": []})
    )
    client = _client()
    body = {"recipe": {"steps": []}, "sample_rows": [{"a": 1}]}
    assert client.post("/api/v1/shape/preview", json=body).status_code == 200
    # Sampled rows only: CPU work, it stays where it was.
    assert placed.seen and not placed.seen[-1].startswith("connector-lane"), placed.seen
    placed.seen.clear()
    r = client.post("/api/v1/shape/preview", json={**body, "destination": _oracle_endpoint(1)})
    assert r.status_code == 200, r.text
    _on_lane(placed.seen)


def test_cdc_resume_attach_probe_runs_on_the_lane(placed):
    from src.transfer.models import EndpointConfig

    connectors_router = _router("connectors_router")

    placed.monkeypatch.setattr(
        "services.preflight_population._cdc_log_capture_gates", placed.record([])
    )
    source = EndpointConfig.from_dict(
        "database",
        {
            "kind": "database",
            "format": "postgresql",
            "host": "127.0.0.1",
            "port": 1,
            "database": "x",
            "table": "t",
            "username": "u",
            "password": "p",
        },
    )
    xfer = SimpleNamespace(sync_mode="cdc", source=source, stream_contracts=[], mappings=None)
    assert asyncio.run(connectors_router._cdc_resume_attach_refusal(xfer)) == ""
    _on_lane(placed.seen)


def test_map_key_probe_runs_on_the_lane(placed):
    placed.monkeypatch.setattr(
        "src.transfer.endpoint_intelligence.introspect_endpoint",
        placed.record({"columns": [], "primary_key_columns": []}),
    )
    r = _client().post(
        "/api/v1/transfer/map",
        json={
            "source_columns": ["id"],
            "target_columns": ["id"],
            "target_key_columns": ["id"],
            "destination": {**_oracle_endpoint(1), "format": "postgresql"},
            "use_llm": False,
        },
    )
    assert r.status_code == 200, r.text[:300]
    _on_lane(placed.seen)


# --------------------------------------------------------------------------
# Structural guard: no route hands connector I/O to a shared pool again.
# --------------------------------------------------------------------------

#: Functions that dial a customer's system (directly or through their callees).
DIALS = {
    "probe_saved_connector",
    "_schemas_probe",
    "introspect_endpoint",
    "live_schema_names",
    "inventory_pg_captures",
    "cleanup_pg_captures",
    "_cdc_log_capture_gates",
    "replay_destination_duplicate_keys",
    "_run_preflight_blocking",
    "oracle_destination_scope",
    "_test_connection_blocking",
    "_test_saved_connector",
}
SHARED_POOL = {"to_thread", "run_in_threadpool", "run_in_executor"}


def _called_names(node: ast.AST) -> set[str]:
    names = set()
    for call in ast.walk(node):
        if isinstance(call, ast.Call):
            func = call.func
            names.add(getattr(func, "id", None) or getattr(func, "attr", None) or "")
    return names


def _shared_pool_dials() -> list[str]:
    hits = []
    for path in sorted((API / "src" / "routers").glob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for fn in ast.walk(tree):
            if not isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            nested = {
                d.name: d for d in ast.walk(fn) if isinstance(d, ast.FunctionDef) and d is not fn
            }
            routed = any(
                isinstance(d, ast.Call)
                and getattr(d.func, "attr", "") in {"get", "post", "put", "patch", "delete"}
                for d in fn.decorator_list
            )
            if routed and isinstance(fn, ast.FunctionDef):
                # A plain ``def`` route runs on anyio's shared pool.
                direct = _called_names(ast.Module(body=fn.body, type_ignores=[])) - set(nested)
                if direct & DIALS:
                    hits.append(
                        f"{path.name}:{fn.lineno} def {fn.name} -> {sorted(direct & DIALS)}"
                    )
            for call in ast.walk(fn):
                if not (
                    isinstance(call, ast.Call)
                    and getattr(call.func, "attr", getattr(call.func, "id", "")) in SHARED_POOL
                ):
                    continue
                reached: set[str] = set()
                for arg in call.args:
                    if isinstance(arg, (ast.Name, ast.Attribute)):
                        name = getattr(arg, "id", None) or getattr(arg, "attr", "")
                        reached.add(name)
                        if name in nested:
                            reached |= _called_names(nested[name])
                    else:
                        reached |= _called_names(arg)
                if reached & DIALS:
                    hits.append(f"{path.name}:{call.lineno} {sorted(reached & DIALS)}")
    return sorted(set(hits))


def test_no_route_hands_connector_io_to_a_shared_pool():
    assert _shared_pool_dials() == []
