"""The connector lane: route bodies that wait on a customer's system (D321).

Validate (``POST /preflight/run``), ``POST /transfer/introspect``, the saved
connector test, the query console's schema probe, a shape preview against a
live destination and the CDC capture inventory used to run on the API's
shared thread pools: Starlette's ``run_in_threadpool`` (anyio's 40 tokens,
which the tenant, IP-allowlist, auth and audit middlewares also need) or
``asyncio.to_thread`` (the loop's default executor, 8 threads on 4 CPUs,
which ``GET /jobs`` and most metadata routes use). Validate kept its thread
past its deadline (``asyncio.shield``), introspect had no deadline at all.
Forty-five Validates against a host that accepts and never answers held every
anyio token: every route, ``/health`` included, answered after 17 s, and
``/health`` still said "healthy" (verify sweep, 4871b9699 and 194281a86).

Those route bodies now run here, on a :class:`ConnectorExecutor` of their own
(threads named ``connector-lane``), never on a pool a middleware or a metadata
route waits for:

* a fixed number of workers (``DATAFLOW_CONNECTOR_LANE_WORKERS``, default 16),
  a share per workspace (``DATAFLOW_CONNECTOR_LANE_WORKSPACE_MAX``, default 6)
  and per tenant (``DATAFLOW_CONNECTOR_LANE_TENANT_MAX``, default 10, always
  below the workers): the tenant is the workspace's organization, or the
  signed-in account when the workspace has none, so one person across many
  workspaces cannot take every worker (D321 round 2);
* the bound (D321 round 3): a call past its deadline that is still running
  keeps counting against both shares until it ends, so a workspace holds at
  most 6 lane threads and a tenant at most 10, live or stuck. The lane adds
  one replacement worker per stuck call, up to the 16 workers, so one tenant
  can never use up the replacements. Within that,
  ``DATAFLOW_CONNECTOR_LANE_WORKSPACE_STUCK_MAX`` (default 3) and
  ``DATAFLOW_CONNECTOR_LANE_TENANT_STUCK_MAX`` (default 6) are admission
  thresholds: a workspace or tenant holding that many calls past their
  deadline starts no new call until they end. When the stuck calls plus the
  live calls of tenants that hold stuck calls reach the worker count, those
  tenants are refused first, unless they hold fewer calls than the floor
  (a fifth of the workers, at least 2: 3 by default);
* shrinking shares (D321 round 4): once calls past their deadline hold half
  the replacement workers (8 stuck by default), every tenant, clean ones
  included, may hold at most half of the workers the other tenants leave free
  (32 minus their calls), stuck calls included, and never less than the
  floor. Each burst
  takes at most half of what is left, so a healthy tenant keeps a share and a
  tenant with one stuck call is not refused for the stuck calls of others.
  The floor is not a reservation: enough tenants whose systems hang, each
  holding its floor, still fill the lane, and then every call is refused;
* a deadline per call: the route's own budget (Validate's preflight deadline,
  the tool deadline for introspect and probes). At the deadline the caller
  answers and the connections the call opened are interrupted; the call
  keeps counting against its workspace's and tenant's shares until it ends;
* a thread Python cannot kill is *counted*: an abandoned call keeps its worker
  (it is a lane thread, so it can never take a middleware or metadata slot)
  and the lane starts at most one replacement per abandoned call, up to
  ``max_workers`` extra. When abandoned calls hold every worker the lane may
  run (``2 x max_workers``), every new call is refused;
* fast refusal: a call that finds a share or every worker taken is answered
  ``503`` ``CONNECTOR_LANE_BUSY`` with ``Retry-After`` at once (the
  ``ApiError`` envelope ``SCHEDULE_SAVES_BUSY`` uses), never queued; its
  ``scope`` is ``workspace``, ``tenant`` or ``server``. Nothing reached the
  customer's system;
* a call the route stopped waiting for is marked abandoned
  (:func:`src.ai.copilot.tool_deadline.call_abandoned`): a route body checks
  it before it persists an outcome, so a late write never contradicts the
  answer the route already gave.

The lane's state is informational for health: it marks ``/health``
"degraded" and is logged when it turns unhealthy, but never takes the pod
out of rotation (one customer's dead tunnel retried across pods would drain
every pod); the shares above contain a tenant's problem.

The waiting itself takes no thread: the route awaits the worker's future.
A route body may still call the connector executor itself (a parallel probe,
a destination connect): that is a different pool, so a lane worker never
waits on a worker of its own pool.
"""

from __future__ import annotations

import inspect
import logging
import threading
import time
from collections.abc import Callable
from typing import Any

from services.api_errors import ApiError
from services.connector_executor import (
    DEFAULT_WORKERS,
    DEFAULT_WORKSPACE_MAX,
    ConnectorCallTimeout,
    ConnectorCapacityExceeded,
    ConnectorExecutor,
    ConnectorShareExceeded,
    _int_setting,
)

logger = logging.getLogger(__name__)

LANE_BUSY_CODE = "CONNECTOR_LANE_BUSY"
#: What the 503 tells the caller to wait while the lane's calls are live ones.
RETRY_AFTER_SECONDS = 5
#: ... and while abandoned calls hold every worker (they end on their own).
STUCK_RETRY_AFTER_SECONDS = 30

#: How long a workspace's organization is remembered for the tenant share.
TENANT_CACHE_SECONDS = 300.0
_TENANT_CACHE_MAX = 4096

_lane: ConnectorExecutor | None = None
_lane_lock = threading.Lock()
_orgs: dict[str, tuple[str, float]] = {}


class ConnectorLaneBusy(ApiError):
    """No connector-lane slot for this call: retriable, nothing was started."""

    def __init__(self, message: str, *, scope: str, retry_after: int) -> None:
        super().__init__(
            503,
            LANE_BUSY_CODE,
            message,
            retry_after_sec=retry_after,
            extra={"scope": scope, "retriable": True},
        )


def get_lane() -> ConnectorExecutor:
    global _lane
    with _lane_lock:
        if _lane is None:
            _lane = ConnectorExecutor(
                name="connector-lane",
                label="connector lane",
                max_workers=_int_setting("DATAFLOW_CONNECTOR_LANE_WORKERS", DEFAULT_WORKERS),
                workspace_max=_int_setting("DATAFLOW_CONNECTOR_LANE_WORKSPACE_MAX", DEFAULT_WORKSPACE_MAX),
                tenant_max=_int_setting("DATAFLOW_CONNECTOR_LANE_TENANT_MAX", 10),
                workspace_stuck_max=_int_setting("DATAFLOW_CONNECTOR_LANE_WORKSPACE_STUCK_MAX", 3),
                tenant_stuck_max=_int_setting("DATAFLOW_CONNECTOR_LANE_TENANT_STUCK_MAX", 6),
            )
        return _lane


def snapshot() -> dict[str, Any]:
    return get_lane().snapshot()


def readiness() -> dict[str, Any]:
    """Full state, workspace ids and stuck hosts included: server-side use only."""
    return get_lane().readiness()


def public_health() -> dict[str, Any]:
    """Counts and booleans for the public health bodies (D321 round 2)."""
    return get_lane().public_health()


def prometheus_lines() -> list[str]:
    return get_lane().prometheus_lines("connector_lane")


def reset_for_tests() -> None:
    """Drop the lane so the next call re-reads the environment."""
    global _lane
    with _lane_lock:
        if _lane is not None:
            # Idle workers end now; a worker still running ends with its call.
            _lane._pool.shutdown(wait=False)
        _lane = None
    _orgs.clear()


def _org_of(workspace: str) -> str:
    """The organization a workspace belongs to ("" when none or unreadable)."""
    try:
        from services.team_store import get_workspace

        ws = get_workspace(workspace)
    except Exception as exc:  # noqa: BLE001 - the share falls back to the account
        logger.debug("connector lane: organization of %s not read: %s", workspace, exc)
        return ""
    return str(getattr(ws, "org_id", "") or "") if ws is not None else ""


async def _tenant_key(workspace: str) -> str:
    """The share key above the workspace: its organization, else the account.

    The organization is read once per workspace and remembered for
    ``TENANT_CACHE_SECONDS``; the read runs on the middleware lane (a store
    read, like the auth middleware's), never on the event loop.
    """
    org = _cached_org(workspace) if workspace else ""
    if org is None:
        from services.call_lanes import middleware_lane

        org = _remember_org(workspace, await middleware_lane.run_sync(_org_of, workspace))
    return _tenant_from(org, workspace)


def tenant_key_now(workspace: str) -> str:
    """:func:`_tenant_key` for a caller already on a worker thread.

    The MCP connector pool keys its pressure share by organization the same
    way (D321 r5): one organization's workspaces together, from the same
    cache, so a lookup is one store read per workspace per cache period.
    """
    org = _cached_org(workspace) if workspace else ""
    if org is None:
        org = _remember_org(workspace, _org_of(workspace))
    return _tenant_from(org, workspace)


def _cached_org(workspace: str) -> str | None:
    cached = _orgs.get(workspace)
    return cached[0] if cached is not None and cached[1] > time.monotonic() else None


def _remember_org(workspace: str, org: str) -> str:
    if len(_orgs) >= _TENANT_CACHE_MAX:
        _orgs.clear()
    _orgs[workspace] = (org, time.monotonic() + TENANT_CACHE_SECONDS)
    return org


def _tenant_from(org: str, workspace: str) -> str:
    from services.workspace_filter import current_actor

    if org:
        return f"org:{org}"
    actor = current_actor()
    if actor:
        return f"account:{actor}"
    return f"workspace:{workspace}"


def _calls(n: int) -> str:
    return f"{n} call{'' if n == 1 else 's'}"


def _busy(exc: ConnectorCapacityExceeded, what: str) -> ConnectorLaneBusy:
    """The public 503 for a refusal; the detailed text stays in the server log.

    The executor's own text can name other workspaces' stuck calls and their
    hosts, so the body carries a fixed sentence and counts only.
    """
    snap = get_lane().snapshot()
    logger.warning("connector lane refused %s: %s", what, exc)
    if isinstance(exc, ConnectorShareExceeded):
        if exc.scope == "workspace":
            subject, own = "this workspace already has", "its"
        else:  # tenant: the organization's (or account's) workspaces together
            subject, own = "your workspaces already have", "their"
        if exc.stuck:
            past = exc.past_deadline or exc.held
            held = (
                f"{_calls(exc.held)} waiting on connected systems, {past} of them past "
                f"{'its' if past == 1 else 'their'} deadline"
                if exc.held > past
                else (
                    "1 call past its deadline that is still waiting on a connected system"
                    if past == 1
                    else f"{past} calls past their deadline that are still waiting on connected systems"
                )
            )
            return ConnectorLaneBusy(
                f"{what} was not started: {subject} {held}. Nothing reached your system. "
                + (
                    "Check the system that call is waiting on; Datawrap frees its worker when it ends."
                    if max(exc.held, past) == 1
                    else "Check the systems those calls are waiting on; Datawrap frees their workers "
                    "as they end."
                ),
                scope=exc.scope,
                retry_after=STUCK_RETRY_AFTER_SECONDS,
            )
        return ConnectorLaneBusy(
            f"{what} was not started: {subject} {_calls(exc.held)} waiting on connected "
            f"systems, {own} share of this server. Nothing reached your system. Try again "
            "in a few seconds, or check the systems "
            f"{'that call is' if exc.held == 1 else 'those calls are'} waiting on.",
            scope=exc.scope,
            retry_after=RETRY_AFTER_SECONDS,
        )
    stuck = snap["stuck_workers"] >= snap["max_workers"]
    return ConnectorLaneBusy(
        f"{what} was not started: every worker this server has for calls to connected "
        f"systems is busy ({snap['in_flight']} calls, {snap['stuck_workers']} of them past "
        "their deadline). Nothing reached your system. Try again shortly.",
        scope="server",
        retry_after=STUCK_RETRY_AFTER_SECONDS if stuck else RETRY_AFTER_SECONDS,
    )


async def run_connector_route(
    tool: str,
    fn: Callable[[], Any],
    *,
    seconds: float,
    on_timeout: Callable[[str], Any],
    what: str,
    reserve: float = 0.0,
    interrupt: bool = True,
) -> Any:
    """Run ``fn`` on the connector lane under a ``seconds`` deadline.

    ``tool`` is the internal name (logs, the operator's stuck-call labels);
    ``what`` is what the user asked for, in their words ("Validate",
    "Reading the schemas"): every message the user sees names ``what``.

    ``fn`` runs inside ``deadline_scope(seconds)``: its statements carry the
    remaining budget and its optional steps are bounded. The caller waits
    ``seconds + reserve`` (the reserve lets ``fn`` answer with what it has),
    then answers ``on_timeout(message)`` (awaited when it is a coroutine); the
    call is marked abandoned (:func:`call_abandoned`) and its connections are
    interrupted unless ``interrupt`` is False. A refusal raises
    :class:`ConnectorLaneBusy` (503 with Retry-After).
    """
    from services.workspace_filter import current_workspace_stamp
    from src.ai.copilot.tool_deadline import (
        _Progress,
        deadline_scope,
        deadline_timeout_message,
        interrupt_connections,
        settle_or_abandon,
        stuck_label,
    )

    progress = _Progress(limit=seconds)

    def work() -> Any:
        with deadline_scope(seconds, progress):
            return fn()

    def abandoned() -> None:
        progress.abandoned = True
        if interrupt:
            interrupt_connections(progress)

    workspace = current_workspace_stamp(for_write=False)
    tenant = await _tenant_key(workspace)
    try:
        return await get_lane().run_async(
            tool,
            work,
            workspace=workspace,
            tenant=tenant,
            seconds=seconds + reserve,
            describe_timeout=lambda: deadline_timeout_message(what, seconds, progress),
            label=lambda: stuck_label(tool, progress),
            interrupt=abandoned,
            # A worker writing its outcome at the deadline is waited for, so
            # the answer never contradicts what it stored (D321 round 3).
            settle=lambda final: settle_or_abandon(progress, final),
        )
    except ConnectorCallTimeout as exc:
        progress.abandoned = True  # before the answer, whatever the interrupt's pace
        answer = on_timeout(str(exc))
        return await answer if inspect.isawaitable(answer) else answer
    except ConnectorCapacityExceeded as exc:
        raise _busy(exc, what) from None
