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

* a fixed number of workers (``DATAFLOW_CONNECTOR_LANE_WORKERS``, default 16)
  and a share per workspace (``DATAFLOW_CONNECTOR_LANE_WORKSPACE_MAX``,
  default 6);
* a deadline per call: the route's own budget (Validate's preflight deadline,
  the tool deadline for introspect and probes). At the deadline the caller
  answers, the connections the call opened are interrupted, and the call stops
  counting against its workspace;
* a thread Python cannot kill is *counted*: an abandoned call keeps its worker
  (it is a lane thread, so it can never take a middleware or metadata slot)
  and the lane starts at most one replacement per abandoned call, up to
  ``max_workers`` extra. When abandoned calls hold every worker the lane may
  run (``2 x max_workers``), every new call is refused;
* fast refusal: a call that finds its workspace share or every worker taken is
  answered ``503`` ``CONNECTOR_LANE_BUSY`` with ``Retry-After`` at once (the
  ``ApiError`` envelope ``SCHEDULE_SAVES_BUSY`` uses), never queued. Nothing
  reached the customer's system.

The waiting itself takes no thread: the route awaits the worker's future.
A route body may still call the connector executor itself (a parallel probe,
a destination connect): that is a different pool, so a lane worker never
waits on a worker of its own pool.
"""

from __future__ import annotations

import inspect
import logging
import threading
from collections.abc import Callable
from typing import Any

from services.api_errors import ApiError
from services.connector_executor import (
    ConnectorCallTimeout,
    ConnectorCapacityExceeded,
    ConnectorExecutor,
    ConnectorPoolSaturated,
)

logger = logging.getLogger(__name__)

LANE_BUSY_CODE = "CONNECTOR_LANE_BUSY"
#: What the 503 tells the caller to wait while the lane's calls are live ones.
RETRY_AFTER_SECONDS = 5
#: ... and while abandoned calls hold every worker (they end on their own).
STUCK_RETRY_AFTER_SECONDS = 30

_lane: ConnectorExecutor | None = None
_lane_lock = threading.Lock()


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
                workers_setting="DATAFLOW_CONNECTOR_LANE_WORKERS",
                workspace_setting="DATAFLOW_CONNECTOR_LANE_WORKSPACE_MAX",
            )
        return _lane


def snapshot() -> dict[str, Any]:
    return get_lane().snapshot()


def readiness() -> dict[str, Any]:
    return get_lane().readiness()


def reset_for_tests() -> None:
    """Drop the lane so the next call re-reads the environment."""
    global _lane
    with _lane_lock:
        if _lane is not None:
            # Idle workers end now; a worker still running ends with its call.
            _lane._pool.shutdown(wait=False)
        _lane = None


def _busy(exc: ConnectorCapacityExceeded, what: str) -> ConnectorLaneBusy:
    """The public 503 for a refusal; the detailed text stays in the server log.

    The executor's own text can name other workspaces' stuck calls and their
    hosts, so the body carries a fixed sentence and counts only.
    """
    snap = get_lane().snapshot()
    stuck = snap["stuck_workers"] >= snap["max_workers"]
    logger.warning("connector lane refused %s: %s", what, exc)
    if not isinstance(exc, ConnectorPoolSaturated):
        return ConnectorLaneBusy(
            f"{what} was not started: this workspace already has "
            f"{snap['workspace_max']} calls waiting on connected systems, its share "
            "of the connector lane. Nothing reached your system. Try again in a few "
            "seconds, or check the systems those calls are waiting on.",
            scope="workspace",
            retry_after=RETRY_AFTER_SECONDS,
        )
    return ConnectorLaneBusy(
        f"{what} was not started: every connector-lane worker on this server is "
        f"busy ({snap['in_flight']} calls waiting on connected systems, "
        f"{snap['stuck_workers']} of them past their deadline). Nothing reached your "
        "system. Try again shortly.",
        scope="server",
        retry_after=STUCK_RETRY_AFTER_SECONDS if stuck else RETRY_AFTER_SECONDS,
    )


async def run_connector_route(
    tool: str,
    fn: Callable[[], Any],
    *,
    seconds: float,
    on_timeout: Callable[[str], Any],
    reserve: float = 0.0,
    what: str = "",
    title: str = "",
    interrupt: bool = True,
) -> Any:
    """Run ``fn`` on the connector lane under a ``seconds`` deadline.

    ``fn`` runs inside ``deadline_scope(seconds)``: its statements carry the
    remaining budget and its optional steps are bounded. The caller waits
    ``seconds + reserve`` (the reserve lets ``fn`` answer with what it has),
    then answers ``on_timeout(message)`` (awaited when it is a coroutine) and
    the call's connections are interrupted unless ``interrupt`` is False.
    A refusal raises :class:`ConnectorLaneBusy` (503 with Retry-After).
    """
    from services.workspace_filter import current_workspace_stamp
    from src.ai.copilot.tool_deadline import (
        _Progress,
        deadline_scope,
        deadline_timeout_message,
        interrupt_connections,
        stuck_label,
    )

    progress = _Progress(limit=seconds)

    def work() -> Any:
        with deadline_scope(seconds, progress):
            return fn()

    try:
        return await get_lane().run_async(
            tool,
            work,
            workspace=current_workspace_stamp(for_write=False),
            seconds=seconds + reserve,
            describe_timeout=lambda: deadline_timeout_message(title or tool, seconds, progress),
            label=lambda: stuck_label(tool, progress),
            interrupt=(lambda: interrupt_connections(progress)) if interrupt else None,
        )
    except ConnectorCallTimeout as exc:
        answer = on_timeout(str(exc))
        return await answer if inspect.isawaitable(answer) else answer
    except ConnectorCapacityExceeded as exc:
        raise _busy(exc, what or tool) from None
