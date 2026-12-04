"""Bounded thread lanes for calls that wait on a customer's system (D321).

``asyncio.to_thread`` runs on the event loop's *default* executor, which has
``min(32, cpus + 4)`` threads and is shared by every ``/api/v1`` route that
offloads a store read. A connector test or an MCP tool call held one of those
threads for its whole deadline (15-45 s per call, minutes for a plan through a
dead tunnel). A handful of them in flight starved the metadata routes: with 16
connector tests against a host that accepts and never answers, ``GET
/api/v1/jobs`` took 28.5 s and the tests themselves queued past their own
15 s budget (measured on this branch, 4 CPUs, 8 default threads), while
``/health`` (no thread) still answered.

Each lane is its own bounded pool, so waiting on external systems can only
queue behind other waits of the same kind, never in front of the short routes.
A connector wait that finds every thread of its lane taken is refused at once
(:func:`run_in_lane_or_refuse`) instead of queuing behind the others.

The middlewares (tenant, IP allowlist, auth, audit) and the health probes have
a lane of their own as well, :data:`middleware_lane`: anyio threads under a
limiter of their own, so a request's middleware work never waits for a token
of anyio's default limiter, which every plain ``def`` route and
``run_in_threadpool`` call shares (D321: 45 Validates against a silent host
held all 40 tokens and every request, ``/health`` included, waited 17 s).

Settings (``DATAWRAP_*`` is read before ``DATAFLOW_*``):

``DATAFLOW_LANE_CONNECTOR_THREADS``  connector calls awaited by async routes
                                     (default 48: the connector executor's
                                     workers plus its replacement workers,
                                     with room for fast capacity refusals)
``DATAFLOW_LANE_MCP_TOOL_THREADS``   MCP tool executions (default 32)
``DATAFLOW_LANE_MIDDLEWARE_THREADS`` middleware and health-probe store reads
                                     (default 32)
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextvars
import functools
import threading
from collections.abc import Callable
from typing import Any

import anyio
import anyio.to_thread
from anyio.lowlevel import RunVar

from services.brand_env import getenv_brand

_DEFAULTS = {"connector": 48, "mcp_tool": 32, "middleware": 32}
_LOCK = threading.Lock()
_POOLS: dict[str, concurrent.futures.ThreadPoolExecutor] = {}
_BUSY: dict[str, int] = {}
#: Calls handed to a lane and not finished yet (running or waiting for a thread).
_ADMITTED: dict[str, int] = {}
_REFUSED: dict[str, int] = {}
#: anyio limiters are bound to their event loop: one per loop.
_MIDDLEWARE_LIMITER: RunVar[anyio.CapacityLimiter] = RunVar("df_middleware_limiter")


class LaneFull(RuntimeError):
    """Every thread of a lane is taken; the call was not started."""


def lane_size(name: str) -> int:
    raw = str(getenv_brand(f"DATAFLOW_LANE_{name.upper()}_THREADS", "") or "").strip()
    try:
        value = int(float(raw)) if raw else _DEFAULTS.get(name, 16)
    except ValueError:
        value = _DEFAULTS.get(name, 16)
    return value if value > 0 else _DEFAULTS.get(name, 16)


def _pool(name: str) -> concurrent.futures.ThreadPoolExecutor:
    with _LOCK:
        pool = _POOLS.get(name)
        if pool is None:
            pool = concurrent.futures.ThreadPoolExecutor(
                max_workers=lane_size(name), thread_name_prefix=f"lane-{name}"
            )
            _POOLS[name] = pool
        return pool


def _counted(name: str, fn: Callable[[], Any]) -> Any:
    with _LOCK:
        _BUSY[name] = _BUSY.get(name, 0) + 1
    try:
        return fn()
    finally:
        with _LOCK:
            _BUSY[name] = _BUSY.get(name, 1) - 1


async def run_in_lane(name: str, fn: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
    """``asyncio.to_thread`` on lane ``name`` (context variables carried over)."""
    loop = asyncio.get_running_loop()
    ctx = contextvars.copy_context()
    call = functools.partial(ctx.run, fn, *args, **kwargs)
    return await loop.run_in_executor(_pool(name), _counted, name, call)


async def run_in_lane_or_refuse(name: str, fn: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
    """:func:`run_in_lane`, refused with :class:`LaneFull` when the lane is full.

    A full lane used to queue the call behind waits on dead hosts for as long
    as they took; now the caller answers at once (D321).
    """
    size = lane_size(name)
    with _LOCK:
        if _ADMITTED.get(name, 0) >= size:
            _REFUSED[name] = _REFUSED.get(name, 0) + 1
            raise LaneFull(f"all {size} threads of the {name} lane are waiting on connected systems")
        _ADMITTED[name] = _ADMITTED.get(name, 0) + 1
    try:
        return await run_in_lane(name, fn, *args, **kwargs)
    finally:
        with _LOCK:
            _ADMITTED[name] = max(0, _ADMITTED.get(name, 1) - 1)


def middleware_limiter() -> anyio.CapacityLimiter:
    """This event loop's limiter for middleware threads."""
    try:
        return _MIDDLEWARE_LIMITER.get()
    except LookupError:
        limiter = anyio.CapacityLimiter(lane_size("middleware"))
        _MIDDLEWARE_LIMITER.set(limiter)
        return limiter


class _MiddlewareLane:
    """``run_in_threadpool`` for middlewares, on a limiter of their own."""

    async def run_sync(self, fn: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
        call = functools.partial(fn, *args, **kwargs) if kwargs else functools.partial(fn, *args)
        # anyio copies the caller's context variables into the worker thread.
        return await anyio.to_thread.run_sync(call, limiter=middleware_limiter())


#: ``await middleware_lane.run_sync(fn, *args)`` from a middleware or a probe.
middleware_lane = _MiddlewareLane()


def snapshot() -> dict[str, dict[str, int]]:
    """Busy and maximum threads per lane, for ``/health``."""
    with _LOCK:
        lanes = {
            name: {"busy": _BUSY.get(name, 0), "max": lane_size(name)}
            for name in sorted((set(_DEFAULTS) | set(_POOLS)) - {"middleware"})
        }
        refused = dict(_REFUSED)
    for name, refusals in refused.items():
        if name in lanes:
            lanes[name]["refused_total"] = refusals
    return lanes
