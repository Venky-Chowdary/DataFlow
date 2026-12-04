"""Can ``/api/v1`` get a thread right now? (D321 AC-2)

``/health`` answers on the event loop and never needs a thread, so it kept
saying "healthy" while every ``/api/v1`` route waited 17 s for one (verify
sweep: 45 Validates against a silent host held all 40 anyio tokens). This
module reads, without taking a thread, the pools ``/api/v1`` requests wait on:

* ``threadpool``: anyio's default limiter (every plain ``def`` route and every
  ``run_in_threadpool`` call);
* ``default_executor``: the event loop's default executor (``asyncio.to_thread``:
  ``GET /jobs`` and most metadata routes);
* ``middleware``: the middlewares' own lane (``services.call_lanes``).

A pool is *saturated* when every thread is taken and work is waiting for one.
Each read also starts one no-op heartbeat per pool (never more than one in
flight): a heartbeat that has waited longer than ``DATAFLOW_API_POOL_PROBE_SECONDS``
(default 0.5) for a thread means a request on that pool cannot start within
that bound, whatever the counters say. Neither check waits: ``/health`` stays
an event-loop answer.
"""

from __future__ import annotations

import asyncio
import time
import weakref
from typing import Any

import anyio.to_thread

from services.brand_env import getenv_brand

DEFAULT_PROBE_SECONDS = 0.5

#: loop -> pool name -> heartbeat state.
_BEATS: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, dict[str, dict[str, Any]]] = (
    weakref.WeakKeyDictionary()
)


def probe_seconds() -> float:
    raw = str(getenv_brand("DATAFLOW_API_POOL_PROBE_SECONDS", "") or "").strip()
    try:
        value = float(raw) if raw else DEFAULT_PROBE_SECONDS
    except ValueError:
        return DEFAULT_PROBE_SECONDS
    return value if value > 0 else DEFAULT_PROBE_SECONDS


def _noop() -> None:
    return None


def _limiter_numbers(limiter: Any) -> dict[str, int]:
    stats = limiter.statistics()
    return {
        "busy": int(stats.borrowed_tokens),
        "max": int(stats.total_tokens),
        "waiting": int(stats.tasks_waiting),
    }


def _executor_numbers(loop: asyncio.AbstractEventLoop) -> dict[str, int]:
    executor = getattr(loop, "_default_executor", None)
    if executor is None:  # created on first use: nothing waits on it yet
        return {"busy": 0, "max": 0, "waiting": 0}
    threads = len(getattr(executor, "_threads", ()) or ())
    idle_lock = getattr(executor, "_idle_semaphore", None)
    idle = int(getattr(idle_lock, "_value", 0) or 0)
    queue = getattr(executor, "_work_queue", None)
    waiting = int(queue.qsize()) if queue is not None else 0
    return {
        "busy": max(0, threads - idle),
        "max": int(getattr(executor, "_max_workers", 0) or 0),
        "waiting": waiting,
    }


def _beat(loop: asyncio.AbstractEventLoop, name: str, start: Any) -> dict[str, Any]:
    """Start one no-op on pool ``name`` unless one is in flight; its state."""
    beats = _BEATS.setdefault(loop, {})
    state = beats.setdefault(name, {"since": None, "last_wait": 0.0, "task": None})
    if state["since"] is not None:
        return state
    state["since"] = time.monotonic()

    def _done(_future: Any) -> None:
        since = state["since"]
        state["last_wait"] = round(time.monotonic() - since, 3) if since is not None else 0.0
        state["since"] = None
        state["task"] = None

    try:
        future = start()
    except RuntimeError:  # no thread could start: the counters and D447 say so
        state["since"] = None
        return state
    future.add_done_callback(_done)
    state["task"] = future  # a strong reference until it ends
    return state


def health() -> dict[str, Any]:
    """The API pools' numbers; ``ok`` False names the pool that cannot answer."""
    from services.call_lanes import middleware_limiter

    loop = asyncio.get_running_loop()
    bound = probe_seconds()
    middleware = middleware_limiter()
    pools = {
        "threadpool": _limiter_numbers(anyio.to_thread.current_default_thread_limiter()),
        "default_executor": _executor_numbers(loop),
        "middleware": _limiter_numbers(middleware),
    }
    starts = {
        "threadpool": lambda: loop.create_task(anyio.to_thread.run_sync(_noop)),
        "default_executor": lambda: loop.run_in_executor(None, _noop),
        "middleware": lambda: loop.create_task(anyio.to_thread.run_sync(_noop, limiter=middleware)),
    }
    now = time.monotonic()
    reasons: list[str] = []
    for name, numbers in pools.items():
        state = _beat(loop, name, starts[name])
        waited = now - state["since"] if state["since"] is not None else 0.0
        pending = state["since"] is not None
        numbers["probe_wait_seconds"] = round(waited if pending else float(state["last_wait"]), 3)
        full = numbers["max"] > 0 and numbers["busy"] >= numbers["max"] and numbers["waiting"] > 0
        slow = waited > bound
        numbers["saturated"] = bool(full or slow)
        if full:
            reasons.append(
                f"API {name} saturated: {numbers['busy']} of {numbers['max']} threads busy, "
                f"{numbers['waiting']} waiting"
            )
        elif slow:
            reasons.append(f"API {name} gave no thread within {bound:g}s")
    return {
        "ok": not reasons,
        "reason": "; ".join(reasons),
        "probe_bound_seconds": bound,
        "pools": pools,
    }
