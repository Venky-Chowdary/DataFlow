"""Can ``/api/v1`` get a thread right now, and has it been unable to for a while? (D321)

``/health`` answers on the event loop and never needs a thread, so it kept
saying "healthy" while every ``/api/v1`` route waited 17 s for one (verify
sweep: 45 Validates against a silent host held all 40 anyio tokens). This
module watches, without taking a thread, the pools ``/api/v1`` requests wait on:

* ``threadpool``: anyio's default limiter (every plain ``def`` route and every
  ``run_in_threadpool`` call);
* ``default_executor``: the event loop's default executor (``asyncio.to_thread``:
  ``GET /jobs`` and most metadata routes);
* ``middleware``: the middlewares' own lane (``services.call_lanes``).

A sampler on the event loop starts one no-op heartbeat per pool every
``DATAFLOW_API_POOL_SAMPLE_SECONDS`` (default 1; never more than one in
flight per pool) and records how long the heartbeat waited for a thread.
A sample above ``DATAFLOW_API_POOL_PROBE_SECONDS`` (default 0.5) is *slow*.

Two verdicts, with hysteresis (D321 round 2):

* ``saturated`` (the pool is slow now): ``/health`` says "degraded". A burst
  of short calls that fills the pool for a moment is not slow: the counters
  alone never decide it, only how long a heartbeat really waited;
* ``starved`` (``/api/v1`` cannot answer): every sample for
  ``DATAFLOW_API_POOL_NOT_READY_SECONDS`` (default 15, at least 3 samples) was
  slow. Only this takes the pod out of rotation (``ready`` false,
  ``/health/ready`` 503). It clears once every sample for
  ``DATAFLOW_API_POOL_RECOVER_SECONDS`` (default 10) was fast again.

A tenant cannot cause either: connector calls run on the connector lane, never
on these pools (that lane's own state is informational). The public body
carries counts, booleans and fixed sentences only.
"""

from __future__ import annotations

import asyncio
import logging
import threading
import time
import weakref
from typing import Any

import anyio.to_thread

from services.brand_env import getenv_brand

logger = logging.getLogger(__name__)

DEFAULT_PROBE_SECONDS = 0.5
DEFAULT_SAMPLE_SECONDS = 1.0
DEFAULT_NOT_READY_SECONDS = 15.0
DEFAULT_RECOVER_SECONDS = 10.0
#: Never "starved" on fewer consecutive slow samples than this.
MIN_SLOW_SAMPLES = 3
POOLS = ("threadpool", "default_executor", "middleware")

#: loop -> its watcher (sampler task and per-pool state).
_WATCHERS: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, _Watcher] = (
    weakref.WeakKeyDictionary()
)
#: The last verdicts any loop computed, for ``/metrics`` (read off the loop).
_LAST: dict[str, dict[str, Any]] = {}
_LAST_LOCK = threading.Lock()


def _seconds(name: str, default: float) -> float:
    raw = str(getenv_brand(name, "") or "").strip()
    try:
        value = float(raw) if raw else default
    except ValueError:
        return default
    return value if value > 0 else default


def probe_seconds() -> float:
    return _seconds("DATAFLOW_API_POOL_PROBE_SECONDS", DEFAULT_PROBE_SECONDS)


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


class _Pool:
    """One pool's heartbeat and its slow/starved run lengths."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.since: float | None = None  # a heartbeat waits for a thread since
        self.running = False  # ... and has got one
        self.last_wait = 0.0
        self.future: Any = None  # strong reference until it ends
        self.slow_since: float | None = None
        self.slow_samples = 0
        self.fast_since: float | None = None
        self.saturated = False
        self.starved = False

    def wait(self, now: float) -> float:
        """How long the waiting heartbeat has waited (the last one's wait if none waits)."""
        if self.since is not None and not self.running:
            return max(0.0, now - self.since)
        return self.last_wait

    def beat(self, start: Any) -> None:
        if self.since is not None:
            return
        since = self.since = time.monotonic()
        self.running = False

        def _noop() -> None:
            self.running = True
            self.last_wait = max(0.0, time.monotonic() - since)

        def _done(_future: Any) -> None:
            self.since = None
            self.running = False
            self.future = None

        try:
            future = start(_noop)
        except RuntimeError:  # no thread could start: D447's capacity check says so
            self.since = None
            return
        future.add_done_callback(_done)
        self.future = future


class _Watcher:
    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        from services.call_lanes import middleware_limiter

        self.loop = loop
        self.middleware = middleware_limiter()
        self.pools = {name: _Pool(name) for name in POOLS}
        self.task: asyncio.Task | None = None

    def counters(self) -> dict[str, dict[str, int]]:
        numbers = {
            "threadpool": _limiter_numbers(anyio.to_thread.current_default_thread_limiter()),
            "default_executor": _executor_numbers(self.loop),
            "middleware": _limiter_numbers(self.middleware),
        }
        for name, pool in self.pools.items():
            # The heartbeat waiting for a thread is ours, not a request's.
            if pool.since is not None and not pool.running and numbers[name]["waiting"] > 0:
                numbers[name]["waiting"] -= 1
        return numbers

    def _start(self, name: str) -> Any:
        loop = self.loop
        if name == "threadpool":
            return lambda fn: loop.create_task(anyio.to_thread.run_sync(fn))
        if name == "default_executor":
            return lambda fn: loop.run_in_executor(None, fn)
        middleware = self.middleware
        return lambda fn: loop.create_task(anyio.to_thread.run_sync(fn, limiter=middleware))

    def sample(self) -> None:
        """Record one sample per pool and start the next heartbeats."""
        bound = probe_seconds()
        not_ready_after = _seconds("DATAFLOW_API_POOL_NOT_READY_SECONDS", DEFAULT_NOT_READY_SECONDS)
        recover_after = _seconds("DATAFLOW_API_POOL_RECOVER_SECONDS", DEFAULT_RECOVER_SECONDS)
        now = time.monotonic()
        for name, pool in self.pools.items():
            slow = pool.wait(now) > bound
            if slow:
                pool.fast_since = None
                pool.slow_since = pool.slow_since if pool.slow_since is not None else now
                pool.slow_samples += 1
            else:
                pool.slow_since, pool.slow_samples = None, 0
                pool.fast_since = pool.fast_since if pool.fast_since is not None else now
            if (
                not pool.starved
                and slow
                and pool.slow_samples >= MIN_SLOW_SAMPLES
                and now - (pool.slow_since or now) >= not_ready_after
            ):
                pool.starved = True
                logger.error(
                    "API %s starved: a request waited %.1fs for a thread over %d samples; "
                    "/health/ready answers 503 until it recovers",
                    name,
                    pool.wait(now),
                    pool.slow_samples,
                )
            elif pool.starved and not slow and now - (pool.fast_since or now) >= recover_after:
                pool.starved = False
                logger.warning("API %s answers again; this pod is ready", name)
            pool.saturated = slow or pool.starved
            pool.beat(self._start(name))

    async def run(self) -> None:
        try:
            while True:
                await asyncio.sleep(_seconds("DATAFLOW_API_POOL_SAMPLE_SECONDS", DEFAULT_SAMPLE_SECONDS))
                self.sample()
                self._publish()
        finally:
            if _WATCHERS.get(self.loop) is self:
                _WATCHERS.pop(self.loop, None)

    def report(self) -> dict[str, Any]:
        bound = probe_seconds()
        now = time.monotonic()
        pools: dict[str, dict[str, Any]] = {}
        reasons: list[str] = []
        for name, numbers in self.counters().items():
            pool = self.pools[name]
            wait = pool.wait(now)
            # A wait that grew past the bound since the last sample counts now.
            saturated = pool.saturated or wait > bound
            pools[name] = {
                **numbers,
                "probe_wait_seconds": round(wait, 3) + 0.0,  # never -0.0
                "saturated": bool(saturated),
                "starved": pool.starved,
            }
            if pool.starved:
                reasons.append(f"API {name} starved: /api/v1 requests cannot get a thread")
            elif saturated:
                reasons.append(f"API {name} slow: no thread within {bound:g}s")
        return {
            "ok": not reasons,
            "ready": not any(p.starved for p in self.pools.values()),
            "reason": "; ".join(reasons),
            "probe_bound_seconds": bound,
            "pools": pools,
        }

    def _publish(self) -> None:
        pools = self.report()["pools"]
        with _LAST_LOCK:
            _LAST.clear()
            _LAST.update(pools)


def _watcher() -> _Watcher:
    loop = asyncio.get_running_loop()
    watcher = _WATCHERS.get(loop)
    if watcher is None or watcher.task is None or watcher.task.done():
        watcher = _Watcher(loop)
        _WATCHERS[loop] = watcher
        watcher.sample()  # the first heartbeats start now
        watcher.task = loop.create_task(watcher.run(), name="df-api-pool-watch")
    return watcher


def health() -> dict[str, Any]:
    """The API pools' numbers and verdicts; read on the loop, never waits.

    ``ok`` False: a pool is slow now ("degraded"). ``ready`` False: a pool has
    been starved for ``DATAFLOW_API_POOL_NOT_READY_SECONDS`` (not ready).
    """
    return _watcher().report()


def prometheus_lines() -> list[str]:
    """The last verdicts, for ``/metrics`` (platform administrators)."""
    with _LAST_LOCK:
        pools = {name: dict(state) for name, state in _LAST.items()}
    lines = [
        "# HELP dataflow_api_pool_probe_wait_seconds How long the last heartbeat waited for a thread",
        "# TYPE dataflow_api_pool_probe_wait_seconds gauge",
        "# HELP dataflow_api_pool_starved 1 while the pool has given no thread for the not-ready window",
        "# TYPE dataflow_api_pool_starved gauge",
    ]
    for name, state in sorted(pools.items()):
        lines.append(f'dataflow_api_pool_probe_wait_seconds{{pool="{name}"}} {state["probe_wait_seconds"]}')
        lines.append(f'dataflow_api_pool_starved{{pool="{name}"}} {int(state["starved"])}')
    return lines
