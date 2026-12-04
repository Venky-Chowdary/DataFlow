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

A heartbeat that could not start, or ended in an error, is slow too: a
missing heartbeat is never read as a fast one (D321 round 3).

Two verdicts, with hysteresis (D321 rounds 2 and 3):

* ``saturated`` (the pool is slow now): ``/health`` says "degraded". A burst
  of short calls that fills the pool for a moment is not slow: the counters
  alone never decide it, only how long a heartbeat really waited;
* ``starved`` (``/api/v1`` cannot answer): a starvation episode has lasted
  ``DATAFLOW_API_POOL_NOT_READY_SECONDS`` (default 15, at least 3 samples)
  and at least 80% of the samples in that window were slow. An episode
  starts at a slow sample and ends only when the slow share of the window
  drops below half, so a pool starved 14 s out of every 15 cannot slip
  through on one fast sample. Only this takes the pod out of rotation
  (``ready`` false, ``/health/ready`` 503). It clears the same way: a
  recovery episode of ``DATAFLOW_API_POOL_RECOVER_SECONDS`` (default 10)
  with at least 80% fast samples.

The verdicts live in a module-level watcher per event loop, not in the
sampler task: a sampler that dies is restarted by the next ``/health`` with
its window and verdicts intact, and a sample that raises is logged and
counted slow instead of ending the sampler.

A tenant cannot cause either: connector calls run on the connector lane, never
on these pools (that lane's own state is informational). The public body
carries counts, booleans and fixed sentences only.
"""

from __future__ import annotations

import asyncio
import collections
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
#: Never "starved" on fewer slow samples in the window than this.
MIN_SLOW_SAMPLES = 3
#: Share of slow (or fast, to recover) samples a window needs.
WINDOW_SHARE = 0.8
#: An episode ends when its share in the window drops below this.
EPISODE_END_SHARE = 0.5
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
    """One pool's heartbeat and its sample window."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.since: float | None = None  # a heartbeat waits for a thread since
        self.running = False  # ... and has got one
        self.failed = False  # the last heartbeat could not start or raised
        self.last_wait = 0.0
        #: The heartbeat in flight, weakly: its limiter or executor holds it
        #: while it waits, and a strong reference here kept a closed event
        #: loop (and its watcher) alive for good (D321 r4).
        self.future: weakref.ref[Any] | None = None
        #: (time, slow) per sample, oldest first, pruned to the longer window.
        self.samples: collections.deque[tuple[float, bool]] = collections.deque()
        self.slow_since: float | None = None  # starvation episode start
        self.fast_since: float | None = None  # recovery episode start
        self.saturated = False
        self.starved = False

    def wait(self, now: float) -> float:
        """How long the waiting heartbeat has waited (the last one's wait if none waits)."""
        if self.since is not None and not self.running:
            return max(0.0, now - self.since)
        return self.last_wait

    def is_slow(self, now: float, bound: float) -> bool:
        return self.failed or self.wait(now) > bound

    def share(self, now: float, window: float, slow: bool, since: float | None) -> tuple[float, int]:
        """Share of slow (or fast) samples in the last ``window`` seconds of an episode.

        Only samples since the episode began (``since``) count: the fast
        samples before a starvation began say nothing about it.
        """
        start = now - window if since is None else max(now - window, since)
        recent = [s for t, s in self.samples if t >= start]
        if not recent:
            return 0.0, 0
        hits = sum(1 for s in recent if s == slow)
        return hits / len(recent), hits

    def beat(self, start: Any) -> None:
        if self.since is not None:
            return
        since = self.since = time.monotonic()
        self.running = False

        def _noop() -> None:
            self.running = True
            self.last_wait = max(0.0, time.monotonic() - since)

        def _done(future: Any) -> None:
            self.since = None
            self.running = False
            self.future = None
            try:
                self.failed = future.cancelled() or future.exception() is not None
            except Exception:  # noqa: BLE001 - a heartbeat that cannot report is slow
                self.failed = True

        try:
            future = start(_noop)
        except Exception as exc:  # noqa: BLE001 - no thread could start: slow (D447 says why)
            self.since = None
            self.failed = True
            logger.debug("API %s heartbeat did not start: %s", self.name, exc)
            return
        future.add_done_callback(_done)
        self.future = weakref.ref(future)


class _Watcher:
    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        from services.call_lanes import middleware_limiter

        # Weak, like the task below: ``_WATCHERS`` is keyed weakly by the
        # loop, and a value that holds its key never lets the entry go; every
        # asyncio.run in a worker thread used to leave its loop behind (r4).
        self._loop = weakref.ref(loop)
        self.middleware = middleware_limiter()
        self.pools = {name: _Pool(name) for name in POOLS}
        self._task: weakref.ref[asyncio.Task] | None = None

    @property
    def loop(self) -> asyncio.AbstractEventLoop:
        loop = self._loop()
        if loop is None:  # pragma: no cover - only reachable from a dead loop's code
            raise RuntimeError("the event loop of this API pool watcher is gone")
        return loop

    @property
    def task(self) -> asyncio.Task | None:
        """The sampler; the loop holds it while it runs (its sleep is scheduled)."""
        return self._task() if self._task is not None else None

    @task.setter
    def task(self, task: asyncio.Task) -> None:
        self._task = weakref.ref(task)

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
        keep = max(not_ready_after, recover_after) + 1.0
        now = time.monotonic()
        for name, pool in self.pools.items():
            slow = pool.is_slow(now, bound)
            pool.samples.append((now, slow))
            while pool.samples and now - pool.samples[0][0] > keep:
                pool.samples.popleft()
            self._judge(pool, now, slow, not_ready_after, recover_after)
            pool.saturated = slow or pool.starved
            pool.beat(self._start(name))

    @staticmethod
    def _judge(pool: _Pool, now: float, slow: bool, not_ready_after: float, recover_after: float) -> None:
        """Move the starvation and recovery episodes on by one sample."""
        if slow and pool.slow_since is None:
            pool.slow_since = now
        elif pool.slow_since is not None and (
            pool.share(now, not_ready_after, True, pool.slow_since)[0] < EPISODE_END_SHARE
        ):
            pool.slow_since = None
        if not slow and pool.fast_since is None:
            pool.fast_since = now
        elif pool.fast_since is not None and (
            pool.share(now, recover_after, False, pool.fast_since)[0] < EPISODE_END_SHARE
        ):
            pool.fast_since = None
        slow_share, slow_count = pool.share(now, not_ready_after, True, pool.slow_since)
        fast_share, _ = pool.share(now, recover_after, False, pool.fast_since)
        if (
            not pool.starved
            and pool.slow_since is not None
            and now - pool.slow_since >= not_ready_after
            and slow_share >= WINDOW_SHARE
            and slow_count >= MIN_SLOW_SAMPLES
        ):
            pool.starved = True
            pool.fast_since = None if slow else now
            logger.error(
                "API %s starved: %.0f%% of samples over %.0fs found no thread within the bound; "
                "/health/ready answers 503 until it recovers",
                pool.name, slow_share * 100, now - pool.slow_since,
            )
        elif (
            pool.starved
            and pool.fast_since is not None
            and now - pool.fast_since >= recover_after
            and fast_share >= WINDOW_SHARE
        ):
            pool.starved = False
            pool.slow_since = None if not slow else now
            logger.warning("API %s answers again; this pod is ready", pool.name)

    async def run(self) -> None:
        while True:
            await asyncio.sleep(_seconds("DATAFLOW_API_POOL_SAMPLE_SECONDS", DEFAULT_SAMPLE_SECONDS))
            self.tick()

    def tick(self) -> None:
        """One sample and publish; a sample that raises counts slow, the sampler goes on."""
        try:
            self.sample()
        except Exception:  # noqa: BLE001 - the sampler must outlive a bad sample
            logger.exception("API pool sample failed; counted as slow")
            for pool in self.pools.values():
                pool.failed = True
        try:
            self._publish()
        except Exception as exc:  # noqa: BLE001
            logger.debug("API pool verdicts not published: %s", exc)

    def report(self) -> dict[str, Any]:
        bound = probe_seconds()
        now = time.monotonic()
        pools: dict[str, dict[str, Any]] = {}
        reasons: list[str] = []
        for name, numbers in self.counters().items():
            pool = self.pools[name]
            wait = pool.wait(now)
            # A wait that grew past the bound since the last sample counts now.
            saturated = pool.saturated or pool.is_slow(now, bound)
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
    if watcher is None:
        watcher = _Watcher(loop)
        _WATCHERS[loop] = watcher
        watcher.tick()  # the first heartbeats start now
    task = watcher.task
    if task is None or task.done():
        if task is not None:
            # The sampler died (cancelled or crashed): restart it on the same
            # watcher, so its window and a starved verdict survive (D321 r3).
            logger.warning("API pool sampler stopped; restarting it")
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
