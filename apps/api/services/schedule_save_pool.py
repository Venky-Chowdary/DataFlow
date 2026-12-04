"""Schedule saves run off the event loop, on a small pool of their own (D422).

A save can ask the source server whether it emits a change log (up to the
guard's probe budget), so an ``async`` route that saved on the loop stalled
every other request. ``asyncio.to_thread`` moved it off the loop but onto
the loop's shared default executor, where a burst of slow CDC saves could
take every worker that unrelated ``to_thread`` work (store reads, health)
waits for. These saves queue on their own bounded pool instead; the
caller's context (workspace binding, request identity) goes with them.

The wait for a slot is bounded too: a save that finds every slot busy for
``SAVE_QUEUE_SECONDS`` is answered 503 with a retry hint, instead of queuing
behind slow sources for as long as they take (D422 final review).
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextvars
import threading
import time
from typing import Any, Callable, TypeVar

from services.api_errors import ApiError

T = TypeVar("T")

#: Saves in flight at once; more wait their turn here, not on the shared pool.
SAVE_WORKERS = 4

#: How long a save waits for a slot before it is answered 503.
SAVE_QUEUE_SECONDS = 10.0

#: What the 503 tells the caller to wait before trying again.
SAVE_RETRY_AFTER_SECONDS = 5

SAVE_BUSY_CODE = "SCHEDULE_SAVES_BUSY"

_POLL_SECONDS = 0.05

_POOL = concurrent.futures.ThreadPoolExecutor(
    max_workers=SAVE_WORKERS, thread_name_prefix="schedule-save"
)

# A thread-safe slot count: requests may arrive on more than one event loop.
_SLOTS = threading.BoundedSemaphore(SAVE_WORKERS)


class ScheduleSavesBusy(ApiError):
    """Every save slot stayed busy for the whole queue wait: retriable."""

    def __init__(self) -> None:
        super().__init__(
            503,
            SAVE_BUSY_CODE,
            f"This schedule was not saved, because all {SAVE_WORKERS} schedule-save slots "
            f"stayed busy for {SAVE_QUEUE_SECONDS:g} seconds (other saves are waiting on "
            "their source servers to answer). Nothing was changed; try again in a few "
            "seconds.",
            retry_after_sec=SAVE_RETRY_AFTER_SECONDS,
        )


async def _take_slot() -> None:
    deadline = time.monotonic() + SAVE_QUEUE_SECONDS
    while not _SLOTS.acquire(blocking=False):
        if time.monotonic() >= deadline:
            raise ScheduleSavesBusy()
        await asyncio.sleep(_POLL_SECONDS)


async def run_schedule_save(fn: Callable[..., T], /, *args: Any, **kwargs: Any) -> T:
    """``fn(*args, **kwargs)`` on the schedule-save pool, in the caller's context.

    Raises :class:`ScheduleSavesBusy` (503) when no slot frees within
    ``SAVE_QUEUE_SECONDS``; the save has not started then.
    """
    await _take_slot()
    ctx = contextvars.copy_context()
    try:
        job = _POOL.submit(ctx.run, fn, *args, **kwargs)
    except BaseException:
        _SLOTS.release()
        raise
    # The slot follows the pool job, not the request: it is given back when the
    # save ends (or is cancelled before it starts), even if the request awaiting
    # it was cancelled first.
    job.add_done_callback(lambda _job: _SLOTS.release())
    return await asyncio.wrap_future(job)
