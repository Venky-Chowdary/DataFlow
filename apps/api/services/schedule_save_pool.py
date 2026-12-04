"""Schedule saves run off the event loop, on a small pool of their own (D422).

A save can ask the source server whether it emits a change log (up to the
guard's probe budget), so an ``async`` route that saved on the loop stalled
every other request. ``asyncio.to_thread`` moved it off the loop but onto
the loop's shared default executor, where a burst of slow CDC saves could
take every worker that unrelated ``to_thread`` work (store reads, health)
waits for. These saves queue on their own bounded pool instead; the
caller's context (workspace binding, request identity) goes with them.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextvars
import functools
from typing import Any, Callable, TypeVar

T = TypeVar("T")

#: Saves in flight at once; more wait their turn here, not on the shared pool.
SAVE_WORKERS = 4

_POOL = concurrent.futures.ThreadPoolExecutor(
    max_workers=SAVE_WORKERS, thread_name_prefix="schedule-save"
)


async def run_schedule_save(fn: Callable[..., T], /, *args: Any, **kwargs: Any) -> T:
    """``fn(*args, **kwargs)`` on the schedule-save pool, in the caller's context."""
    ctx = contextvars.copy_context()
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(_POOL, functools.partial(ctx.run, fn, *args, **kwargs))
