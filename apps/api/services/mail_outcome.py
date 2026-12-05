"""In-process outcome signal for mail outbox rows (D103 review).

The Contact Sales route waits a short bound for its outbox row's first
outcome. It used to poll :func:`services.mail_outbox.status_of` every 50 ms on
the shared default executor (on the file store each poll parses
``mail_outbox.json``), and under a burst of posts with a hung transport that
slowed every other endpoint. Now the outbox resolves a per-row future when it
records an outcome in this process (:func:`publish`, called by
``mail_outbox.mark`` / ``mail_outbox.reschedule``), and the route awaits it.
Polling remains only as a slow fallback for an outcome recorded by another
process (a second replica's drain on the shared Mongo outbox).

A row nobody waits on costs one dict lookup under a lock per outcome.
"""

from __future__ import annotations

import asyncio
import threading
from typing import Any

_LOCK = threading.Lock()
_WAITERS: dict[str, set[asyncio.Future]] = {}


def wait_handle(row_id: str) -> asyncio.Future:
    """A future on the running loop, resolved with the row's next outcome.

    Call :func:`release` when done waiting (resolved or not)."""
    fut = asyncio.get_running_loop().create_future()
    with _LOCK:
        _WAITERS.setdefault(row_id, set()).add(fut)
    return fut


def release(row_id: str, fut: asyncio.Future) -> None:
    with _LOCK:
        waiting = _WAITERS.get(row_id)
        if waiting is not None:
            waiting.discard(fut)
            if not waiting:
                _WAITERS.pop(row_id, None)


def publish(row_id: str, state: dict[str, Any]) -> None:
    """Resolve every waiter on ``row_id`` with ``state``; safe from any thread."""
    with _LOCK:
        futures = list(_WAITERS.get(row_id) or ())
    for fut in futures:
        try:
            fut.get_loop().call_soon_threadsafe(_resolve, fut, dict(state))
        except RuntimeError:  # that loop is closed: nobody is waiting any more
            continue


def _resolve(fut: asyncio.Future, state: dict[str, Any]) -> None:
    if not fut.done():
        fut.set_result(state)


def waiting_rows() -> int:
    """Rows with at least one waiter (for tests and diagnostics)."""
    with _LOCK:
        return len(_WAITERS)
