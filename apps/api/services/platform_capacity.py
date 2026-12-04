"""Datawrap's own process resources: worker threads, memory, open files (D447).

QA D447: after a day or two of uptime every job, schedule run and SFTP /
MongoDB / Kafka connector test failed with ``RuntimeError: can't start new
thread`` for eight hours. The job said "The database said: can't start new
thread", ``/api/v1/health`` said healthy throughout, and parallel connector
updates were answered "Tenant settings are temporarily unavailable" and
"Authentication required" (D448). Nothing in the user's systems was wrong:
the API process had run out of threads.

This module is the one place that

* recognises a platform resource failure (:func:`resource_failure`) so the
  error taxonomy reports it as Datawrap's, never as the user's database;
* remembers the last time one happened (:func:`note_failure`), so
  ``/api/v1/health`` reports ``degraded`` and names the exhausted resource
  until it recovers (:func:`health`);
* refuses new work with a message that names Datawrap when the live thread
  count reaches the budget (:func:`ensure_thread_capacity`), instead of a
  driver failing half-way through a run;
* bounds helper threads that a caller stops waiting for
  (:func:`run_bounded`): a probe abandoned at its deadline keeps running
  until its own socket gives up, and those used to pile up without limit.

Settings (``DATAWRAP_*`` is read before ``DATAFLOW_*``):

``DATAFLOW_THREAD_BUDGET``          live threads this process may hold (default
                                    0: the cgroup ``pids.max`` when one is set)
``DATAFLOW_THREAD_HEADROOM_PCT``    health is degraded and new work refused at
                                    this share of the budget (default 90)
``DATAFLOW_RESOURCE_FAILURE_WINDOW_SECONDS``
                                    how long a seen failure keeps health
                                    degraded (default 120)
"""

from __future__ import annotations

import errno
import logging
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from services.brand_env import getenv_brand

logger = logging.getLogger(__name__)

THREADS = "worker threads"
MEMORY = "memory"
OPEN_FILES = "open files"

_THREAD_TEXT = ("can't start new thread", "cannot start new thread")
_FD_ERRNOS = {errno.EMFILE, errno.ENFILE}

_LOCK = threading.Lock()
_LAST_FAILURE: dict[str, tuple[float, str]] = {}
_SPAWN_CHECK: dict[str, Any] = {"at": 0.0, "ok": True, "error": ""}
_BOUNDED: dict[str, int] = {}
_BOUNDED_REFUSED: dict[str, int] = {}


class PlatformCapacityExhausted(RuntimeError):
    """Datawrap itself is out of a resource; nothing reached the user's system."""

    error_code = "platform.resource_exhausted"

    def __init__(self, message: str, *, resource: str = THREADS) -> None:
        super().__init__(message)
        self.resource = resource


def _number(name: str, default: float) -> float:
    raw = str(getenv_brand(name, "") or "").strip()
    try:
        value = float(raw) if raw else default
    except ValueError:
        return default
    return value if value >= 0 else default


def _one_resource(exc: Any) -> str:
    if isinstance(exc, PlatformCapacityExhausted):
        return exc.resource
    if isinstance(exc, MemoryError):
        return MEMORY
    if isinstance(exc, OSError) and getattr(exc, "errno", None) in _FD_ERRNOS:
        return OPEN_FILES
    if isinstance(exc, OSError) and getattr(exc, "errno", None) == errno.ENOMEM:
        return MEMORY
    text = str(exc or "").lower()
    if any(t in text for t in _THREAD_TEXT):
        return THREADS
    if isinstance(exc, str) and ("[errno 24] too many open files" in text
                                 or "[errno 23] too many open files" in text):
        return OPEN_FILES
    return ""


def resource_failure(exc: Any) -> str:
    """The exhausted resource behind ``exc`` (or its causes), else ``""``.

    Python's own failures only: ``RuntimeError: can't start new thread``,
    ``MemoryError``, ``OSError`` EMFILE / ENFILE / ENOMEM. A database's own
    "too many connections" or "Out of resources" is the database's and is not
    matched here.
    """
    seen: set[int] = set()
    current = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        found = _one_resource(current)
        if found:
            return found
        if not isinstance(current, BaseException):
            return ""
        current = current.__cause__ or current.__context__
    return ""


def note_failure(resource: str, exc: Any = None) -> None:
    """Record a platform resource failure; health is degraded for the window."""
    if not resource:
        return
    with _LOCK:
        _LAST_FAILURE[resource] = (time.monotonic(), str(exc or "")[:200])
    logger.error("Datawrap platform resource exhausted (%s): %s", resource, exc)


def note_if_resource_failure(exc: Any) -> str:
    """:func:`note_failure` when ``exc`` is a platform resource failure; its resource."""
    resource = resource_failure(exc)
    if resource:
        note_failure(resource, exc)
    return resource


def _cgroup_pids() -> tuple[int, int]:
    """(current, max) task count of this container's cgroup; (0, 0) when unknown."""
    for base in (Path("/sys/fs/cgroup"), Path("/sys/fs/cgroup/pids")):
        try:
            raw_max = (base / "pids.max").read_text().strip()
            current = int((base / "pids.current").read_text().strip())
        except (OSError, ValueError):
            continue
        if raw_max.isdigit():
            return current, int(raw_max)
    return 0, 0


def thread_budget() -> int:
    """Live threads this process may hold (0: no known limit)."""
    configured = int(_number("DATAFLOW_THREAD_BUDGET", 0))
    if configured > 0:
        return configured
    _current, limit = _cgroup_pids()
    return limit


def _headroom_limit(budget: int) -> int:
    pct = _number("DATAFLOW_THREAD_HEADROOM_PCT", 90.0) or 90.0
    return max(1, int(budget * min(pct, 100.0) / 100.0))


def _spawn_check(max_age: float = 5.0) -> tuple[bool, str]:
    """Can this process start a thread right now? (cached for ``max_age`` s)."""
    now = time.monotonic()
    with _LOCK:
        if now - float(_SPAWN_CHECK["at"]) < max_age:
            return bool(_SPAWN_CHECK["ok"]), str(_SPAWN_CHECK["error"])
    ok, error = True, ""
    try:
        probe = threading.Thread(target=lambda: None, name="df-capacity-probe", daemon=True)
        probe.start()
        probe.join(1.0)
    except RuntimeError as exc:
        ok, error = False, str(exc)
        note_failure(THREADS, exc)
    with _LOCK:
        _SPAWN_CHECK.update(at=now, ok=ok, error=error)
    return ok, error


def health(*, spawn_check: bool = True) -> dict[str, Any]:
    """Thread and resource numbers for ``/health``; ``ok`` False names the resource."""
    live = threading.active_count()
    budget = thread_budget()
    pids_current, pids_max = _cgroup_pids()
    window = _number("DATAFLOW_RESOURCE_FAILURE_WINDOW_SECONDS", 120.0)
    now = time.monotonic()
    with _LOCK:
        recent = {
            res: (round(now - at, 1), text)
            for res, (at, text) in _LAST_FAILURE.items()
            if now - at <= window
        }
        bounded = {name: n for name, n in _BOUNDED.items() if n}
        refused = dict(_BOUNDED_REFUSED)
    reasons: list[str] = []
    exhausted: list[str] = []
    if spawn_check:
        can_spawn, spawn_error = _spawn_check()
        if not can_spawn:
            exhausted.append(THREADS)
            reasons.append(f"Datawrap cannot start a new worker thread ({spawn_error})")
    if budget and live >= _headroom_limit(budget) and THREADS not in exhausted:
        exhausted.append(THREADS)
        reasons.append(f"Datawrap worker threads near the limit: {live} live of {budget}")
    if pids_max and pids_current >= _headroom_limit(pids_max) and THREADS not in exhausted:
        exhausted.append(THREADS)
        reasons.append(
            f"Datawrap container tasks near the limit: {pids_current} of {pids_max}"
        )
    for res, (ago, text) in sorted(recent.items()):
        if res not in exhausted:
            exhausted.append(res)
            reasons.append(f"Datawrap ran out of {res} {ago:.0f}s ago ({text})")
    return {
        "ok": not exhausted,
        "exhausted": exhausted,
        "reason": "; ".join(reasons),
        "live_threads": live,
        "thread_budget": budget,
        "cgroup_pids": {"current": pids_current, "max": pids_max} if pids_max else None,
        "bounded_helpers": bounded,
        "bounded_helpers_refused": refused,
    }


def capacity_message(what: str, resource: str = THREADS, detail: str = "") -> str:
    tail = f" ({detail})" if detail else ""
    return (
        f"Datawrap is out of {resource} on this server{tail}, so {what} was not started. "
        "This is a Datawrap platform problem, not a problem with your systems: nothing "
        "reached them. Try again in a few minutes; if it keeps happening, contact support."
    )


def raise_if_resource_failure(exc: BaseException, what: str) -> None:
    """Re-raise a platform resource failure as :class:`PlatformCapacityExhausted`.

    For callers that otherwise swallow errors into an answer ("no session",
    "no tenant settings"): running out of threads is not that answer (D448).
    """
    resource = note_if_resource_failure(exc)
    if resource:
        raise PlatformCapacityExhausted(
            capacity_message(what, resource, str(exc)), resource=resource
        ) from exc


def capacity_response(exc: BaseException, what: str = "this request") -> Any:
    """A 503 naming Datawrap's capacity for ``exc``, or ``None`` when it is not one."""
    resource = note_if_resource_failure(exc)
    if not resource:
        return None
    from starlette.responses import JSONResponse

    return JSONResponse(
        {
            "detail": capacity_message(what, resource),
            "reason": "platform_capacity",
            "retriable": True,
        },
        status_code=503,
        headers={"Retry-After": "30"},
    )


def ensure_thread_capacity(what: str) -> None:
    """Refuse ``what`` up front when this process is at its thread budget."""
    budget = thread_budget()
    if not budget:
        return
    live = threading.active_count()
    if live >= _headroom_limit(budget):
        note_failure(THREADS, f"{live} live threads of {budget}")
        raise PlatformCapacityExhausted(
            capacity_message(what, THREADS, f"{live} live threads of {budget}")
        )


def run_bounded(
    name: str,
    fn: Callable[[], Any],
    *,
    seconds: float,
    limit: int,
) -> tuple[bool, Any]:
    """Run ``fn`` on a helper thread for at most ``seconds``; ``(finished, value)``.

    A helper the caller stopped waiting for keeps running until ``fn`` returns
    (its socket times out); at most ``limit`` helpers of one ``name`` live at
    once. At the limit nothing is started and ``(False, None)`` comes back at
    once: the caller already treats an unfinished helper as "unknown". A thread
    that cannot be started is the same unknown, and is noted for ``/health``.
    """
    with _LOCK:
        if _BOUNDED.get(name, 0) >= max(1, int(limit)):
            _BOUNDED_REFUSED[name] = _BOUNDED_REFUSED.get(name, 0) + 1
            return False, None
        _BOUNDED[name] = _BOUNDED.get(name, 0) + 1
    box: dict[str, Any] = {}

    def _run() -> None:
        try:
            box["value"] = fn()
        finally:
            with _LOCK:
                _BOUNDED[name] = max(0, _BOUNDED.get(name, 1) - 1)

    worker = threading.Thread(target=_run, name=f"df-{name}", daemon=True)
    try:
        worker.start()
    except RuntimeError as exc:
        with _LOCK:
            _BOUNDED[name] = max(0, _BOUNDED.get(name, 1) - 1)
        note_if_resource_failure(exc)
        return False, None
    worker.join(seconds)
    if worker.is_alive():
        return False, None
    return True, box.get("value")


def reset_for_tests() -> None:
    with _LOCK:
        _LAST_FAILURE.clear()
        _BOUNDED.clear()
        _BOUNDED_REFUSED.clear()
        _SPAWN_CHECK.update(at=0.0, ok=True, error="")
