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
* remembers the last time a thread could not be started (:func:`note_failure`,
  called only where a thread or pool worker is started, never from a text a
  job or finding carries), so ``/api/v1/health`` reports ``degraded`` and
  names the exhausted resource until it recovers (:func:`health`). The public
  body carries the resource, a fixed sentence and the age; the exception text
  (a tenant's table or host can be in it) goes to the server log under a
  reference id only;
* refuses new work with a message that names Datawrap when the live thread
  count reaches the budget (:func:`ensure_thread_capacity`), instead of a
  driver failing half-way through a run;
* bounds helper threads that a caller stops waiting for
  (:func:`run_bounded`): a probe abandoned at its deadline keeps running
  until its own socket gives up, and those used to pile up without limit.
  Only abandoned helpers count, per workspace and under a global ceiling; a
  caller that finds no slot waits for one until its own deadline.

Settings (``DATAWRAP_*`` is read before ``DATAFLOW_*``):

``DATAFLOW_THREAD_BUDGET``          live threads this process may hold (default
                                    0: the cgroup ``pids.max`` when one is set)
``DATAFLOW_THREAD_HEADROOM_PCT``    health is degraded and new work refused at
                                    this share of the budget (default 90)
``DATAFLOW_RESOURCE_FAILURE_WINDOW_SECONDS``
                                    how long a seen failure keeps health
                                    degraded (default 120)
``DATAFLOW_ABANDONED_HELPER_MAX``   helper threads of every kind and workspace
                                    together beyond each workspace's floor
                                    (default 32); twice this is the hard
                                    ceiling, floors included
"""

from __future__ import annotations

import errno
import logging
import _thread
import threading
import time
import uuid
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

#: Resources whose failure says this *process* cannot take work. One job's
#: ``MemoryError`` (an oversized document) is that job's failure, not the pod's.
_PROCESS_WIDE = (THREADS, OPEN_FILES)

_LOCK = threading.Lock()
_SLOTS = threading.Condition(_LOCK)
_LAST_FAILURE: dict[str, tuple[float, str]] = {}  # resource -> (when, log reference)
_SPAWN_CHECK: dict[str, Any] = {"at": 0.0, "ok": True}
_ABANDONED: dict[tuple[str, str], int] = {}  # (helper, workspace) -> abandoned, still running
#: (helper, workspace) -> helper threads alive: the ones a caller still waits
#: on and the abandoned ones. Slots are counted on these (D447 round 3).
_LIVE: dict[tuple[str, str], int] = {}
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


def note_failure(resource: str, exc: Any = None) -> str:
    """Record a platform resource failure; health is degraded for the window.

    The exception text is logged here with a reference and never published:
    ``/health`` is public and the text can name a tenant's table or host.
    """
    if not resource:
        return ""
    reference = uuid.uuid4().hex[:12]
    with _LOCK:
        _LAST_FAILURE[resource] = (time.monotonic(), reference)
    logger.error(
        "Datawrap platform resource exhausted (%s), reference %s: %s", resource, reference, exc
    )
    return reference


def note_spawn_failure(exc: BaseException) -> str:
    """At a thread start / pool submit only: note a process-wide failure; its resource.

    Never call this for an error a job, finding or message carries: reading
    an old "can't start new thread" is not a failure now, and one job's
    ``MemoryError`` does not make the process unable to take work.
    """
    resource = resource_failure(exc)
    if resource in _PROCESS_WIDE:
        note_failure(resource, exc)
    return resource


def _cgroup_levels(path: str, root: Path) -> list[Path]:
    """``root/path`` and each parent up to ``root`` that exists, innermost first."""
    levels: list[Path] = []
    current = root / path.strip("/") if path.strip("/") else root
    while True:
        if current.is_dir():
            levels.append(current)
        if current == root or root not in current.parents:
            break
        current = current.parent
    return levels or [root]


def _pids_dirs(proc_cgroup: Path, sys_root: Path) -> list[Path]:
    """This process's pids cgroup and its parents (cgroup v2 unified or v1 pids)."""
    try:
        lines = proc_cgroup.read_text().splitlines()
    except OSError:
        lines = []
    dirs: list[Path] = []
    for line in lines:
        parts = line.split(":", 2)
        if len(parts) != 3:
            continue
        hierarchy, controllers, path = parts
        if hierarchy == "0" and controllers == "":
            dirs += _cgroup_levels(path, sys_root)
        elif "pids" in controllers.split(","):
            for mount in (sys_root / controllers, sys_root / "pids"):
                if mount.is_dir():
                    dirs += _cgroup_levels(path, mount)
                    break
    return dirs or [sys_root, sys_root / "pids"]


def _cgroup_pids(
    proc_cgroup: Path = Path("/proc/self/cgroup"), sys_root: Path = Path("/sys/fs/cgroup")
) -> tuple[int, int]:
    """(current, max) tasks of the tightest pids limit over this process's cgroup
    and its parents; (0, 0) when none is set.

    The process's own cgroup comes from ``/proc/self/cgroup`` (v1 ``pids``
    controller path or the v2 unified path); a parent's lower limit binds too.
    """
    best: tuple[int, int] = (0, 0)
    for base in _pids_dirs(proc_cgroup, sys_root):
        try:
            raw_max = (base / "pids.max").read_text().strip()
            current = int((base / "pids.current").read_text().strip())
        except (OSError, ValueError):
            continue
        if not raw_max.isdigit():
            continue
        limit = int(raw_max)
        if not best[1] or limit - current < best[1] - best[0]:
            best = (current, limit)
    return best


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


def _start_probe() -> None:
    """Start a thread that does nothing; raises when none can start."""
    _thread.start_new_thread(lambda: None, ())


def _spawn_check(max_age: float = 5.0) -> bool:
    """Can this process start a thread? (cached for ``max_age`` s).

    Never waits on a thread: the health routes run on the event loop, and
    the answer is whether the start itself succeeded (the probe thread ends
    on its own).
    """
    now = time.monotonic()
    with _LOCK:
        if now - float(_SPAWN_CHECK["at"]) < max_age:
            return bool(_SPAWN_CHECK["ok"])
        _SPAWN_CHECK["at"] = now  # one prober per window
    try:
        _start_probe()
        ok = True
    except RuntimeError as exc:
        ok = False
        note_spawn_failure(exc)
    with _LOCK:
        _SPAWN_CHECK["ok"] = ok
    return ok


def health(*, spawn_check: bool = True) -> dict[str, Any]:
    """Thread and resource numbers for ``/health``; ``ok`` False names the resource."""
    live = threading.active_count()
    budget = thread_budget()
    pids_current, pids_max = _cgroup_pids()
    window = _number("DATAFLOW_RESOURCE_FAILURE_WINDOW_SECONDS", 120.0)
    now = time.monotonic()
    with _LOCK:
        recent = {
            res: now - at for res, (at, _ref) in _LAST_FAILURE.items() if now - at <= window
        }
        bounded: dict[str, int] = {}
        for (name, _scope), n in _ABANDONED.items():
            if n:
                bounded[name] = bounded.get(name, 0) + n
        refused = dict(_BOUNDED_REFUSED)
    reasons: list[str] = []
    exhausted: list[str] = []
    if spawn_check and not _spawn_check():
        exhausted.append(THREADS)
        reasons.append("Datawrap cannot start a new worker thread")
    if budget and live >= _headroom_limit(budget) and THREADS not in exhausted:
        exhausted.append(THREADS)
        reasons.append(f"Datawrap worker threads near the limit: {live} live of {budget}")
    if pids_max and pids_current >= _headroom_limit(pids_max) and THREADS not in exhausted:
        exhausted.append(THREADS)
        reasons.append(
            f"Datawrap container tasks near the limit: {pids_current} of {pids_max}"
        )
    # Resource, a fixed sentence and the age only: this body is public (the
    # text is in the server log under the reference note_failure logged).
    for res, ago in sorted(recent.items()):
        if res not in exhausted:
            exhausted.append(res)
            reasons.append(f"Datawrap ran out of {res} {ago:.0f}s ago")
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
    resource = resource_failure(exc)
    if resource:
        raise PlatformCapacityExhausted(
            capacity_message(what, resource, str(exc)), resource=resource
        ) from exc


def capacity_response(
    exc: BaseException, what: str = "this request", *, reached_route: bool = False
) -> Any:
    """A 503 naming Datawrap's capacity for ``exc``, or ``None`` when it is not one.

    ``reached_route``: the request was routed to its handler, which may have
    done its work before the failure. Then the answer is not "nothing reached
    your systems, try again": the outcome is unknown, it is not retriable as
    is, and the reference ties it to the server log.
    """
    resource = resource_failure(exc)
    if not resource:
        return None
    from starlette.responses import JSONResponse

    # One reference for the body, its envelope and the header: the error
    # reference layer leaves a body whose envelope names one as it is, and
    # used to add a second, generic "platform.internal, try again" envelope
    # under another reference (D447 re-review).
    try:
        from services.tracing import get_correlation_id

        reference = get_correlation_id() or uuid.uuid4().hex[:12]
    except Exception:  # noqa: BLE001 - a fresh reference is as good
        reference = uuid.uuid4().hex[:12]
    if reached_route:
        logger.error(
            "Datawrap ran out of %s while handling a request, reference %s",
            resource, reference, exc_info=exc,
        )
        message = (
            f"Datawrap ran out of {resource} on this server while handling {what}. "
            "This is a Datawrap platform problem. The request may already have taken "
            "effect: check its result before you repeat it. If it keeps happening, "
            f"contact support with the reference {reference}."
        )
        body: dict[str, Any] = {
            "detail": message,
            "reason": "platform_capacity",
            "outcome": "unknown",
            "retriable": False,
            "reference": reference,
        }
        action = {
            "label": "Check whether the request took effect (reload it) before you repeat it. "
                     "If it keeps happening, contact support with the reference.",
            "ui": "reload", "api": "",
        }
        headers: dict[str, str] = {}
    else:
        message = capacity_message(what, resource)
        body = {"detail": message, "reason": "platform_capacity", "retriable": True,
                "reference": reference}
        action = {"label": "Try again in a minute: nothing was started.", "ui": "retry", "api": ""}
        headers = {"Retry-After": "30"}
    body["error"] = {
        "code": "platform.resource_exhausted",
        "title": "Datawrap out of capacity",
        "message": message,
        "action": action,
        "object": {},
        "retriable": body["retriable"],
        "reference": reference,
    }
    headers["X-Correlation-ID"] = reference
    return JSONResponse(body, status_code=503, headers=headers)


def ensure_thread_capacity(what: str) -> None:
    """Refuse ``what`` up front when this process is at its thread budget."""
    budget = thread_budget()
    if not budget:
        return
    live = threading.active_count()
    if live >= _headroom_limit(budget):
        raise PlatformCapacityExhausted(
            capacity_message(what, THREADS, f"{live} live threads of {budget}")
        )


class StartGate:
    """One work item that is either started or refused, never both (D447 re-review).

    ``ThreadPoolExecutor.submit`` queues the work item *before* it tries to
    start a thread, so a ``RuntimeError("can't start new thread")`` does not
    mean the item will not run: a worker that frees up a moment later takes
    it. A caller that hands the work back (requeue, another worker) when
    submit raises must ask :meth:`refuse` first. It returns ``True`` only when
    the item never started, and from then on the item will not start;
    ``False`` means it is running or ran here, and :attr:`mirror` is its
    future.
    """

    def __init__(self) -> None:
        import concurrent.futures

        self._lock = threading.Lock()
        self._state = ""
        self.mirror: Any = concurrent.futures.Future()

    def begin(self) -> bool:
        with self._lock:
            if self._state:
                return False
            self._state = "started"
            # Running before anyone can see it: a cancel of the mirror is a no-op now.
            return self.mirror.set_running_or_notify_cancel()

    def refuse(self) -> bool:
        with self._lock:
            if self._state == "started":
                return False
            self._state = "refused"
        self.mirror.cancel()
        return True

    def wrap(self, fn: Callable[..., Any]) -> Callable[..., Any]:
        """``fn`` for the pool: it runs only if not refused, and reports to :attr:`mirror`."""

        def run(*args: Any, **kwargs: Any) -> Any:
            if not self.begin():
                return None
            try:
                value = fn(*args, **kwargs)
            except BaseException as exc:
                self.mirror.set_exception(exc)
                raise
            self.mirror.set_result(value)
            return value

        return run


class Bounded(tuple):
    """``(finished, value)`` plus why an unfinished helper has no answer.

    ``why`` is ``""`` (finished), ``"timeout"`` (the work did not answer in
    time), ``"busy"`` (this workspace's earlier abandoned helpers hold its
    slots), ``"server_busy"`` (abandoned helpers of every workspace fill the
    server's ceiling) or ``"no_thread"`` (no thread could start).
    """

    def __new__(cls, finished: bool, value: Any = None, why: str = "") -> Bounded:
        made = super().__new__(cls, (finished, value))
        made.why = why
        return made

    why: str


def abandoned_helper_max() -> int:
    return max(1, int(_number("DATAFLOW_ABANDONED_HELPER_MAX", 32.0) or 32))


def _total_abandoned() -> int:
    return sum(_ABANDONED.values())


def helper_hard_max() -> int:
    """Helper threads of every kind and workspace together, never exceeded."""
    return 2 * abandoned_helper_max()


#: Helpers a workspace may hold before the shared ceiling applies to it: a
#: quiet workspace gets its check however many other tenants' checks hang
#: (D447 re-review), within the hard ceiling (D447 round 3: the floors alone
#: used to be unbounded, 100 workspaces x 2 = 200 hung threads).
WORKSPACE_FLOOR = 2


def _no_slot_locked(key: tuple[str, str], cap: int) -> str:
    """``""`` when ``key`` may start a helper; else ``busy`` or ``server_busy``.

    Counted on live helpers (waited on or abandoned), so a burst of
    concurrent callers cannot start more than ``cap`` of one kind per
    workspace either. Beyond its first ``WORKSPACE_FLOOR`` helpers a
    workspace shares :func:`abandoned_helper_max` with every other; the
    floors are reserved on top of that, up to :func:`helper_hard_max`.

    What remains: a quiet workspace is refused (``server_busy``) only once
    the hard ceiling is reached, i.e. when more than
    ``abandoned_helper_max() / WORKSPACE_FLOOR`` other workspaces each hold
    their floor of hanging checks on top of a full shared share.
    """
    if _LIVE.get(key, 0) >= cap:
        return "busy"
    total = sum(_LIVE.values())
    if total >= helper_hard_max():
        return "server_busy"
    own = sum(n for (_name, scope), n in _LIVE.items() if scope == key[1])
    if own >= WORKSPACE_FLOOR and total >= abandoned_helper_max():
        return "server_busy"
    return ""


def run_bounded(
    name: str,
    fn: Callable[[], Any],
    *,
    seconds: float,
    limit: int,
    scope: str = "",
) -> Bounded:
    """Run ``fn`` on a helper thread for at most ``seconds``; ``(finished, value)``.

    A helper the caller stopped waiting for keeps running until ``fn`` returns
    (its socket times out). Every live helper counts, waited on or
    abandoned: at most ``limit`` of one ``name`` per workspace ``scope``, and
    the shared and hard ceilings of every kind together (see
    :func:`_no_slot_locked`). When they hold every slot the caller waits for
    one until its own deadline, then gets ``Bounded(False, None, "busy")`` (or
    ``"server_busy"``).
    An exception ``fn`` raises in time is raised to the caller.
    """
    deadline = time.monotonic() + max(0.0, float(seconds))
    key = (name, scope or "")
    cap = max(1, int(limit))
    with _SLOTS:
        while True:
            why = _no_slot_locked(key, cap)
            if not why:
                break
            left = deadline - time.monotonic()
            if left <= 0:
                _BOUNDED_REFUSED[name] = _BOUNDED_REFUSED.get(name, 0) + 1
                logger.warning(
                    "%s not run (%s): %d %s check(s) of this workspace and %d of all "
                    "workspaces are still running (limits %d, %d shared, %d hard)",
                    name, why, _LIVE.get(key, 0), name, sum(_LIVE.values()), cap,
                    abandoned_helper_max(), helper_hard_max(),
                )
                return Bounded(False, None, why)
            _SLOTS.wait(left)
        _LIVE[key] = _LIVE.get(key, 0) + 1  # taken before the lock is let go
    box: dict[str, Any] = {}
    state = {"done": False, "abandoned": False}

    def _run() -> None:
        try:
            box["value"] = fn()
        except BaseException as exc:  # noqa: BLE001 - re-raised on the waiting caller
            box["error"] = exc
        finally:
            with _SLOTS:
                state["done"] = True
                _free_slot_locked(key, abandoned=state["abandoned"])

    worker = threading.Thread(target=_run, name=f"df-{name}", daemon=True)
    try:
        worker.start()
    except RuntimeError as exc:
        note_spawn_failure(exc)
        with _SLOTS:
            _free_slot_locked(key, abandoned=False)
        return Bounded(False, None, "no_thread")
    worker.join(max(0.0, deadline - time.monotonic()))
    with _SLOTS:
        if state["done"]:
            if "error" in box:
                raise box["error"]
            return Bounded(True, box.get("value"))
        state["abandoned"] = True
        _ABANDONED[key] = _ABANDONED.get(key, 0) + 1
    return Bounded(False, None, "timeout")


def _free_slot_locked(key: tuple[str, str], *, abandoned: bool) -> None:
    _LIVE[key] = max(0, _LIVE.get(key, 1) - 1)
    if not _LIVE[key]:
        _LIVE.pop(key, None)
    if abandoned:
        _ABANDONED[key] = max(0, _ABANDONED.get(key, 1) - 1)
    _SLOTS.notify_all()


def raise_unless_finished(result: Bounded, *, what: str, slow: str) -> Any:
    """``result``'s value, or the true reason it has none as an exception.

    ``slow`` is the caller's own words for a helper that did not answer in
    time (``TimeoutError``); ``busy`` and ``no_thread`` say what happened.
    """
    if result[0]:
        return result[1]
    if result.why == "no_thread":
        raise PlatformCapacityExhausted(capacity_message(what))
    if result.why in BUSY:
        raise TimeoutError(busy_reason(result.why, what))
    raise TimeoutError(slow)


#: ``Bounded.why`` values meaning "no slot", as opposed to slow or no thread.
BUSY = ("busy", "server_busy")


def busy_reason(why: str, what: str) -> str:
    """The true sentence for a helper that got no slot."""
    where = "on this server" if why == "server_busy" else "in this workspace"
    return (
        f"Datawrap is still waiting on earlier checks of slow systems {where}, "
        f"so {what} was not started. Try again in a minute."
    )


def bounded_scope() -> str:
    """The workspace a bounded helper is counted against (``""`` outside one)."""
    try:
        from services.egress_guard import current_egress_workspace
        from services.workspace_filter import current_workspace_stamp

        return str(current_workspace_stamp(for_write=False) or current_egress_workspace() or "")
    except Exception:  # noqa: BLE001 - no binding is the shared scope
        return ""


def reset_for_tests() -> None:
    with _LOCK:
        _LAST_FAILURE.clear()
        _ABANDONED.clear()
        _LIVE.clear()
        _BOUNDED_REFUSED.clear()
        _SPAWN_CHECK.update(at=0.0, ok=True)
