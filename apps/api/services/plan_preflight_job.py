"""Plan-scoped Validate as a pollable run, not a blocking HTTP request.

``run_plan_preflight`` is the SSOT. Walking a stored 1M-row upload (or probing
Snowflake) on the FastAPI event loop freezes ``/health``: nginx 504s, Studio
shows "Plan preflight failed" / Validate Not run, and Execute stays locked with
no verdict. The HTTP handler starts this job on a worker thread and returns
202; Studio polls GET until the same SSOT finishes.

CDC default remains at-least-once upsert. A running job is not Approve.
"""

from __future__ import annotations

import contextvars
import threading
import time
import uuid
from typing import Any

from services.workspace_filter import bound_allows, current_workspace_stamp

_LOCK = threading.Lock()
# Latest run per (owning workspace, plan id). The workspace is part of the key
# so a caller who names another workspace's plan id starts (and polls) a run of
# their own that fails "not found", and can neither read nor displace the
# owner's run (audit H-1).
_LATEST: dict[tuple[str, str], dict[str, Any]] = {}
_BY_RUN: dict[str, dict[str, Any]] = {}
#: Validate runs work on a small shared pool: a thread per POST grew without
#: bound when Studio re-posted while a slow source was being walked (D447
#: review). The dispatcher below starts a run only when
#:
#: * no other run of the same plan is running: a re-post while the source
#:   hangs waits behind it instead of taking a second worker (and the hung
#:   one is asked to stop, see :class:`ValidateSuperseded`);
#: * its workspace runs fewer than ``WORKSPACE_MAX``: one tenant's hung plans
#:   never hold every worker, so other tenants' Validate still answers
#:   (D447 re-review);
#: * fewer than ``WORKERS`` run in all; or its workspace runs none and fewer
#:   than ``WORKERS + RESERVE`` run in all. The reserve is only for a
#:   workspace with nothing running, so tenants whose sources hang cannot
#:   hold every worker between them (D447 round 3: two tenants with two hung
#:   plans each froze Validate for everyone).
#:
#: A waiting run replaced by a newer one of its plan never starts; past
#: ``QUEUE_MAX`` waiting runs a new one is refused with the reason; a run that
#: waited ``queue_wait_seconds()`` without a worker ends ``failed`` with
#: ``reason: "queued_timeout"`` instead of reading "queued" for ever.
#:
#: What remains: Validate waits for everyone only while ``WORKERS`` runs (two
#: or more workspaces at their ``WORKSPACE_MAX``) *and* ``RESERVE`` further
#: workspaces each hang at once, i.e. six tenants' sources hanging together;
#: then waiting runs end at the queue deadline with that reason.
WORKERS = 4
RESERVE = 4
WORKSPACE_MAX = 2
QUEUE_MAX = 64
QUEUE_WAIT_DEFAULT = 300.0
_POOL: Any = None
_PENDING: list[tuple[dict[str, Any], contextvars.Context, Any]] = []
_RUNNING: dict[tuple[str, str], dict[str, Any]] = {}
SUPERSEDED = "Replaced by a newer Validate run of this plan."
#: The run this worker thread is validating (progress lands on it, and it is
#: the one told to stop when a newer run replaces it).
_CURRENT: contextvars.ContextVar[dict[str, Any] | None] = contextvars.ContextVar(
    "plan_preflight_current", default=None
)


class ValidateSuperseded(BaseException):
    """Raised at a progress heartbeat of a run that a newer one replaced.

    A ``BaseException`` (like a cancellation) so the walk's own
    ``except Exception`` handlers do not swallow it: the replaced run stops at
    its next heartbeat and frees its worker for the newer run.
    """


def _pool() -> Any:
    global _POOL
    if _POOL is None:
        from concurrent.futures import ThreadPoolExecutor

        _POOL = ThreadPoolExecutor(max_workers=WORKERS + RESERVE, thread_name_prefix="plan-preflight")
    return _POOL


def queue_wait_seconds() -> float:
    """How long a Validate run may wait for a worker before it ends, unstarted."""
    from services.brand_env import getenv_brand

    try:
        value = float(getenv_brand("VALIDATE_QUEUE_WAIT_SECONDS", "") or QUEUE_WAIT_DEFAULT)
    except ValueError:
        return QUEUE_WAIT_DEFAULT
    return value if value > 0 else QUEUE_WAIT_DEFAULT


def _expire_waiting_locked() -> None:
    """End every run that waited past its deadline, with the reason (never "queued" for ever)."""
    limit = queue_wait_seconds()
    now = time.monotonic()
    for entry in list(_PENDING):
        job = entry[0]
        waited = now - float(job.get("queued_at") or now)
        if waited < limit:
            continue
        _PENDING.remove(entry)
        _end_locked(job, "failed", error=(
            f"Datawrap could not start this Validate run within {limit:.0f}s: earlier Validate "
            "runs on this server are still waiting on slow sources. Try again in a few minutes."
        ))
        job["reason"] = "queued_timeout"


def _owning_workspace(plan: Any) -> str:
    """The plan's workspace when the caller can see it, else the caller's own."""
    if plan is not None:
        return str(plan.workspace_id or "")
    return current_workspace_stamp(for_write=False)


def start_plan_preflight_job(
    plan_id: str,
    *,
    acknowledgments: Any = None,
    shape_recipe: dict[str, Any] | None = None,
) -> dict[str, Any]:
    from services.transfer_plan_service import run_plan_preflight
    from services.transfer_plan_store import get_plan

    plan = get_plan(plan_id)
    rows = 0
    if plan is not None:
        try:
            rows = int(plan.row_count_estimate or 0)
        except (TypeError, ValueError):
            rows = 0
    run_id = f"pf_{uuid.uuid4().hex[:12]}"
    key = (_owning_workspace(plan), plan_id)
    job: dict[str, Any] = {
        "plan_id": plan_id,
        "workspace_id": key[0],
        "run_id": run_id,
        "status": "running",
        "started_at": time.time(),
        "rows_estimate": rows,
        "rows_scanned": 0,
        "phase": "queued",
        "error": "",
        "result": None,
        "queued_at": time.monotonic(),
    }
    with _LOCK:
        _expire_waiting_locked()
        previous = _LATEST.get(key)
        _LATEST[key] = job
        _BY_RUN[run_id] = job
        if previous is not None and previous.get("status") == "running":
            _supersede_locked(previous, job)
        refused = len(_PENDING) >= QUEUE_MAX
        if refused:
            _end_locked(job, "failed", error=(
                f"Datawrap is already waiting to validate {QUEUE_MAX} plans on this server, "
                "so this Validate run was not started. Try again in a minute."
            ))
        else:
            _PENDING.append((job, contextvars.copy_context(), lambda: run_plan_preflight(
                plan_id, acknowledgments=acknowledgments, shape_recipe=shape_recipe,
            )))
        # 202 is the accept snapshot. The worker may finish before the handler
        # returns — GET /preflight is the live view; do not race status here.
        accepted = job_public_view(job)
    _dispatch()
    return accepted


def _end_locked(job: dict[str, Any], status: str, *, error: str = "", result: Any = None) -> None:
    job["status"] = status
    job["error"] = error
    job["result"] = result
    job["finished_at"] = time.time()


def _supersede_locked(old: dict[str, Any], new: dict[str, Any]) -> None:
    """``old`` is replaced by ``new``: its poller follows ``superseded_by``.

    A waiting run leaves the queue now; a running one keeps its worker until
    its next progress heartbeat raises :class:`ValidateSuperseded` (or it
    returns), and the newer run waits for that worker to come back.
    """
    old["superseded_by"] = new["run_id"]
    _PENDING[:] = [entry for entry in _PENDING if entry[0] is not old]
    _end_locked(old, "superseded", error=SUPERSEDED)


def _next_startable_locked() -> list[tuple[dict[str, Any], contextvars.Context, Any]]:
    _expire_waiting_locked()
    starts = []
    for entry in list(_PENDING):
        if len(_RUNNING) >= WORKERS + RESERVE:
            break
        job = entry[0]
        key = (job["workspace_id"], job["plan_id"])
        in_workspace = sum(1 for (ws, _pid) in _RUNNING if ws == key[0])
        if key in _RUNNING or in_workspace >= WORKSPACE_MAX:
            continue  # waits: its plan's previous run, or its workspace's share
        if len(_RUNNING) >= WORKERS and in_workspace:
            continue  # the reserve is for a workspace with nothing running
        _PENDING.remove(entry)
        _RUNNING[key] = job
        job["phase"] = "running"
        starts.append(entry)
    return starts


def _dispatch() -> None:
    """Start every waiting run the limits allow."""
    from services.platform_capacity import StartGate, capacity_message, note_spawn_failure

    while True:
        with _LOCK:
            starts = _next_startable_locked()
        if not starts:
            return
        refused = False
        for job, ctx, work in starts:
            gate = StartGate()
            try:
                _pool().submit(ctx.run, gate.wrap(_worker), job, work)
            except RuntimeError as exc:
                note_spawn_failure(exc)
                # The pool queued the item before it tried to start a thread:
                # end the run only if it never started (it then never will).
                if gate.refuse():
                    refused = True
                    with _LOCK:
                        _RUNNING.pop((job["workspace_id"], job["plan_id"]), None)
                        if job["status"] == "running":
                            _end_locked(job, "failed", error=capacity_message("this Validate run"))
        if refused:
            with _LOCK:
                if not _RUNNING:  # no finish will dispatch them: end them with the reason
                    for job, _ctx, _work in _PENDING:
                        _end_locked(job, "failed", error=capacity_message("this Validate run"))
                    _PENDING.clear()
            return


def _worker(job: dict[str, Any], work: Any) -> None:
    token = _CURRENT.set(job)
    outcome: tuple[str, Any, str] = ("failed", None, "The Validate run stopped unexpectedly.")
    try:
        try:
            outcome = ("complete", work(), "")
        except ValidateSuperseded:
            outcome = ("superseded", None, SUPERSEDED)  # stopped at a heartbeat, as asked
        except Exception as exc:  # noqa: BLE001 - reported to its poller
            outcome = ("failed", None, public_job_error(exc))
    finally:
        _CURRENT.reset(token)
        with _LOCK:
            _RUNNING.pop((job["workspace_id"], job["plan_id"]), None)
            if job["status"] == "running":  # a replaced run's end is already set
                _end_locked(job, outcome[0], error=outcome[2], result=outcome[1])
        _dispatch()


def public_job_error(exc: BaseException) -> str:
    """A worker failure as GET /preflight may show it: no server paths, no secrets.

    The data directory (and the plan store's), and the upload directory — a
    sibling, not inside it — are cut from the text, leaving file names
    relative to them. Only absolute roots are replaced: a relative setting
    such as ``DATAFLOW_DATA_DIR=data`` would otherwise rewrite ordinary words.
    """
    import os

    from services import transfer_plan_store
    from services.log_redaction import redact_log_text
    from services.platform_config import data_dir_path, upload_dir_path

    text = str(exc) or exc.__class__.__name__
    labelled = (
        (transfer_plan_store.STORE_PATH.parent, "<data dir>"),
        (data_dir_path(), "<data dir>"),
        (upload_dir_path(), "<upload dir>"),
    )
    roots: dict[str, str] = {}
    for path, label in labelled:
        for candidate in {str(path), str(path.absolute())}:
            if os.path.isabs(candidate) and candidate != os.sep:
                roots.setdefault(candidate, label)
    for root in sorted(roots, key=len, reverse=True):
        text = text.replace(root + os.sep, "").replace(root, roots[root])
    return redact_log_text(text)


def get_plan_preflight_job(plan_id: str, run_id: str = "") -> dict[str, Any] | None:
    """The latest (or the named) Validate run of a plan in the caller's scope.

    A run id is not a bearer handle: it is served only under its own plan and
    only to a caller whose tenant scope covers the run's workspace.
    """
    from services.transfer_plan_store import get_plan

    key = (_owning_workspace(get_plan(plan_id)), plan_id)
    with _LOCK:
        _expire_waiting_locked()  # Studio polls: a run past its wait deadline ends here
        job = _BY_RUN.get(run_id) if run_id else _LATEST.get(key)
        if job is None or job["plan_id"] != plan_id:
            return None
        if not bound_allows(job.get("workspace_id")):
            return None
        return job_public_view(job)


def job_public_view(job: dict[str, Any]) -> dict[str, Any]:
    started = float(job.get("started_at") or time.time())
    view: dict[str, Any] = {
        "plan_id": job["plan_id"],
        "run_id": job["run_id"],
        "status": job["status"],
        "rows_estimate": int(job.get("rows_estimate") or 0),
        "rows_scanned": int(job.get("rows_scanned") or 0),
        "phase": str(job.get("phase") or ""),
        "elapsed_ms": int(max(0.0, time.time() - started) * 1000),
        "error": str(job.get("error") or ""),
    }
    if job.get("superseded_by"):
        view["superseded_by"] = job["superseded_by"]
    if job.get("reason"):
        view["reason"] = job["reason"]
    result = job.get("result")
    if job.get("status") == "complete" and isinstance(result, dict):
        merged = {**result, **view}
        # The SSOT run_id (citable Execute handle) wins over the job handle
        # when they differ — Execute unlocks against the persisted verdict.
        if result.get("run_id"):
            merged["run_id"] = result["run_id"]
            merged["job_run_id"] = job["run_id"]
        return merged
    return view


def report_plan_preflight_progress(
    plan_id: str,
    *,
    rows_scanned: int | None = None,
    rows_estimate: int | None = None,
    phase: str = "",
) -> None:
    """Heartbeat for Studio polling — never invents a verdict.

    Raises :class:`ValidateSuperseded` in a run a newer one replaced, so the
    replaced run stops here and gives its worker back. Only on that run's own
    worker (``_CURRENT``): a synchronous Validate (POST without ``async_run``)
    or a helper thread lands on the plan's live run and is never stopped by
    another run's replacement (D447 round 3: that was a generic 500).
    """
    with _LOCK:
        job = _CURRENT.get()
        if job is not None and job.get("plan_id") == plan_id:
            if job.get("superseded_by"):
                raise ValidateSuperseded(job["run_id"])
        else:
            # A thread without its run: the plan's running, not replaced, run
            # in the starter's tenant scope, if any.
            job = next(
                (
                    j
                    for (_ws, pid), j in _RUNNING.items()
                    if pid == plan_id
                    and not j.get("superseded_by")
                    and bound_allows(j.get("workspace_id"))
                ),
                None,
            )
            if job is None:
                return
        if rows_scanned is not None:
            job["rows_scanned"] = int(rows_scanned)
        if rows_estimate is not None:
            job["rows_estimate"] = int(rows_estimate)
        if phase:
            job["phase"] = phase


def reset_plan_preflight_jobs() -> None:
    """Test isolation only."""
    with _LOCK:
        _LATEST.clear()
        _BY_RUN.clear()
        _PENDING.clear()
        _RUNNING.clear()
