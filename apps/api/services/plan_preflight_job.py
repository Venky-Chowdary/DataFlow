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
#: review). A run replaced by a newer one of the same plan before it started
#: never starts; past ``QUEUE_MAX`` waiting runs a new one is refused.
WORKERS = 4
QUEUE_MAX = 64
_POOL: Any = None
_WAITING = 0
SUPERSEDED = "Replaced by a newer Validate run of this plan."


def _pool() -> Any:
    global _POOL
    if _POOL is None:
        from concurrent.futures import ThreadPoolExecutor

        _POOL = ThreadPoolExecutor(max_workers=WORKERS, thread_name_prefix="plan-preflight")
    return _POOL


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
    }
    with _LOCK:
        _LATEST[key] = job
        _BY_RUN[run_id] = job
    # 202 is the accept snapshot. The worker may finish before the handler
    # returns — GET /preflight is the live view; do not race status here.
    accepted = job_public_view(job)

    def _run() -> None:
        global _WAITING
        with _LOCK:
            if job.get("refused"):
                return  # its submit failed; the pool may still have queued it
            _WAITING -= 1
            if _LATEST.get(key) is not job:
                _replaced(job)  # never started: a newer run of this plan is queued
                return
            job["phase"] = "running"
        try:
            result = run_plan_preflight(
                plan_id,
                acknowledgments=acknowledgments,
                shape_recipe=shape_recipe,
            )
            with _LOCK:
                if _LATEST.get(key) is not job:
                    _replaced(job)  # its poller sees an end, not "running" forever
                    return
                job["status"] = "complete"
                job["result"] = result
                job["finished_at"] = time.time()
        except Exception as exc:
            with _LOCK:
                if _LATEST.get(key) is not job:
                    _replaced(job)
                    return
                job["status"] = "failed"
                job["error"] = public_job_error(exc)
                job["finished_at"] = time.time()

    _submit(job, contextvars.copy_context(), _run)
    return accepted


def _replaced(job: dict[str, Any]) -> None:
    job["status"] = "failed"
    job["error"] = SUPERSEDED
    job["finished_at"] = time.time()


def _submit(job: dict[str, Any], ctx: contextvars.Context, run: Any) -> None:
    """Queue ``run`` on the shared pool, or fail the job now with the reason."""
    global _WAITING
    from services.platform_capacity import capacity_message, note_spawn_failure

    with _LOCK:
        busy = _WAITING >= QUEUE_MAX
        if not busy:
            _WAITING += 1
    reason = ""
    if busy:
        reason = (
            f"Datawrap is already validating {QUEUE_MAX} plans on this server, so this Validate "
            "run was not started. Try again in a minute."
        )
    else:
        try:
            _pool().submit(ctx.run, run)
        except RuntimeError as exc:
            note_spawn_failure(exc)
            with _LOCK:
                job["refused"] = True
                _WAITING -= 1
            reason = capacity_message("this Validate run")
    if reason:
        with _LOCK:
            job["status"] = "failed"
            job["error"] = reason
            job["finished_at"] = time.time()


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
    """Heartbeat for Studio polling — never invents a verdict."""
    with _LOCK:
        # The worker thread carries the starter's tenant scope (copied
        # context), so the heartbeat lands on that caller's run of this plan.
        job = next(
            (
                j
                for (_ws, pid), j in _LATEST.items()
                if pid == plan_id
                and j.get("status") == "running"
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
