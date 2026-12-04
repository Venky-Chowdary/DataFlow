"""The tracked run's job shell: opened before the transfer, settled after it.

Moved out of :mod:`src.transfer.engine` (size budget). Every job-store call
goes through the ``job_store`` callable the engine passes, so the test seam
that patches ``src.transfer.engine.get_mongodb_service`` keeps working.
"""

from __future__ import annotations

import logging
from typing import Any, Callable

logger = logging.getLogger("src.transfer.engine")

JobStore = Callable[[], Any]


def open_job_shell(request: Any, job_id: str, *, resume: bool, job_store: JobStore) -> Any:
    """Stamp the route's dedupe options and make sure the job document exists.

    Programmatic callers (tests/CLI/fleet) may pass a job_id that is not yet
    in the store: a pending shell is minted so checkpoint persistence cannot
    fail closed only because the document is missing. Resume is the one
    sanctioned exit from a terminal status, and it belongs here rather than
    only in the HTTP router: every resume caller (fleet worker, scheduler
    retry, CLI) otherwise aborts at its first checkpoint save, which the job
    store rejects as a terminal-status regression, after the writer has
    already committed rows.

    Returns the failed :class:`TransferResult` when a declared dedupe key
    cannot be honoured (D402), else ``None``.
    """
    from connectors.write_resilience import declare_dedupe_key
    from services.duplicate_policy import declared_dedupe_columns, stamp_route_duplicate_options

    stamp_route_duplicate_options(request)  # whether or not Validate runs
    # The key the overwrite's pre-commit check enforces (the destination's, as
    # pg_overwrite_dedupe_guard reads it): a COPY swap with no check refuses.
    dest_extra = dict(getattr(getattr(request, "destination", None), "extra", None) or {})
    declare_dedupe_key(job_id, declared_dedupe_columns(dest_extra))
    try:
        mongo_boot = job_store()
        if not mongo_boot.get_job(job_id):
            mongo_boot.create_transfer_job(
                {"_id": job_id, "status": "pending", "message": "Execute started (job shell)"}
            )
        elif resume:
            mongo_boot.clear_job_cancel(job_id)
            mongo_boot.update_job_status(
                job_id, "running", phase="resuming",
                message="Resume from last committed checkpoint", allow_terminal_exit=True,
            )
    except Exception:
        logger.debug("job shell bootstrap skipped for %s", job_id, exc_info=True)
    return fail_unhonoured_dedupe(request, job_id, job_store=job_store)


def fail_unhonoured_dedupe(request: Any, job_id: str, *, job_store: JobStore) -> Any:
    """A failed result when a declared ``dedupe_key`` would be written unhonoured, else ``None``."""
    from services.duplicate_policy import declared_dedupe_refusal

    from .models import TransferResult

    refusal = declared_dedupe_refusal(request)
    if not refusal:
        return None
    job_store().update_job_status(job_id, "failed", error=refusal, phase="failed")
    return TransferResult(success=False, error=refusal, operation=request.operation, job_id=job_id)


def settle_auto_create(job_id: str, result: Any, *, job_store: JobStore) -> None:
    """Keep or roll back the tables this run auto-created, by what it wrote.

    A success that wrote rows keeps them. A failure with no rows drops them,
    except a cancelled run whose chunks already committed to the auto-created
    table: dropping it would delete the committed prefix while the job report
    says the rows landed, and the write ledger would skip them on resume
    (D102/D42, silent data loss).
    """
    from services.auto_create_lifecycle import (
        clear_auto_create_job,
        mark_auto_create_committed,
        rollback_uncommitted_auto_creates,
    )

    try:
        written = int(
            getattr(result, "rows_written", 0) or getattr(result, "records_transferred", 0) or 0
        )
        success = bool(getattr(result, "success", False))
        if success and written > 0:
            mark_auto_create_committed(job_id)
            clear_auto_create_job(job_id)
            return
        if success or written:
            clear_auto_create_job(job_id)
            return
        if _cancelled_with_rows(job_id, job_store):
            mark_auto_create_committed(job_id)
            clear_auto_create_job(job_id)
            return
        dropped = rollback_uncommitted_auto_creates(job_id)
        if dropped:
            details = dict(getattr(result, "error_details", None) or {})
            details["auto_create_rolled_back"] = dropped
            try:
                result.error_details = details
            except Exception:  # noqa: BLE001 - a frozen result keeps its details
                logger.debug("auto_create rollback detail not recorded", exc_info=True)
    except Exception:
        logger.debug("auto_create finalize failed", exc_info=True)


def _cancelled_with_rows(job_id: str, job_store: JobStore) -> bool:
    try:
        job = job_store().get_job(job_id) or {}
        return bool(
            (job.get("cancel_requested") or str(job.get("status") or "") == "cancelled")
            and int(job.get("records_processed") or 0) > 0
        )
    except Exception:  # noqa: BLE001 - a store miss keeps the safe rollback
        return False
