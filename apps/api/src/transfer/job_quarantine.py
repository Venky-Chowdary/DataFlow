"""Job-level quarantine persistence and rollback-plan attachment.

Split out of ``engine.py`` (a god module over its size budget). These helpers
own the durability contract for rejected rows: every row the writers refuse is
persisted to the DLQ and counted on the job document, so a transfer can never
silently drop rows, and an operator always has a replay handle plus a rollback
plan for what already landed.
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


def rebase_batch_rejects(
    details: Any,
    *,
    batch_start: int,
    row_basis: str = "",
) -> list[dict[str, Any]]:
    """Copies of a batch's findings numbered by absolute source row (D35).

    Writers number a finding by its position inside the batch they were
    handed. Across batches that makes two different bad rows share a row
    number, and replay identity falls back to that number when a finding has no
    proven source key. ``batch_row`` / ``batch_offset`` keep the writer's own
    numbering. ``row_basis`` names a count that is not the source's own line
    numbering (rows a recipe removed earlier never reached the writer).
    """
    out: list[dict[str, Any]] = []
    for raw in details or []:
        if not isinstance(raw, dict):
            continue
        detail = dict(raw)
        raw_row = detail.get("row")
        # A record-valued finding (shape divert, Kafka poison message) names
        # its record, not a batch line: there is no number to rebase (D286).
        # Nor does a text label such as an object id: int() of it crashed the
        # run with "invalid literal for int()" (D304).
        local_row = _batch_line(raw_row)
        if local_row > 0:
            detail["batch_row"] = local_row
            detail["batch_offset"] = int(batch_start)
            detail["row"] = int(batch_start) + local_row  # 1-based absolute
            if row_basis:
                detail["row_basis"] = row_basis
        out.append(detail)
    return out


def _batch_line(raw_row: Any) -> int:
    """The writer's 1-based batch line, or 0 when ``row`` names no line."""
    if isinstance(raw_row, bool) or isinstance(raw_row, (dict, list)):
        return 0
    if isinstance(raw_row, int):
        return raw_row
    text = str(raw_row or "").strip()
    return int(text) if text.isdigit() else 0


def rows_with_findings(details: list[dict[str, Any]]) -> int:
    """Distinct source rows that carry a finding of their own."""
    from services.quarantine_dlq import count_finding_rows

    return count_finding_rows(details)


def quarantined_row_count(details: list[dict[str, Any]]) -> int:
    """Source rows the findings quarantine: one row, however many bad cells.

    A writer records one finding per refused cell, so a row with five bad
    cells carries five details. A finding that names no row stands alone.
    The row key is the shared one (``quarantine_dlq.finding_row_key``).
    """
    from services.quarantine_dlq import finding_row_key

    rows: set[Any] = set()
    anonymous = 0
    for d in details:
        if not isinstance(d, dict):
            continue
        key = finding_row_key(d)
        if key is None:
            anonymous += 1
        else:
            rows.add(key)
    return len(rows) + anonymous


def align_reported_rejects(summary: dict[str, Any]) -> int:
    """Make the headline rejected count equal the rows the quarantine table stores.

    Writers count ``source - kept``. A batch can therefore say 7 rejected when
    only 5 findings exist to write into ``{table}_df_quarantine``. The job
    must report the stored count. A refused unit with no finding still reports
    0 — there is no row to open.
    """
    details = [
        d
        for d in (summary.get("rejected_details") or [])
        if isinstance(d, dict)
    ]
    reported = int(summary.get("rejected_rows") or 0)
    try:
        from services.quarantine_dlq import replay_quarantine_details

        stored = quarantined_row_count(replay_quarantine_details(details))
    except Exception:
        stored = rows_with_findings(details)
    # Shape-diverted rows are quarantined in the control-plane DLQ per page
    # (source="shape_divert") — they never sit in ``rejected_details``, but
    # they ARE stored, with a reason. Excluding them would downgrade the
    # headline back to 0 while Inspect shows the rows (R2).
    stored += max(int(summary.get("rows_diverted") or 0), 0)
    if stored == 0:
        return split_refused_unit(details, reported, summary)
    if reported != stored:
        summary["rejected_count_aligned_from"] = reported
        if reported > stored:
            summary["rows_refused_unit"] = reported
            summary["rows_rolled_back"] = reported - stored
        summary["rejected_rows"] = stored
        return stored
    summary["rejected_rows"] = stored
    return stored


def align_rejects_to_stored_table(
    summary: dict[str, Any], dest_result: dict[str, Any] | None
) -> None:
    """Count destination quarantine rows plus control-plane diverted rows.

    A failed write (``rows_written`` 0, or not ok) must not be aligned down to
    zero — that would hide the rejects. A skipped sink is not a table.
    """
    if not isinstance(dest_result, dict):
        return
    if not dest_result.get("ok") or dest_result.get("skipped"):
        return
    written = dest_result.get("rows_written")
    if not isinstance(written, int) or written <= 0:
        return
    # The table stores one record per finding; the headline counts rows.
    from services.quarantine_dlq import replay_quarantine_details

    findings = replay_quarantine_details(
        [d for d in (summary.get("rejected_details") or []) if isinstance(d, dict)]
    )
    if findings:
        written = quarantined_row_count(findings[:written])
    written += max(int(summary.get("rows_diverted") or 0), 0)
    current = int(summary.get("rejected_rows") or 0)
    if written != current:
        summary["rejected_count_aligned_from"] = current
        summary["rejected_rows"] = written


def split_refused_unit(
    details: list[dict[str, Any]], rejected_rows: int, summary: dict[str, Any]
) -> int:
    """Name the rows a refused write unit rolled back, and return the true rejects.

    A refused unit reports every uncommitted row as rejected, because the writers
    count ``source - kept`` and an abort keeps nothing. A 5,000-row batch holding
    2,500 bad cells therefore claimed "5,000 quarantined" while only 2,500 rows
    had a finding to review — a total Inspect could never explain, and no
    remediation could act on. Quarantine is what the writer found; the rest of
    the unit was rolled back with it.
    """
    found = rows_with_findings(details)
    if not details and rejected_rows > 0:
        # No finding at all: the unit was refused before any row was judged
        # (DDL, permission, transport). Nothing is quarantined — there is no
        # row to inspect or replay — the whole unit was rolled back.
        summary["rows_rolled_back"] = rejected_rows
        summary["rows_refused_unit"] = rejected_rows
        summary["rejected_rows"] = 0
        return 0
    if not found or rejected_rows <= found:
        return rejected_rows
    summary["rows_rolled_back"] = rejected_rows - found
    summary["rows_refused_unit"] = rejected_rows
    summary["rejected_rows"] = found
    return found


def _persist_checkpoint_quarantine_delta(
    job_id: str,
    checkpoint: dict[str, Any] | None,
    *,
    request: Any = None,
    last_persisted: list[int],
) -> None:
    """Persist new rejected rows from a buffered checkpoint before continuing.

    Stream path already fail-closes per batch. Buffered writers must not wait
    until terminal status — crash mid-write must not lose quarantine durability.
    ``last_persisted`` is a single-element list holding the count already written.
    """
    details = list((checkpoint or {}).get("rejected_details") or [])
    # CDC persists its own quarantine (pipeline-tagged) before advancing.
    if not details or (checkpoint or {}).get("quarantine_cdc_owned"):
        return
    prev = max(
        int(last_persisted[0] or 0),
        int((checkpoint or {}).get("quarantine_dlq_persisted_count") or 0),
    )
    if len(details) <= prev:
        return
    new_details = details[prev:]
    try:
        from services.quarantine_dlq import persist_rejected_rows

        persist_rejected_rows(
            job_id=job_id,
            rejected_details=new_details,
            workspace_id=str(getattr(request, "workspace_id", "") or "")
            if request
            else "",
            source="buffered_checkpoint",
            connector=str(
                getattr(getattr(request, "destination", None), "format", "")
                or getattr(getattr(request, "destination", None), "kind", "")
                or ""
            )
            if request
            else "",
        )
        last_persisted[0] = len(details)
        if isinstance(checkpoint, dict):
            checkpoint["quarantine_dlq_persisted_count"] = len(details)
    except Exception as exc:
        raise RuntimeError(
            "Quarantine DLQ persist failed at buffered checkpoint — refuse to "
            f"continue (rows cannot disappear): {exc}"
        ) from exc


def checkpoint_quarantine_summary(
    checkpoint: dict[str, Any],
    details: list[dict[str, Any]],
    preview: list[dict[str, Any]],
    total: int,
    truncated: bool,
) -> dict[str, Any]:
    """Destination summary for a running checkpoint, findings named separately.

    A writer counts ``source - kept`` per unit, so a refused batch reports every
    uncommitted row as rejected. Written straight onto the job that becomes
    "5,000 quarantined / 0 findings" on Inspect: the rows without a finding of
    their own were rolled back with the batch, and no finding exists to show.
    """
    summary: dict[str, Any] = {
        "checksum": checkpoint.get("checksum", ""),
        "rejected_details": preview,
        "rejected_details_total": total,
        "rejected_details_truncated": truncated,
        "quarantine_checkpoint_durable": True,
    }
    phase_profile = checkpoint.get("phase_profile")
    if isinstance(phase_profile, dict):
        summary["phase_profile"] = phase_profile
    rejected = int(checkpoint.get("rejected_rows") or total or 0)
    summary["rejected_rows"] = split_refused_unit(details, rejected, summary)
    return summary


def _persist_job_quarantine(
    job_id: str,
    dest_summary: dict[str, Any],
    request: Any = None,
    *,
    already_persisted: list[int] | None = None,
    canonical_details: list[dict[str, Any]] | None = None,
) -> None:
    """Durable DLQ write for rejected rows — fail closed if control-plane persist fails.

    ``canonical_details`` is the pre-redaction payload. The job document keeps
    masked previews for operators; the DLQ must keep the cells replay will
    write. Persisting the masked copy wrote ``j***@***.com`` and the mangled
    null sentinel into destination columns.

    Writes control-plane JSONL/Mongo **and** (when supported) a destination
    ``{table}_df_quarantine`` table so operators can query/promote with SQL.

    Module 5: never complete as success/quarantine-ok when rejected rows exist
    but control-plane DLQ is not durable (replay would find nothing).

    When checkpoint/stream already persisted a prefix of ``rejected_details``,
    only the delta is appended to the control-plane DLQ (no duplicate rows).
    Destination quarantine table is still written once here (not mid-stream).
    """
    align_reported_rejects(dest_summary)
    # Operator preview stays on the summary. Locals below are the unmasked
    # cells captured before redact_destination_summary; the DLQ and the
    # destination quarantine table must not store the mask.
    display_details = dest_summary.get("rejected_details")
    if canonical_details is not None:
        dest_summary["rejected_details"] = list(canonical_details)
    details = list(dest_summary.get("rejected_details") or [])
    if canonical_details is not None:
        dest_summary["rejected_details"] = display_details
    if not details:
        rejected = int(dest_summary.get("rejected_rows") or 0)
        # Rows the shape stage diverted were already quarantined in the
        # control-plane DLQ per page — they are stored, with a reason. Only a
        # residual (refused write unit with no findings) goes through
        # split_refused_unit; diverted rows must not zero the headline.
        refused = rejected - max(int(dest_summary.get("rows_diverted") or 0), 0)
        if refused > 0:
            dest_summary["rejected_rows"] = max(rejected - refused, 0)
            split_refused_unit(details, refused, dest_summary)
            dest_summary["rejected_rows"] = int(
                dest_summary.get("rejected_rows") or 0
            ) + max(int(dest_summary.get("rows_diverted") or 0), 0)
        dest_summary["rejected_details_total"] = 0
        dest_summary["quarantine_durable"] = True
        return
    from services.quarantine_dlq import (
        is_contract_skip_detail,
        persist_rejected_rows,
        replay_quarantine_details,
    )

    skip_n = sum(1 for d in details if is_contract_skip_detail(d))
    replay_all = replay_quarantine_details(details)
    dest_summary["rows_skipped_contract"] = skip_n
    dest_summary["rows_quarantined_replay"] = len(replay_all)
    dest_summary["rejected_details_total"] = len(details)
    dest_summary["rejected_details_truncated"] = len(details) > 2000
    already = int(
        (already_persisted[0] if already_persisted else None)
        or dest_summary.get("quarantine_dlq_persisted_count")
        or 0
    )
    already = max(0, min(already, len(details)))
    delta = details[already:]
    if not replay_all:
        # SKIP_ROW / audit-skip only — persist skip_audit (not replay), then ok.
        try:
            if delta:
                persist_rejected_rows(
                    job_id=job_id,
                    rejected_details=delta,
                    workspace_id=str(getattr(request, "workspace_id", "") or "")
                    if request
                    else "",
                    source="universal_engine",
                    connector=str(
                        getattr(getattr(request, "destination", None), "format", "")
                        or getattr(getattr(request, "destination", None), "kind", "")
                        or ""
                    )
                    if request
                    else "",
                )
            dest_summary["quarantine_durable"] = True
            dest_summary["quarantine_dlq_persisted_count"] = len(details)
            if already_persisted is not None:
                already_persisted[0] = len(details)
        except Exception as exc:
            dest_summary["quarantine_skip_audit_error"] = str(exc)[:300]
            # Replay not required for skip-only; still surface audit loss.
            dest_summary["quarantine_durable"] = True
            dest_summary["quarantine_dlq_persisted_count"] = already
        return
    try:
        if delta:
            persist_rejected_rows(
                job_id=job_id,
                rejected_details=delta,
                workspace_id=str(getattr(request, "workspace_id", "") or "")
                if request
                else "",
                source="universal_engine",
                connector=str(
                    getattr(getattr(request, "destination", None), "format", "")
                    or getattr(getattr(request, "destination", None), "kind", "")
                    or ""
                )
                if request
                else "",
            )
        dest_summary["quarantine_dlq_persisted_count"] = len(details)
        if already_persisted is not None:
            already_persisted[0] = len(details)
    except Exception as exc:
        dest_summary["quarantine_dlq_error"] = str(exc)[:300]
        dest_summary["quarantine_durable"] = False
    else:
        dest_summary["quarantine_durable"] = True

    # Destination-side DLQ table (SQL sinks). Failures are surfaced — never silent.
    # Control-plane durability remains the fail-closed authority for Module 5.
    # Skip when a prior finalize already wrote the dest quarantine for this job.
    # SKIP_ROW audit skips are excluded — not replay holdouts.
    if (
        request is not None
        and getattr(request, "destination", None) is not None
        and not dest_summary.get("dest_quarantine_rows")
        and replay_all
        # FAIL_JOB must not litter: when the destination provably has no
        # table for these findings to sit beside (the run failed before
        # CREATE, or the created-table undo already dropped it), a sibling
        # ``{table}_df_quarantine`` is an orphan, not evidence — the findings
        # stay durable in the control-plane DLQ (D1).
        and not _destination_table_absent(request.destination, dest_summary)
    ):
        try:
            from services.dest_quarantine import write_dest_quarantine

            dest_result = write_dest_quarantine(
                request.destination,
                replay_all,
                job_id=job_id,
            )
            dest_summary["dest_quarantine"] = dest_result
            if dest_result.get("ok") and not dest_result.get("skipped"):
                dest_summary["dest_quarantine_table"] = dest_result.get("table")
                dest_summary["dest_quarantine_rows"] = dest_result.get("rows_written")
                align_rejects_to_stored_table(dest_summary, dest_result)
        except Exception as exc:
            dest_summary["dest_quarantine_error"] = str(exc)[:300]
            dest_summary.setdefault(
                "dest_quarantine", {"ok": False, "error": str(exc)[:300]}
            )

    from services.quarantine_dlq import assert_quarantine_durable_or_raise

    assert_quarantine_durable_or_raise(dest_summary)


def _destination_table_absent(destination: Any, dest_summary: dict[str, Any]) -> bool:
    """True only when the destination *provably* has no table right now.

    ``False`` on any resolution/probe failure — a missed probe must never
    suppress the evidence table for a live destination.
    """
    try:
        from services.dest_precount import count_dialect, destination_table_exists
        from services.dialect_profiles import schema_from_cfg
        from src.transfer.adapters import (
            resolve_connector_config,
            resolve_dest_table,
        )

        cfg = resolve_connector_config(destination)
        db_type = count_dialect(
            str(cfg.get("type") or getattr(destination, "format", "") or "")
        )
        if db_type != "snowflake":
            # Only Snowflake pairs the skip with the created-this-run
            # _DF_QUARANTINE drop — on MySQL/PG/etc. the DLQ evidence write
            # is the contract and created-table cleanup owns the litter.
            return False
        table = str(
            dest_summary.get("table")
            or dest_summary.get("collection")
            or resolve_dest_table(db_type, destination, "dt_import")
            or ""
        ).strip()
        if not table:
            return False
        exists = destination_table_exists(
            db_type,
            cfg,
            schema=schema_from_cfg(db_type, cfg),
            table_name=table,
        )
        return exists is False
    except Exception:  # noqa: BLE001 - unknown is not absent
        return False


def fail_closed_on_silent_loss(
    *,
    job_id: str,
    request: Any,
    dest_summary: dict[str, Any],
    recon: dict[str, Any],
    rows_written: int,
    operation: str,
) -> Any | None:
    """Refuse terminal success when a measured dest population does not close.

    Returns a failed ``TransferResult`` or ``None`` when the ledger is honest
    (balanced, or dest unmeasured). Owner: ``services.row_conservation``.
    A run that must be reversible whose enforced column was checked on fewer
    rows than were written fails here too, before success (review 4, H-1).
    """
    from services.row_conservation import (
        PopulationConservationError,
        assert_population_conservation_closed,
    )
    from src.transfer.models import TransferResult

    unchecked = _enforcement_shortfall(job_id, request, dest_summary, recon, rows_written, operation)
    if unchecked is not None:
        return unchecked
    try:
        ledger = assert_population_conservation_closed(
            {
                "records_processed": rows_written,
                "sync_mode": str(getattr(request, "sync_mode", "") or ""),
                "reconciliation": recon,
                "destination_summary": dest_summary,
                "rejected_rows": dest_summary.get("rejected_rows"),
                "coerced_null_rows": dest_summary.get("coerced_null_rows"),
            },
            validation_mode=str(getattr(request, "validation_mode", "") or ""),
        )
    except PopulationConservationError as exc:
        from services.mongodb_service import get_mongodb_service
        from src.transfer.engine_finish import OVERWRITE_RESTORED_NOTE, _settle_backup_after_error

        note = str(exc)
        dest_summary = dict(dest_summary)
        dest_summary["silent_loss"] = True
        dest_summary["conservation_error"] = note[:500]
        # D285: this run never committed. Its overwrite backup goes back now; a
        # leaked one was settled by the next run instead, over newer rows.
        if _settle_backup_after_error(request.destination, exc):
            note = f"{note} {OVERWRITE_RESTORED_NOTE}"
            dest_summary.update(partial_batch_undo="restored", partial_batch_undo_note=OVERWRITE_RESTORED_NOTE)
        get_mongodb_service().update_job_status(
            job_id,
            "failed",
            error=note,
            phase="failed",
            progress_pct=99,
            message=note,
            reconciliation=recon,
            destination_summary=dest_summary,
            rejected_rows=int(dest_summary.get("rejected_rows", 0) or 0),
            coerced_null_rows=int(dest_summary.get("coerced_null_rows", 0) or 0),
        )
        return TransferResult(
            success=False,
            error=note,
            operation=operation,
            job_id=job_id,
            records_transferred=rows_written,
            destination_summary=dest_summary,
            reconciliation=recon,
        )
    dest_summary["row_accounting"] = ledger.to_dict()
    recon["row_accounting"] = ledger.to_dict()
    return None


def _enforcement_shortfall(job_id: str, request: Any, dest_summary: dict[str, Any], recon: dict[str, Any],
                           rows_written: int, operation: str) -> Any | None:
    """A failed ``TransferResult`` when an enforced column was checked on fewer rows than were written."""
    from services.reversibility_enforce import SUMMARY_KEY, ReversibilityViolation, assess, summary

    if not getattr(request, "require_reversibility", False):
        return None
    found = summary(job_id, forget=False)
    if found is None:
        return None
    found, note = assess(found, rows_written, dest_summary.get("streams"), dest_summary)  # each table: own count
    if note is None:
        return None
    summary(job_id)  # the run ends here: its tally is recorded below, never as enforced
    from src.transfer.engine import get_mongodb_service  # lazy: the engine's own store accessor
    from src.transfer.engine_finish import _settle_backup_after_error
    from src.transfer.models import TransferResult

    logger.error("Job %s: %s", job_id, note)
    restored = _settle_backup_after_error(request.destination, ReversibilityViolation(note))
    dest_summary[SUMMARY_KEY] = found
    message = note + (" The previous destination table was restored." if restored else "")
    get_mongodb_service().update_job_status(
        job_id, "failed", error=message, phase="failed", progress_pct=99, message=message,
        reconciliation=recon, destination_summary=dest_summary,
    )
    return TransferResult(success=False, error=message, operation=operation, job_id=job_id,
                          records_transferred=rows_written, destination_summary=dest_summary, reconciliation=recon)


def _attach_job_rollback_plan(
    job_id: str, dest_summary: dict[str, Any], request: Any = None
) -> None:
    """Module 6: stamp signed rollback plan onto destination_summary."""
    try:
        from services.migration_rollback import attach_rollback_plan

        dest = getattr(request, "destination", None) if request is not None else None
        attach_rollback_plan(
            dest_summary,
            job_id=job_id,
            sync_mode=str(getattr(request, "sync_mode", "") or "") if request else "",
            destination_table=str(
                dest_summary.get("table")
                or dest_summary.get("collection")
                or getattr(dest, "table", "")
                or getattr(dest, "collection", "")
                or ""
            ),
            dest_type=str(
                getattr(dest, "format", "") or getattr(dest, "kind", "") or ""
            ),
        )
    except Exception as rb_exc:
        logger.warning(
            "rollback plan attach failed (plan stamp only): %s",
            rb_exc,
            exc_info=rb_exc,
        )
