"""Run completion: success status, verified finish and overwrite-backup settlement (re-exported by src.transfer.engine)."""

from __future__ import annotations

from .models import EndpointConfig
from .models import TransferResult
from typing import Any
import logging

from connectors.table_manager import ROW_COPY_BACKUP_ENGINE
from connectors.overwrite_set_aside import SET_ASIDE_ENGINES

logger = logging.getLogger("src.transfer.engine")


def _checkpoint_has_progress(checkpoint: Any) -> bool:
    """True when the checkpoint has durable resume tokens (parity with Module 14).

    Must match ``job_has_durable_progress`` / ``evaluate_resume_safety`` — cursor /
    file_offset alone are enough to resume. Narrow row-only checks wiped those
    tokens on reclaim and restarted append from zero (silent duplicates).
    """
    if not checkpoint:
        return False
    try:
        return bool(
            int(getattr(checkpoint, "chunk_index", 0) or 0) > 0
            or int(getattr(checkpoint, "offset", 0) or 0) > 0
            or int(getattr(checkpoint, "rows_processed", 0) or 0) > 0
            or int(getattr(checkpoint, "file_offset", 0) or 0) > 0
            or getattr(checkpoint, "cursor_value", None) is not None
            or getattr(checkpoint, "dynamodb_cursor", None)
            or getattr(checkpoint, "kafka_cursor", None)
            or getattr(checkpoint, "es_search_after", None) is not None
        )
    except (TypeError, ValueError):
        return False


def _raise_if_job_cancelled(
    mongo: Any, job_id: str, *, rows_written: int | None = None
) -> None:
    """Stop the writer when the operator or a lost lease asked it to stop.

    Progress writes that the cancel fence refuses are the same signal: the
    loop used to ignore a False return and keep inserting. ``rows_written``
    is whatever this chunk already committed, so the cancelled job does not
    report 0 rows for a table that now holds them.
    """
    from services.cancel_check import raise_if_job_cancelled

    raise_if_job_cancelled(mongo, job_id, rows_written=rows_written)


def _progress_write_or_cancel(mongo: Any, job_id: str, **update: Any) -> None:
    from src.transfer.engine import (  # lazy: honours monkeypatches on the original module
        _raise_if_job_cancelled,
    )
    accepted = mongo.update_job_status(job_id, "running", **update)
    if accepted is False:
        _raise_if_job_cancelled(
            mongo,
            job_id,
            rows_written=update.get("records_processed"),
        )


def _stamp_read_scope(mongo: Any, job_id: str, fields: dict) -> None:
    """D208: an upsert job says what it read — full source, no watermark."""
    from services.full_pass_rerun import READ_SCOPE_KEY, run_read_scope

    try:
        staged = (mongo.get_job(job_id) or {}).get(READ_SCOPE_KEY)
    except Exception:  # noqa: BLE001 - a store without get_job still reports
        staged = None
    scope = run_read_scope(
        fields.get("destination_summary"),
        rows_read=fields.get("records_processed"),
        staged=staged if isinstance(staged, dict) else None,
    )
    if scope is not None:
        fields[READ_SCOPE_KEY] = scope


def _boundary_duplicates_accepted(summary: Any) -> bool:
    from .stream_boundary_keyed import BOUNDARY_TIE_KEY

    tie = summary.get(BOUNDARY_TIE_KEY) if isinstance(summary, dict) else None
    return isinstance(tie, dict) and bool(tie.get("accepted"))


def _write_success_status(mongo: Any, job_id: str, status: str, **fields: Any) -> Any:
    """Write the success terminal status, or record the commit on a cancelled job.

    Cancel is sticky, so a success write landing after Cancel is refused —
    but by then the rows are committed. Leaving the cancelled job at its
    last heartbeat hid them (QA MXD10).
    """
    from services.incremental_drift import WATERMARK_REPORT_KEY, watermark_report
    from services.job_status import cancel_outcome_for

    report = watermark_report(
        fields.get("destination_summary"), rows_selected=fields.get("records_processed")
    )
    if report is not None:
        fields.setdefault(WATERMARK_REPORT_KEY, report)
        if report.get("after") not in (None, ""):
            # A quiet run advances nothing, but the job still names the
            # watermark the route stands at — the schedule follows it.
            fields.setdefault("cursor_value", report["after"])
    else:
        _stamp_read_scope(mongo, job_id, fields)
    # The next append compares against this run's baseline: record it before
    # "completed" is visible, never after (it reads the whole destination).
    from services.append_continuity import record_before_success_status
    from services.reversibility_enforce import record_on_success

    record_before_success_status()
    # Gate-8 compared the columns this run wrote: name the ones it left out.
    from services.column_coverage_report import stamp_column_coverage

    stamp_column_coverage(mongo, job_id, fields)
    # A reversible run: which conditional columns were checked on every row. One checked on fewer rows
    # than were written is never reported as enforced: the job fails with that reason (review 4, H-1).
    shortfall = record_on_success(job_id, fields)
    warnings = (fields.get("destination_summary") or {}).get("post_commit_warnings")
    if warnings and "post_commit_warnings" not in fields:
        fields["post_commit_warnings"] = list(warnings)  # e.g. a backup left behind
    from services.added_column_stale_rows import pop_unmeasured_note

    unmeasured = pop_unmeasured_note(job_id)  # D438: never a silent green
    null_unmeasured = str((fields.get("destination_summary") or {}).get("null_cursor_unmeasured") or "")
    if null_unmeasured:  # D423: a NULL-cursor count the run could not take exactly
        unmeasured = f"{unmeasured} {null_unmeasured}".strip()
    if unmeasured:
        fields["post_commit_warnings"] = [*(fields.get("post_commit_warnings") or []), unmeasured]
        fields["message"] = f"{fields.get('message') or ''} {unmeasured}".strip()
    if shortfall:
        status = "failed"
        fields.update(error=shortfall, message=shortfall, phase="failed")
    elif status == "completed" and (
        unmeasured or _boundary_duplicates_accepted(fields.get("destination_summary"))
        or any((w.get("overwrite_backup") or {}).get("uncommitted") for w in warnings or [] if isinstance(w, dict))
    ):
        # D335: a route that accepted possible boundary duplicates never reads green;
        # nor does one whose added column was not measured on copied rows (D438).
        status = "completed_with_warnings"
    written = mongo.update_job_status(job_id, status, **fields)
    if written is not False:
        return written
    try:
        job = mongo.get_job(job_id) or {}
    except Exception as exc:  # noqa: BLE001 - the refusal itself is returned
        logger.error(
            "Job %s: success write refused and the job could not be read: %s",
            job_id,
            exc,
            exc_info=exc,
        )
        return written
    if not (job.get("cancel_requested") or str(job.get("status") or "") == "cancelled"):
        return written
    outcome = cancel_outcome_for(fields.get("records_processed"), tally_is_exact=True)
    logger.warning(
        "Job %s: cancel landed after %s row(s) committed; recording them on the cancelled job",
        job_id,
        outcome["rows_committed"],
    )
    kept = {
        key: fields[key]
        for key in (
            "records_processed",
            "rejected_rows",
            "coerced_null_rows",
            "rejected_details",
            "destination_summary",
            "reconciliation",
            "destination_database",
            "destination_collection",
        )
        if key in fields
    }
    mongo.update_job_status(
        job_id,
        "cancelled",
        phase="cancelled",
        message=outcome["message"],
        cancel_outcome=outcome,
        **kept,
    )
    return written


def _finish_verified_run(
    mongo: Any,
    job_id: str,
    exc: BaseException,
    *,
    request: Any,
    rows_written: int,
    dest_summary: dict[str, Any] | None,
    recon: dict[str, Any] | None,
    total_rows: int | None = None,
) -> TransferResult:
    """A step after Gate-8 proved the load raised. The run still succeeded.

    QA MX2-15: 120,000 rows landed with matching checksums and the job read
    *failed*, because bookkeeping after the proof (status write under a slow
    control plane, lineage emit, contract finalize, slot release) shared the
    ``try`` whose handler fails the job — and, for MySQL/Mongo rename-aside
    overwrite, *restored the previous table* over the verified rows.

    Here the backup is discarded (the new rows are proven), the terminal
    status is written with bounded retry, and the failing step is recorded as
    a ``post_commit_warning`` — visible, never a status flip.
    """
    from src.transfer.engine import (  # lazy: honours monkeypatches on the original module
        _TERMINAL_WRITE_ATTEMPTS,
        _settle_overwrite_backup,
        _write_success_status,
    )
    import time as _time
    from datetime import datetime, timezone

    from services.job_status import terminal_status_for

    summary = dict(dest_summary or {})
    warning = {
        "step": "post_commit",
        "error": f"{type(exc).__name__}: {exc}"[:500],
        "at": datetime.now(timezone.utc).isoformat(),
    }
    summary["post_commit_warnings"] = list(summary.get("post_commit_warnings") or []) + [
        warning
    ]
    logger.error(
        "Job %s: post-commit step failed after Gate-8 passed; the load stands: %s",
        job_id,
        exc,
        exc_info=exc,
    )
    _settle_overwrite_backup(request.destination, restore=False, summary=summary)
    terminal = terminal_status_for(
        summary.get("rejected_rows", 0), summary.get("coerced_null_rows", 0)
    )
    message = (recon or {}).get(
        "message", f"Transferred {rows_written:,} rows successfully"
    )
    for attempt in range(_TERMINAL_WRITE_ATTEMPTS):
        try:
            _write_success_status(
                mongo,
                job_id,
                terminal,
                records_processed=rows_written,
                progress_pct=100,
                phase="completed",
                message=message,
                # Gate-8 already passed on this path — the verified 100, same
                # as the normal success sites (M1).
                reconcile_pct=100,
                rejected_rows=int(summary.get("rejected_rows", 0) or 0),
                coerced_null_rows=int(summary.get("coerced_null_rows", 0) or 0),
                destination_summary=summary,
                reconciliation=recon or {},
                post_commit_warnings=summary["post_commit_warnings"],
            )
            break
        except Exception as write_exc:  # noqa: BLE001
            logger.warning(
                "Job %s terminal status write attempt %s failed: %s",
                job_id,
                attempt + 1,
                write_exc,
            )
            if attempt + 1 < _TERMINAL_WRITE_ATTEMPTS:
                _time.sleep(min(8.0, 0.5 * (2**attempt)))
    return TransferResult(
        success=True,
        job_id=job_id,
        records_transferred=rows_written,
        operation=request.operation,
        source_summary={"rows": total_rows} if total_rows is not None else {},
        destination_summary=summary,
        reconciliation=recon or {},
    )


#: Backup kinds a failed overwrite restores and a committed one discards.
RESTORABLE_BACKUP_ENGINES = frozenset(
    {"mysql", "mongodb", ROW_COPY_BACKUP_ENGINE, *SET_ASIDE_ENGINES}
)

#: What a failed overwrite reports once its pre-run backup is back in place.
OVERWRITE_RESTORED_NOTE = (
    "The previous destination table was restored. This run's replacement was removed."
)


def _settle_backup_after_error(
    destination: EndpointConfig, exc: BaseException, *, request: Any = None
) -> bool:
    """Settle the pre-run backup after a run ended on ``exc``.

    D134 — a cancel is not a failed batch (D102): the committed prefix stays,
    the job reports it, and the checkpoint and route watermark already point
    past it. Restoring the pre-run backup removed those rows behind the
    resume, which then skipped them as landed and still verified.

    An overwrite never resumes past a checkpoint (it restarts from the first
    row), so a cancelled overwrite puts its pre-run rows back instead of
    leaving the destination empty (:mod:`src.transfer.cancel_restore`).
    """
    from src.transfer.engine import (  # lazy: honours monkeypatches on the original module
        TransferCancelled,
        _settle_overwrite_backup,
    )
    if isinstance(exc, TransferCancelled):
        from .cancel_restore import restorable_on_cancel, restore_on_cancel

        held = restorable_on_cancel(destination, request)
        if held:
            ok = restore_on_cancel(destination, exc, held, request)
            from .overwrite_outcome import carry_onto_exception

            # A backup restore / drop that failed during the cancel reaches the job too.
            carry_onto_exception(destination, exc)
            return ok
    restore = not isinstance(exc, TransferCancelled)
    restored = _settle_overwrite_backup(destination, restore=restore)
    from .overwrite_outcome import carry_onto_exception

    carried = carry_onto_exception(destination, exc) is not None or getattr(exc, "overwrite_restore", None)
    if request is not None:
        from .engine_kafka import commit_kafka_offsets_landed_on_failure

        # After every rollback above: offsets up to the Kafka pages kept (D286 review).
        commit_kafka_offsets_landed_on_failure(request, exc, restored=bool(restored or carried))
    if carried:
        return restored  # the job reports the exact recovery (N1)
    if restore and restored:
        # The stream's undo judged the live object before this restore ran
        # ("already held N row(s) ... left in place"). The backup is the
        # rollback, and it just put the pre-run object back (E1-025).
        setattr(exc, "failed_batch_undo_note", OVERWRITE_RESTORED_NOTE)
    return restored


def _settle_blocked_write(request: Any, blocked: BaseException) -> bool:
    """A blocked write: put the pre-run backup back, then commit the Kafka
    offsets of the pages the run kept, unless that backup came back (D286 review)."""
    from src.transfer.engine import _settle_overwrite_backup  # lazy: honours monkeypatches
    from .engine_kafka import commit_kafka_offsets_landed_on_failure

    restored = _settle_overwrite_backup(request.destination, restore=True)
    commit_kafka_offsets_landed_on_failure(request, blocked, restored=restored)
    return restored


def _settle_overwrite_backup(
    destination: EndpointConfig, *, restore: bool, summary: dict[str, Any] | None = None
) -> bool:
    """Drop a rename-aside backup after success, or put it back after failure.

    MySQL and Mongo leave the previous object under ``__df_bak``; Snowflake,
    BigQuery, Elasticsearch and S3 set it aside the same way
    (:mod:`connectors.overwrite_set_aside`); the generic SQL driver keeps a
    row copy. A failed load puts that backup back onto the live name, so a
    refused overwrite (every row quarantined, a failed proof) does not publish
    an empty or partial object. PostgreSQL empties in place inside a
    transaction the writer commits once.

    ``summary`` (a successful run's destination summary): a backup that could
    not be dropped becomes a job warning there, not only a log line.
    """
    # A multi-table run parks each landed stream's backup under its table
    # until the run's outcome is known: settled with the rest, never early.
    parked = settle_parked_overwrite_backups(destination, restore=restore)
    routed = _settle_route_backups(destination, restore=restore)
    if routed is not None:
        ok = routed and parked is not False
    else:
        own = settle_single_overwrite_backup(destination, restore=restore)
        ok = bool(parked) if own is None else (own and parked is not False)
    if summary is not None and not restore:
        from .overwrite_outcome import pop_discard_warning

        warning = pop_discard_warning(destination)
        if warning is not None:
            summary["post_commit_warnings"] = list(summary.get("post_commit_warnings") or []) + [warning]
    return ok


def _settle_route_backups(destination: EndpointConfig, *, restore: bool) -> bool | None:
    """Settle the routed / strict-keyed ``route_backups``; ``None`` when there are none."""
    extra = dict(getattr(destination, "extra", None) or {})
    # Routed replace-mode runs rename aside each occupied route table
    # (``<t>__dfbak_<job>``) inside the write transaction. A failed post-write
    # proof restores every route table from its backup; a successful run drops
    # the backups. Recorded on ``route_backups`` by the stream.
    route_backups = dict(extra.get("route_backups") or {})
    if route_backups:
        ok = False
        try:
            from .adapters import resolve_connector_config
            from connectors.table_manager import (
                discard_route_backups,
                restore_route_backups,
            )

            cfg = resolve_connector_config(destination)
            if restore:
                restored = restore_route_backups(cfg, route_backups)
                ok = len(restored) == len(route_backups)
            else:
                discard_route_backups(cfg, route_backups)
                ok = True
        except Exception as exc:  # noqa: BLE001 - backup settle must not hide the transfer result
            logger.error(
                "Route-table backup %s failed for %s: %s",
                "restore" if restore else "discard",
                sorted(route_backups),
                exc,
                exc_info=exc,
            )
            ok = False
        finally:
            extra.pop("route_backups", None)
            destination.extra = extra
        return ok
    return None


def settle_single_overwrite_backup(destination: EndpointConfig, *, restore: bool) -> bool | None:
    """Settle the one object's ``overwrite_backup``; ``None`` when it has none.

    Touches nothing else: a multi-table stream restores its own cleared table
    with this, never another stream's backup.
    """
    extra = dict(getattr(destination, "extra", None) or {})
    backup = extra.get("overwrite_backup")
    engine_name = str(extra.get("overwrite_backup_engine") or "")
    if not backup or engine_name not in RESTORABLE_BACKUP_ENGINES:
        return None
    from .adapters import resolve_connector_config, resolve_dest_table
    from .connector_capabilities import resolve_driver_type

    ok = False
    try:
        db_type = resolve_driver_type(destination.format)
        cfg = resolve_connector_config(destination)
        table_name = resolve_dest_table(db_type, destination)
        if engine_name == ROW_COPY_BACKUP_ENGINE:
            from connectors.table_manager import (
                discard_generic_sql_overwrite,
                restore_generic_sql_overwrite,
            )

            schema = cfg.get("schema")
            if restore:
                restore_generic_sql_overwrite(
                    db_type, cfg, table_name, str(backup), schema
                )
            else:
                discard_generic_sql_overwrite(db_type, cfg, str(backup), schema)
        elif engine_name in SET_ASIDE_ENGINES:
            from connectors.overwrite_set_aside import discard_set_aside, restore_set_aside

            schema = cfg.get("schema")
            if restore:
                restore_set_aside(engine_name, cfg, table_name, str(backup), schema)
            else:
                discard_set_aside(engine_name, cfg, table_name, str(backup), schema)
        elif engine_name == "mongodb":
            from connectors.table_manager import (
                discard_mongodb_overwrite,
                restore_mongodb_overwrite,
            )

            if restore:
                restore_mongodb_overwrite(cfg, table_name, str(backup))
            else:
                discard_mongodb_overwrite(cfg, str(backup))
        elif restore:
            from connectors.table_manager import restore_mysql_overwrite

            restore_mysql_overwrite(cfg, table_name, str(backup))
        else:
            from connectors.table_manager import discard_mysql_overwrite

            discard_mysql_overwrite(cfg, str(backup))
        ok = True
        if restore:
            _void_checkpoint_after_restore()
    except Exception as exc:  # noqa: BLE001 - backup settle must not hide the transfer result
        logger.error(
            "Overwrite backup %s failed for %s: %s",
            "restore" if restore else "discard",
            backup,
            exc,
            exc_info=exc,
        )
        ok = False
        from .overwrite_outcome import record_settle_failure

        record_settle_failure(extra, engine=engine_name, table=str(destination.table or ""),
                              backup=str(backup), restore=restore, exc=exc)
    finally:
        extra.pop("overwrite_backup", None)
        extra.pop("overwrite_backup_engine", None)
        destination.extra = extra
    return ok


def _void_checkpoint_after_restore() -> None:
    """D285 M1: the restored backup removed every row this run wrote, so its checkpoint goes.

    A resume reads the checkpoint's row count as committed and skips that many
    source rows; after a restore none of them is in the destination.
    """
    from services.cancel_check import active_job_store

    bound = active_job_store()
    if bound is None:
        return
    try:
        from services.checkpoint_service import Checkpoint, CheckpointService

        CheckpointService(bound[0]).record_cancelled_progress(Checkpoint(job_id=str(bound[1])))
    except Exception:  # noqa: BLE001 - the restore stands; a resume of an overwrite restarts anyway
        logger.warning("checkpoint of job %s not voided after a restore", bound[1], exc_info=True)


#: ``destination.extra`` key: ``{table: {overwrite_backup, overwrite_backup_engine}}``
#: for the streams of a multi-table run that landed. Kept until the run's
#: outcome is known, so the multi-table undo (C4) can restore a table an
#: earlier stream overwrote when a later stream fails.
PARKED_BACKUPS_KEY = "stream_overwrite_backups"


def park_stream_overwrite_backup(destination: EndpointConfig) -> None:
    """Move the landed stream's overwrite backup under its own table."""
    from .adapters import resolve_dest_table
    from .connector_capabilities import resolve_driver_type

    extra = dict(getattr(destination, "extra", None) or {})
    backup = extra.pop("overwrite_backup", None)
    engine_name = extra.pop("overwrite_backup_engine", None)
    if backup:
        table = str(resolve_dest_table(resolve_driver_type(destination.format), destination) or "")
        parked = dict(extra.get(PARKED_BACKUPS_KEY) or {})
        parked[table] = {"overwrite_backup": backup, "overwrite_backup_engine": engine_name}
        extra[PARKED_BACKUPS_KEY] = parked
    destination.extra = extra


def settle_parked_overwrite_backups(
    destination: EndpointConfig, *, restore: bool, only_table: str | None = None
) -> bool | None:
    """Restore or discard parked stream backups, each on its own table.

    ``only_table`` settles that table's backup alone (the multi-table undo).
    Returns ``None`` when nothing was parked (for ``only_table``: for it).
    """
    import dataclasses

    from .overwrite_outcome import OUTCOME_KEY, add_outcome

    extra = dict(getattr(destination, "extra", None) or {})
    parked = dict(extra.get(PARKED_BACKUPS_KEY) or {})
    tables = [t for t in parked if only_table is None or t == only_table]
    if not tables:
        return None
    view_extra = {
        k: v for k, v in extra.items()
        if k not in {PARKED_BACKUPS_KEY, "route_backups", "overwrite_backup", "overwrite_backup_engine"}
    }
    ok = True
    for table in tables:
        pair = dict(parked.pop(table) or {})
        field = "collection" if getattr(destination, "collection", None) else "table"
        view = dataclasses.replace(destination, extra={**view_extra, **pair}, **{field: table})
        ok = bool(settle_single_overwrite_backup(view, restore=restore)) and ok
        # The view is a copy: its outcome goes back onto the endpoint (review round 3).
        add_outcome(extra, (view.extra or {}).get(OUTCOME_KEY))
    if parked:
        extra[PARKED_BACKUPS_KEY] = parked
    else:
        extra.pop(PARKED_BACKUPS_KEY, None)
    destination.extra = extra
    return ok
