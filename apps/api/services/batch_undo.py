"""Remove a failed batch from a destination this run found empty.

Writers commit each chunk before the job checksum runs. A failed checksum
used to leave those rows in place (40 of 50) while the job was marked failed.
Deleting by the capped ``written_ids`` list is not a rollback: the list is not
the batch. Truncating a table that already held rows would destroy them.

The only safe restore is the one the copy paths already use. When the
pre-write count was measured as zero, every row now in the table came from
this failed run, so clearing the table returns it to that empty state. CDC,
SCD2, and mirror are not batch loads and are left untouched. An occupied
destination is left untouched and the job says so.
"""

from __future__ import annotations

import logging
import re
import sqlite3
from contextlib import closing
from typing import Any

from services.dest_precount import PRECOUNT_KEY, count_dialect, precount_table
from services.sync_cursor import normalize_sync_mode

logger = logging.getLogger(__name__)

_HISTORY_MODES = frozenset({"cdc", "scd2", "mirror"})


def restore_route_watermark_after_undo(dest_summary: dict[str, Any]) -> str:
    """Roll the route watermark back when this run's batch was undone.

    ACC-05 advances the route watermark as each batch commits because the rows
    are durable at that moment. When verification later removes (or restores)
    exactly those rows, the watermark advance is no longer true — leaving it
    makes the next run skip every source row and report "nothing written"
    while the destination holds stale or no data (D110).

    The stream stamps ``watermark_restore_point = {cursor_key, watermark}``
    with the pre-run value the first time it advances the route watermark.
    A pre-run value of ``None`` means this route had never run: the cursor
    record is deleted so the next run is a true first run.

    Never raises — the undo must not hide the failure that triggered it.
    """
    removed = bool(dest_summary.get("partial_batch_removed"))
    restored = str(dest_summary.get("partial_batch_undo") or "") == "restored"
    if not (removed or restored):
        return ""
    restore = dest_summary.get("watermark_restore_point")
    if not isinstance(restore, dict):
        return ""
    cursor_key = str(restore.get("cursor_key") or "").strip()
    if not cursor_key:
        return ""
    prior = restore.get("watermark")
    try:
        from services.sync_cursor import clear_watermark, get_watermark, set_watermark

        advanced = get_watermark(cursor_key)
        if advanced in (None, "") and prior in (None, ""):
            return ""
        if prior in (None, ""):
            result = clear_watermark(cursor_key)
            if result.get("cleared"):
                return (
                    " The incremental watermark was rolled back to unset "
                    "because this run's batch was removed — the next run "
                    "re-reads the full source instead of skipping it."
                )
            return ""
        restored_meta: dict[str, object] = {
            "watermark_restore": "batch_undo",
            "job_id": str(dest_summary.get("job_id") or ""),
        }
        if "commit_horizon" in restore:
            # The removed rows were read under this run's commit-order bound;
            # put back the one the pre-run watermark was stored with, so the
            # next run looks for late commits from there again.
            restored_meta["commit_horizon"] = dict(restore.get("commit_horizon") or {})
        set_watermark(cursor_key, str(prior), metadata=restored_meta)
        return (
            " The incremental watermark was rolled back to its pre-run value "
            "because this run's batch was removed — the next run re-reads "
            "from that point instead of skipping source rows."
        )
    except Exception as exc:  # noqa: BLE001 — report, never hide the undo result
        logger.warning(
            "Watermark restore after batch undo failed for %s: %s",
            cursor_key,
            exc,
            exc_info=True,
        )
        return (
            " WARNING: this run's batch was removed but the incremental "
            "watermark could not be rolled back — clear the route cursor "
            "before re-running or the next run will skip source rows."
        )


def undo_failed_batch_if_dest_was_empty(
    *,
    destination: Any,
    dest_summary: dict[str, Any],
    sync_mode: str,
    job_id: str = "",
) -> str:
    """Clear a partial batch or record why it was kept. Never raises.

    Stamps ``partial_batch_undo`` and ``partial_batch_undo_note`` on the
    summary. A second call is a no-op.
    """
    if dest_summary.get("partial_batch_undo"):
        return str(dest_summary.get("partial_batch_undo_note") or "")
    try:
        decision, note = _decide(destination, dest_summary, sync_mode)
        if decision == "clear":
            note = _clear(destination, dest_summary)
            decision = "cleared" if dest_summary.get("partial_batch_removed") else "retained"
        elif decision == "restore":
            note = _restore_object_store_append(destination, dest_summary)
            if dest_summary.get("partial_batch_removed"):
                decision = "restored"
            else:
                decision = "retained"
        if decision == "retained":
            note = _account_retained_append(
                destination, dest_summary, sync_mode, note,
                job_id=str(job_id or dest_summary.get("job_id") or ""),
            )
        dest_summary["partial_batch_undo"] = decision
        if dest_summary.get("cleanup_unconfirmed"):
            from services.cleanup_reconciliation import remember_unconfirmed_cleanup

            remember_unconfirmed_cleanup(dest_summary)
        wm_note = restore_route_watermark_after_undo(dest_summary)
        if wm_note:
            note = f"{note}{wm_note}"
        dest_summary["partial_batch_undo_note"] = note
        return note
    except Exception as exc:  # noqa: BLE001 — undo must not hide the checksum failure
        logger.warning("Failed-batch undo did not run: %s", exc, exc_info=True)
        note = (
            "The failed batch was left in place because the undo could not run."
        )
        dest_summary["partial_batch_undo"] = "retained"
        dest_summary["partial_batch_undo_note"] = note
        return note


def _local_file_location(db_type: str, cfg: dict[str, Any]) -> dict[str, str] | None:
    """``{file, host}`` for a file-local engine (SQLite/DuckDB), else ``None``."""
    if db_type not in {"sqlite", "duckdb"}:
        return None
    try:
        import os
        import socket

        from connectors.sqlite_common import duckdb_unconfined_path, sqlite_file_path

        database = str(cfg.get("database") or "")
        dsn = str(cfg.get("connection_string") or "")
        path = (
            sqlite_file_path(database, dsn, str(cfg.get("host") or ""))
            if db_type == "sqlite"
            else duckdb_unconfined_path(database, dsn)
        )
        if not path or path == ":memory:":
            return None
        return {"file": os.path.abspath(path), "host": socket.gethostname()}
    except Exception:  # noqa: BLE001 — the note must not hide the failure
        return None


def keep_failed_validation_for_inspection(
    *,
    destination: Any,
    dest_summary: dict[str, Any],
    sync_mode: str,
) -> str:
    """Keep what a failed-validation overwrite wrote, and say where it is.

    QA round 12: a MySQL -> PostgreSQL copy that failed strict validation
    dropped the table it had just created, so the operator lost every row the
    run had landed and had nothing to inspect when the report could not name
    a differing cell. A validation failure is a verdict about the rows, not a
    write that broke half-way: the rows are complete and must stay where the
    operator can query them. The job still fails and is not verified.

    Only a full-refresh overwrite is kept: re-running it replaces the whole
    table, so keeping the unverified rows cannot leak into a later run. An
    append keeps the existing undo — its watermark and the next run's delta
    assume the failed batch is gone. Returns ``""`` when the regular undo
    should decide. ``DATAFLOW_DROP_ON_VALIDATION_FAILURE=1`` restores the
    previous drop-and-clear behaviour.
    """
    if dest_summary.get("partial_batch_undo"):
        return ""
    from services.brand_env import getenv_brand
    from services.sync_cursor import is_overwrite_sync

    if (getenv_brand("DROP_ON_VALIDATION_FAILURE", "0") or "0").strip().lower() in {
        "1", "true", "yes", "on",
    }:
        return ""
    if not is_overwrite_sync(sync_mode or dest_summary.get("sync_mode")):
        return ""
    if getattr(destination, "kind", "") != "database" or _object_store_family(destination):
        return ""
    decision, _ = _decide(destination, dest_summary, sync_mode)
    if decision != "clear":
        # Occupied or unmeasured destinations are already left in place.
        return ""
    from src.transfer.adapters import resolve_connector_config, resolve_dest_table
    from services.dialect_profiles import schema_from_cfg

    cfg = resolve_connector_config(destination)
    db_type = count_dialect(str(cfg.get("type") or getattr(destination, "format", "") or ""))
    table = str(
        dest_summary.get("table")
        or resolve_dest_table(db_type, destination, "dt_import")
        or ""
    ).strip()
    if not table:
        return ""
    schema = str(schema_from_cfg(db_type, cfg) or "")
    where = f"{schema}.{table}" if schema else table
    try:
        rows = precount_table(db_type, cfg, table)
    except Exception:  # noqa: BLE001 — the note must not hide the failure
        rows = None
    local = _local_file_location(db_type, cfg)
    dest_summary["partial_batch_undo"] = "retained_for_inspection"
    dest_summary["validation_failed_data_kept"] = {
        "table": where, "rows": rows, **(local or {}),
    }
    held = f" ({rows:,} row(s))" if isinstance(rows, int) else ""
    if local:
        # D276: a SQLite/DuckDB file lives on the disk of the process that
        # wrote it. Name the file and the host that counted the rows, so the
        # claim can be checked where it is true — another replica opening a
        # same-named relative path sees a different (empty) file.
        held += f" in {local['file']} on host {local['host']}"
    created = dest_summary.get("dest_table_existed_before") is False
    note = (
        f"Data kept at {where}{held} for inspection: "
        + ("the table this run created was not dropped" if created
           else "the rows this run wrote were not deleted")
        + ". They failed validation and are not verified — re-run the "
        "overwrite to replace them, or drop the table if it is not wanted."
    )
    dest_summary["partial_batch_undo_note"] = note
    return note


#: Stamped on the summary of a failed run whose rows stayed: the measured
#: number of rows it committed (destination COUNT(*) now minus before).
ROWS_COMMITTED_KEY = "rows_committed_before_failure"


def _account_retained_append(
    destination: Any, dest_summary: dict[str, Any], sync_mode: str, note: str,
    *, job_id: str = "",
) -> str:
    """State what a failed append left in an occupied table, and remember it.

    The writer's own tallies are per batch (the failing batch's partial count,
    the batches before it), so a failure named three different row counts and
    none was the table's. The destination is re-counted here: now minus before
    is what this run committed. A full-refresh append re-reads the whole
    source on its next run, so those rows would land twice; the continuity
    ledger is told, and refuses that next append until it is settled.
    """
    mode = normalize_sync_mode(sync_mode or dest_summary.get("sync_mode"), default="")
    if getattr(destination, "kind", "") != "database":
        return note
    # An unconfirmed cleanup already names the rows that may remain and the
    # reconciliation the next run must do. Replacing that sentence hides it.
    if dest_summary.get("cleanup_unconfirmed"):
        return note
    before = dest_summary.get(PRECOUNT_KEY)
    if not isinstance(before, int):
        before = (getattr(destination, "extra", None) or {}).get("dest_rows_before")
    if not isinstance(before, int):
        existed = dest_summary.get("dest_table_existed_before")
        if existed is None:
            existed = (getattr(destination, "extra", None) or {}).get("dest_table_existed_before")
        # REL-2: a table this run created held nothing before it; a run whose
        # undo could not remove its rows (a full disk) is counted too.
        before = 0 if existed is False else None
    appending_to_rows = mode == "full_refresh_append" and isinstance(before, int) and before > 0
    if not isinstance(before, int) or (before > 0 and not appending_to_rows):
        return note
    if before == 0 and (dest_summary.get("partial_batch_removed") or "resume_rows_before" in dest_summary):
        return note
    from src.transfer.adapters import resolve_connector_config, resolve_dest_table

    try:
        cfg = resolve_connector_config(destination)
        db_type = count_dialect(str(cfg.get("type") or getattr(destination, "format", "") or ""))
        table = str(
            dest_summary.get("table") or resolve_dest_table(db_type, destination, "dt_import") or ""
        ).strip()
        now = precount_table(db_type, cfg, table) if table else None
    except Exception:  # noqa: BLE001 - an unmeasured count keeps the note as it was
        if not appending_to_rows:
            return note
        raise
    if not isinstance(now, int) or now < before:
        return note
    committed = now - before
    dest_summary[ROWS_COMMITTED_KEY] = committed
    if committed == 0:
        return f"{note} No row of this run is in the table: it still holds {before:,} row(s)."
    recorded = False
    if appending_to_rows:
        from services.append_continuity import record_unfinished_append

        recorded = record_unfinished_append(
            destination,
            job_id=job_id,
            rows_before=before,
            rows_committed=committed,
        )
    settled = _failing_call_settled(dest_summary)
    out = (
        f"This run committed {committed:,} row(s) to '{table}' before it failed "
        f"(the table held {before:,} row(s) before and holds {now:,} now). "
        + (
            # D285: the failing call left nothing; these are earlier batches'.
            "They come from the batches before the failing one and were left in place."
            if settled else
            "They were left in place — deleting by a partial key list would not "
            "be a rollback."
        )
    )
    if recorded:
        out += (
            " The next append to this table is refused until that is settled, "
            "so those rows are not written a second time."
        )
    return f"{note} {out}" if settled else out


def _failing_call_settled(dest_summary: dict[str, Any]) -> bool:
    """D285: the writer undid its failing call, or that call never wrote."""
    return bool(
        dest_summary.get("failed_batch_rolled_back") or dest_summary.get("failed_batch_not_written")
    )


_NOT_WRITTEN_NOTE = (
    "The failing batch wrote nothing, so there was nothing of it to undo."
)


_ROLLED_BACK_NOTE = (
    "The failing batch was rolled back: the objects it replaced were put back "
    "and the ones it added were removed."
)


def _decide(
    destination: Any,
    dest_summary: dict[str, Any],
    sync_mode: str,
) -> tuple[str, str]:
    mode = normalize_sync_mode(sync_mode or dest_summary.get("sync_mode"), default="")
    if mode in _HISTORY_MODES or str(dest_summary.get("sync_mode") or "").lower() == "cdc":
        return (
            "retained",
            "CDC and history loads are not rolled back as a batch.",
        )
    store = _object_store_family(destination)
    if getattr(destination, "kind", "") != "database" and not store:
        return (
            "retained",
            "This destination is not a SQL table, so the failed batch was not deleted.",
        )
    if "resume_rows_before" in dest_summary:
        # D134 — a resumed pass: the job-level "before" is not what this pass
        # may undo. Rows an earlier pass committed stay, whatever the job's
        # first-pass precount says.
        held = dest_summary.get("resume_rows_before")
        if not isinstance(held, int):
            return (
                "retained",
                "The destination count when this job was resumed was not measured, "
                "so the failed resumed batch was left in place.",
            )
        if held > 0:
            return (
                "retained",
                f"The destination already held {held} row(s) when this job was "
                "resumed, including rows an earlier pass of this job committed. "
                "The failed resumed batch was left in place — deleting by a "
                "partial key list would not be a rollback.",
            )
    before = dest_summary.get(PRECOUNT_KEY)
    if not isinstance(before, int):
        # Worker-path failures reach this undo through the engine's job
        # summary, which need not carry the stream layer's precount — the
        # same measurement rides destination.extra.
        _eb = (getattr(destination, "extra", None) or {}).get("dest_rows_before")
        if isinstance(_eb, int):
            before = _eb
    if not isinstance(before, int):
        # X-35: the run created the table (existence stamp False) — a
        # nonexistent destination holds 0 rows by definition, so the missing
        # precount must not leave a 0-row table behind on a write failure.
        _existed = dest_summary.get("dest_table_existed_before")
        if _existed is None:
            _existed = (getattr(destination, "extra", None) or {}).get(
                "dest_table_existed_before"
            )
        if _existed is False:
            before = 0
    if not isinstance(before, int):
        return (
            "retained",
            "Pre-write destination count was not measured, so the failed batch "
            "was left in place.",
        )
    if before != 0 and dest_summary.get("all_rows_held_out"):
        # Every row was quarantined: no row of this run reached the table.
        return (
            "retained",
            f"No row of this run was written; the destination still holds the "
            f"{before} row(s) it held before.",
        )
    if before != 0 and dest_summary.get("failed_batch_rolled_back"):
        # D285: the writer put back what its failing call replaced and removed
        # what it added; the batches committed before it stay (D134).
        return ("retained", _ROLLED_BACK_NOTE)
    if before != 0 and dest_summary.get("failed_batch_not_written"):
        # D285: the writer refused the call before its first write.
        return ("retained", _NOT_WRITTEN_NOTE)
    if before != 0:
        if store and _mode_merges_append(mode):
            # An occupied object-store append rewrote the live object with
            # prior rows plus this batch. The rollback is restoring the
            # pre-append image the writer snapshotted, not deleting the
            # object (D116). The restore itself decides: no snapshot means
            # nothing safe to do and the batch is honestly retained.
            return ("restore", "")
        return (
            "retained",
            f"Destination already held {before} row(s) before this run. "
            "The failed batch was left in place — deleting by a partial key "
            "list would not be a rollback.",
        )
    return ("clear", "")


def note_dropped_empty_create(exc: BaseException, cfg: dict[str, Any], table: str, schema: Any) -> None:
    """Drop a table this attempt created when it is still empty.

    The count and the drop share one transaction. QuestDB is never dropped:
    its catalog probe cannot prove the table was absent before CREATE
    IF NOT EXISTS (D378). A pre-existing table is not passed here.
    """
    qualified = f"{schema}.{table}" if schema else str(table or "")
    if str(cfg.get("type") or "").lower() == "questdb":
        exc.leftover_created_table = qualified  # type: ignore[attr-defined]
        exc.dropped_created_table = ""  # type: ignore[attr-defined]
        return
    try:
        outcome = _drop_if_still_empty(cfg, table, schema)
    except Exception:
        outcome = "error"
    if outcome == "dropped":
        exc.dropped_created_table = qualified  # type: ignore[attr-defined]
        exc.leftover_created_table = ""  # type: ignore[attr-defined]
        return
    exc.leftover_created_table = qualified  # type: ignore[attr-defined]
    exc.dropped_created_table = ""  # type: ignore[attr-defined]


# A cancel must not sit behind a transaction that holds the table. Five
# seconds is long enough for an idle lock to clear and short enough that
# the worker is released (D378).
_DROP_LOCK_TIMEOUT = "5s"
_DROP_LOCK_TIMEOUT_MS = 5000


def _lock_for_empty_drop(kind: str, qualified: str) -> str:
    """Lock that blocks a concurrent insert until this transaction ends.

    MySQL ``LOCK TABLES`` is not one of those locks: ``COMMIT`` does not
    release it ([LOCK TABLES](https://dev.mysql.com/doc/refman/8.4/en/lock-tables.html)).
    The caller unlocks that session in a ``finally``, outside the transaction.
    """
    if kind in {"postgresql", "postgres"}:
        return f"LOCK TABLE {qualified} IN ACCESS EXCLUSIVE MODE"
    if kind in {"mysql", "mariadb"}:
        return f"LOCK TABLES {qualified} WRITE"
    if "oracle" in kind:
        return f"LOCK TABLE {qualified} IN EXCLUSIVE MODE"
    return ""


def _release_pooled_connection(conn: Any) -> None:
    """Roll the session back before the pool lends this connection out again."""
    try:
        conn.rollback()
    except Exception:
        logger.debug("pool connection reset failed", exc_info=True)


def _drop_if_still_empty(cfg: dict[str, Any], table: str, schema: Any) -> str:
    """``dropped`` when the table is empty under a lock, in one transaction.

    The count used to run without a lock. Another session could commit a row
    after the count and before the DROP, and that row was lost (D378).
    """
    import sqlalchemy as sa

    from connectors.generic_sql import _drop_table_sql, _engine, _qualified_table_ref

    engine = _engine(cfg)
    qualified = _qualified_table_ref(cfg, table, schema or None)
    kind = str(cfg.get("type") or "").lower()
    lock = _lock_for_empty_drop(kind, qualified)
    count_sql = f"SELECT COUNT(*) FROM {qualified}"
    if kind in {"sqlserver", "mssql", "azure_sql"}:
        count_sql = f"SELECT COUNT(*) FROM {qualified} WITH (TABLOCKX)"
    drop_sql = _drop_table_sql(engine, qualified, table)
    if kind in {"mysql", "mariadb"}:
        return _mysql_drop_if_still_empty(engine, lock, count_sql, drop_sql)
    with engine.connect() as conn:
        trans = conn.begin()
        try:
            if kind in {"postgresql", "postgres"}:
                conn.execute(sa.text(f"SET LOCAL lock_timeout = '{_DROP_LOCK_TIMEOUT}'"))
            if kind in {"sqlserver", "mssql", "azure_sql"}:
                conn.execute(sa.text(f"SET LOCK_TIMEOUT {_DROP_LOCK_TIMEOUT_MS}"))
            if lock:
                conn.execute(sa.text(lock))
            count = conn.execute(sa.text(count_sql)).scalar()  # nosec B608
            if int(count or 0) != 0:
                trans.rollback()
                trans = None
                return "not_empty"
            conn.execute(sa.text(drop_sql))
            trans.commit()
            trans = None
            return "dropped"
        except Exception:
            if trans is not None:
                trans.rollback()
            raise
        finally:
            if kind in {"sqlserver", "mssql", "azure_sql"}:
                # SET LOCK_TIMEOUT is session-scoped. Put the default back
                # before this connection is lent to the next checkout.
                try:
                    conn.exec_driver_sql("SET LOCK_TIMEOUT -1")
                except Exception:
                    logger.debug("LOCK_TIMEOUT reset failed", exc_info=True)
                    try:
                        conn.invalidate()
                    except Exception:
                        logger.debug("connection invalidate failed", exc_info=True)
            _release_pooled_connection(conn)


def _mysql_drop_if_still_empty(engine: Any, lock: str, count_sql: str, drop_sql: str) -> str:
    """Count and maybe drop, then ``UNLOCK TABLES`` on every path.

    ``LOCK TABLES`` implicitly commits and is not released by ``COMMIT`` or by
    returning the connection to the pool. A session that still holds it makes
    every other table on that connection raise 1100, and other sessions wait
    on the write lock until ``lock_wait_timeout`` (1205).
    """
    # AUTOCOMMIT so the unlock is its own statement, not a participant in
    # the transaction LOCK TABLES already committed. The session lock waits
    # are 5 seconds for this drop only: a cancel must not sit behind a long
    # transaction (D378). They go back to the session's own earlier values
    # before the pool lends the connection out: ``= DEFAULT`` is the GLOBAL
    # value (MySQL SET docs), a year for lock_wait_timeout, which undid the
    # bounded waits the session guards had set (R10).
    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
        locked = False
        timed = False
        try:
            before = conn.exec_driver_sql(
                "SELECT @@SESSION.lock_wait_timeout, @@SESSION.innodb_lock_wait_timeout"
            ).fetchone()
            conn.exec_driver_sql("SET SESSION lock_wait_timeout = 5")
            conn.exec_driver_sql("SET SESSION innodb_lock_wait_timeout = 5")
            timed = True
            if lock:
                conn.exec_driver_sql(lock)
                locked = True
            count = conn.exec_driver_sql(count_sql).scalar()  # nosec B608
            if int(count or 0) != 0:
                return "not_empty"
            conn.exec_driver_sql(drop_sql)
            return "dropped"
        finally:
            if locked:
                try:
                    conn.exec_driver_sql("UNLOCK TABLES")
                except Exception:
                    logger.debug("UNLOCK TABLES failed", exc_info=True)
                    try:
                        conn.invalidate()
                    except Exception:
                        logger.debug("connection invalidate failed", exc_info=True)
                    raise
            if timed:
                try:
                    conn.exec_driver_sql(
                        "SET SESSION lock_wait_timeout = %s", (int(before[0]),)
                    )
                    conn.exec_driver_sql(
                        "SET SESSION innodb_lock_wait_timeout = %s", (int(before[1]),)
                    )
                except Exception:
                    logger.debug("MySQL lock wait reset failed", exc_info=True)
                    try:
                        conn.invalidate()
                    except Exception:
                        logger.debug("connection invalidate failed", exc_info=True)
            _release_pooled_connection(conn)


def _drop_run_created(db_type: str, cfg: dict[str, Any], table: str, schema: Any) -> bool:
    """Drop an object the failed run created; ``False`` = no drop support.

    A Weaviate overwrite keeps the class (``drop_table`` has no Weaviate
    branch), so a class a failed strict run created kept the objects Weaviate
    had accepted (D285/D293). The run created it: removing it, and the
    embedding fingerprint the run stamped for it, restores the destination.
    """
    if db_type == "weaviate":
        from services.copy_weaviate_common import weaviate_class, weaviate_delete_class
        from services.vector_fingerprint import delete_weaviate_fingerprint

        weaviate_delete_class(cfg, table)
        delete_weaviate_fingerprint(cfg, weaviate_class(table, cfg))
        return True
    from connectors.table_manager import drop_table

    return bool(drop_table(db_type, cfg, table, schema=schema))


def _mode_merges_append(mode: str) -> bool:
    """True when a single-chunk write could have merged into the live object."""
    try:
        from connectors.object_store_incremental import incremental_merge_strategy

        return incremental_merge_strategy(mode or "", total_chunks=1) is not None
    except Exception:  # noqa: BLE001 — unknown mode must not block undo
        return False


# Phrases that name a missing table without a numeric code. "invalid object
# name" is not here: SQL Server 208 is accepted only beside that phrase.
_MISSING_OBJECT_PHRASES = (
    "undefined table",
    "unknown table",
    "no such table",
    "base table or view not found",
)
_MISSING_SQLSTATES = frozenset({"42P01", "42S02"})


def _missing_object_error(exc: BaseException) -> bool:
    """True when the driver says this table is already gone, not unreachable.

    PostgreSQL is ``pgcode`` / ``sqlstate`` 42P01 (42S02 is the same fact on
    ODBC). MySQL is ``args[0] == 1146``. SQL Server text counts only as
    ``Msg 208`` or ``(208)`` next to ``Invalid object name``. A 1146 or 208
    that appears in a host, a port, or a duration is not a missing table.
    Snowflake ``does not exist or not authorized`` is not a confirmed drop.
    """
    seen: set[int] = set()

    def _one(err: BaseException) -> bool:
        if id(err) in seen:
            return False
        seen.add(id(err))
        code = str(
            getattr(err, "pgcode", "") or getattr(err, "sqlstate", "") or ""
        ).upper()
        if code in _MISSING_SQLSTATES:
            return True
        args = getattr(err, "args", ()) or ()
        head = args[0] if args else None
        if isinstance(head, str) and head.upper() in _MISSING_SQLSTATES:
            return True
        # bool is an int. A driver code is a real int.
        if type(head) is int and head == 1146:
            return True
        text = str(err)
        low = text.lower()
        sqlserver_text = "invalid object name" in low and (
            "(208)" in text or re.search(r"\bmsg\s+208\b", low) is not None
        )
        sqlserver_code = type(head) is int and head == 208 and "invalid object name" in low
        if sqlserver_text or sqlserver_code:
            return True
        # A role, database, schema, or user that does not exist is not a
        # dropped table. That check comes before "object … does not exist":
        # a role named object_owner contains the word object. "or not
        # authorized" means the object may exist and this login cannot see it.
        names_other = any(word in low for word in ("database", "role", "schema", "user"))
        if "not authorized" not in low and not names_other:
            if any(phrase in low for phrase in _MISSING_OBJECT_PHRASES):
                return True
            if "object" in low and "does not exist" in low:
                return True
            if ("doesn't exist" in low or "does not exist" in low) and "table" in low:
                return True
        orig = getattr(err, "orig", None)
        if isinstance(orig, BaseException) and orig is not err:
            return _one(orig)
        return False

    return _one(exc)


def _rows_that_may_remain(dest_summary: dict[str, Any]) -> int | None:
    for key in ("rows_written", "records_written", "written_rows"):
        raw = dest_summary.get(key)
        if isinstance(raw, bool):
            continue
        try:
            if raw is not None and str(raw).strip() != "":
                return max(0, int(raw))
        except (TypeError, ValueError):
            continue
    return None


def _unconfirmed_cleanup_note(dest_summary: dict[str, Any], *, cause: str) -> str:
    """The main table's drop was not confirmed. Do not rewind yet.

    The route cursor keeps its position and gains a reconciliation marker.
    The next incremental run reads the live destination before the source:
    absent or empty rewinds, the expected count keeps the position, and any
    other count refuses (DW-D463, BR-40, BR-20).
    """
    dest_summary["partial_batch_removed"] = False
    dest_summary["cleanup_unconfirmed"] = True
    dest_summary["needs_reconciliation"] = True
    dest_summary["cleanup_unconfirmed_cause"] = cause
    count = _rows_that_may_remain(dest_summary)
    if count is None:
        remain = "The rows this run wrote may remain."
    else:
        remain = f"{count:,} row(s) may remain."
        dest_summary["rows_may_remain"] = count
    return (
        "Cleanup could not drop the created table because "
        f"{cause}. {remain} The incremental watermark was not rolled back. "
        "The next run checks this destination before reading the source."
    )


def _clear(destination: Any, dest_summary: dict[str, Any]) -> str:
    from src.transfer.adapters import resolve_connector_config, resolve_dest_table

    cfg = resolve_connector_config(destination)
    db_type = count_dialect(str(cfg.get("type") or getattr(destination, "format", "") or ""))
    table = str(
        dest_summary.get("table")
        or dest_summary.get("collection")
        or resolve_dest_table(db_type, destination, "dt_import")
        or ""
    ).strip()
    if not table:
        return "The failed batch was left in place because the destination table was not named."
    from services.dialect_profiles import schema_from_cfg

    schema = schema_from_cfg(db_type, cfg)
    store = _object_store_kind(db_type)
    if store in {"s3", "gcs", "adls"}:
        return _clear_object_store(
            dest_summary, store, cfg, schema=schema, table_name=table
        )
    # A router partitioned the batch into per-route tables. Rolling back only
    # ``dest_summary["table"]`` (the last write's table) would clear one route
    # and leave the rest half-written — the failed batch spans every route
    # table (RT-1).
    route_tables = [
        str(info.get("table") or "")
        for info in (dest_summary.get("routes") or {}).values()
        if isinstance(info, dict) and info.get("table")
    ]
    tables = route_tables or [table]
    # Byte-identical undo distinguishes two "empty before" shapes: the run
    # created the table (drop it — the destination had no table) or the table
    # existed empty (delete rows — its DDL must stay).
    drop_created = (
        dest_summary.get("dest_table_existed_before") is False
        # The stamp also rides destination.extra: worker-path failures reach
        # this undo through the engine's job summary, which does not carry
        # every stream-layer key.
        or (getattr(destination, "extra", None) or {}).get(
            "dest_table_existed_before"
        )
        is False
    )
    data_tables = list(tables)
    dlq_tables: list[str] = []
    if drop_created:
        # FAIL_JOB litters the {table}_df_quarantine DLQ beside the dest
        # table (D1). The DLQ is litter, not the data: a connection error
        # while dropping it must not keep the cursor after the main table
        # is confirmed gone (DW-D463).
        from services.dest_quarantine import dlq_table_name

        dlq_tables = [dlq_table_name(_t) for _t in data_tables]
    removed_any = False
    remaining_after: list[int] = []
    dropped_all = False
    unconfirmed_cause = ""

    def _classify_drop(name: str) -> tuple[str, str]:
        """``(dropped|unconfirmed|present, cause)`` for one created table.

        The cause belongs to this table. A quarantine drop must not replace
        the main table's cause.
        """
        try:
            dropped = _drop_run_created(db_type, cfg, name, schema)
        except Exception as drop_exc:  # noqa: BLE001
            if _missing_object_error(drop_exc):
                return "dropped", ""
            logger.warning("drop of %s could not be confirmed: %s", name, drop_exc)
            return "unconfirmed", "the destination could not be read after the write"
        if dropped:
            # A driver that returned from DROP is not proof the table is gone.
            # Confirm before the job says the destination is byte-identical.
            try:
                left = precount_table(db_type, cfg, name)
            except Exception as probe_exc:  # noqa: BLE001
                if _missing_object_error(probe_exc):
                    return "dropped", ""
                logger.warning("drop of %s was not confirmed: %s", name, probe_exc)
                return "unconfirmed", "the destination could not be read after the drop"
            if left is None:
                return "unconfirmed", "the destination could not be read after the drop"
            if left == 0:
                return "dropped", ""
            return "present", ""
        try:
            still = precount_table(db_type, cfg, name)
        except Exception as probe_exc:  # noqa: BLE001
            if _missing_object_error(probe_exc):
                return "dropped", ""
            logger.warning("count of %s could not be confirmed: %s", name, probe_exc)
            return "unconfirmed", "the destination could not be read after the write"
        if still is None:
            return (
                "unconfirmed",
                "this destination did not drop the table and the row count "
                "could not be taken",
            )
        if still == 0:
            return "dropped", ""
        return "present", ""

    if drop_created:
        outcomes: dict[str, str] = {}
        main_cause = ""
        for name in data_tables:
            state, why = _classify_drop(name)
            outcomes[name] = state
            if state == "unconfirmed" and not main_cause:
                main_cause = why
        quarantine_drop: list[dict[str, str]] = []
        for litter in dlq_tables:
            state, why = _classify_drop(litter)
            quarantine_drop.append({"table": litter, "result": state, "cause": why})
        if quarantine_drop:
            dest_summary["quarantine_drop"] = quarantine_drop
        unconfirmed_cause = main_cause
        if outcomes and all(state == "dropped" for state in outcomes.values()):
            dest_summary["partial_batch_removed"] = True
            dest_summary["partial_batch_rows_after_undo"] = 0
            refused = 0
            try:
                refused = int(dest_summary.get("rejected_rows") or 0)
            except (TypeError, ValueError):
                refused = 0
            held = ""
            if refused:
                held = (
                    f" {refused:,} row(s) were refused and are listed on the job; "
                    "the rows that had landed were dropped with the table."
                )
            return (
                "The destination had no such table before this run. The table "
                "this run created was dropped, so the destination is "
                "byte-identical to before."
                + held
            )
        if any(state == "unconfirmed" for state in outcomes.values()):
            return _unconfirmed_cleanup_note(dest_summary, cause=unconfirmed_cause)
        tables = [name for name in data_tables if outcomes.get(name) == "present"]
        dropped_all = False
    for _t in tables:
        # A table the run never reached CREATE on is already gone — a DELETE
        # against it only raises a missing-object error. Probe first: 0 means
        # missing or empty, and None means the count could not be taken.
        _probe: int | None
        try:
            _probe = precount_table(db_type, cfg, _t)
        except Exception as _probe_exc:  # noqa: BLE001
            if not _missing_object_error(_probe_exc):
                raise
            _probe = 0
        # An unknown count is not proof the table is empty, but this run
        # found the destination empty before it wrote. Deleting every row is
        # still a true rollback. Mark the cleanup unconfirmed only when that
        # DELETE fails or the count after it is unknown (BigQuery's client
        # path counts, then deletes).
        if _probe == 0:
            removed = True
            remaining_after.append(0)
            continue
        try:
            removed = _delete_all_rows(
                db_type,
                cfg,
                schema=schema,
                table_name=_t,
                job_id=str(dest_summary.get("job_id") or ""),
            )
        except Exception as del_exc:  # noqa: BLE001
            if _missing_object_error(del_exc):
                removed = True
                remaining_after.append(0)
                continue
            logger.warning("delete of %s could not be confirmed: %s", _t, del_exc)
            return _unconfirmed_cleanup_note(
                dest_summary,
                cause="the destination could not be read after the drop",
            )
        removed_any = removed_any or removed
        after_delete = precount_table(db_type, cfg, _t)
        if after_delete is None:
            return _unconfirmed_cleanup_note(
                dest_summary,
                cause="the row count could not be taken after the delete",
            )
        remaining_after.append(after_delete)
    removed = removed_any
    after = max(remaining_after) if remaining_after else 0
    dest_summary["partial_batch_rows_after_undo"] = after
    if after == 0 and (removed or dropped_all):
        dest_summary["partial_batch_removed"] = True
        if dropped_all:
            refused = 0
            try:
                refused = int(dest_summary.get("rejected_rows") or 0)
            except (TypeError, ValueError):
                refused = 0
            # A partial write (some rows landed, some were refused) is dropped
            # with the table this run created. Say so: the operator must not
            # have to infer that the one good row disappeared.
            held = ""
            if refused:
                held = (
                    f" {refused:,} row(s) were refused and are listed on the job; "
                    "the rows that had landed were dropped with the table."
                )
            return (
                "The destination had no such table before this run. The table "
                "this run created was dropped, so the destination is "
                "byte-identical to before."
                + held
            )
        return (
            "The destination was empty before this run. The partial batch was "
            "removed, so the table is empty again."
        )
    if after == 0:
        dest_summary["partial_batch_removed"] = True
        return "The destination was empty before this run and is still empty."
    # Rows are still there, or the delete did not remove them. The next
    # incremental append must not treat this route as a clean first run.
    return _unconfirmed_cleanup_note(
        dest_summary,
        cause="the partial batch could not be removed",
    )


def _object_store_family(destination: Any) -> str:
    from services.dest_precount import _object_store_kind

    fmt = str(getattr(destination, "format", "") or "")
    kind = _object_store_kind(fmt)
    return kind if kind in {"s3", "gcs", "adls"} else ""


def _object_store_kind(db_type: str) -> str:
    from services.dest_precount import _object_store_kind as family

    return family(db_type)


def _restore_object_store_append(
    destination: Any, dest_summary: dict[str, Any]
) -> str:
    """Restore the pre-append object image the writer snapshotted (D116).

    The append merged prior rows plus this batch into the live object; the
    rollback PUTs the pre-run bytes back over the live key and removes the
    snapshot. No snapshot (an older writer, a multi-chunk append, or an
    overwrite) means nothing provably safe to restore — the failed batch is
    left in place and the note says so. Never raises.
    """
    from src.transfer.adapters import resolve_connector_config, resolve_dest_table

    try:
        cfg = resolve_connector_config(destination)
        db_type = count_dialect(
            str(cfg.get("type") or getattr(destination, "format", "") or "")
        )
        store = _object_store_kind(db_type)
        if store not in {"s3", "gcs", "adls"}:
            return "The failed batch was left in place."
        table = str(
            dest_summary.get("table")
            or dest_summary.get("collection")
            or resolve_dest_table(db_type, destination, "dt_import")
            or ""
        ).strip()
        if not table:
            return (
                "The failed batch was left in place because the destination "
                "object was not named."
            )
        from services.dialect_profiles import schema_from_cfg

        schema = schema_from_cfg(db_type, cfg)
        bucket = str(cfg.get("database") or schema or "").strip()
        if not bucket:
            return "The failed batch was left in place (no bucket configured)."

        from connectors.object_store_common import (
            normalize_object_base_key,
            object_append_backup_key,
            object_staging_key,
        )
        from connectors.object_store_leftover import (
            _delete_object_key,
            _put_object_key,
        )
        from services.object_streaming import open_object_store_binary

        base = normalize_object_base_key(
            table, schema, str(cfg.get("file_format") or "")
        )
        backup = object_append_backup_key(base)
        opened = open_object_store_binary(store, cfg, bucket, backup)
        if opened is False:
            return (
                f"Destination object {base} already held rows before this "
                "run and no pre-append image was stored for it, so the "
                "failed batch was left in place — a retry would duplicate "
                "it. Re-run as overwrite or remove the appended rows "
                "before retrying."
            )
        if opened is None:
            return (
                f"Could not read the pre-append image for {base}, so the "
                "failed batch was left in place rather than guess a restore."
            )
        stream, closer = opened
        try:
            body = stream.read()
        finally:
            if closer is not None:
                try:
                    closer()
                except Exception:
                    pass
        if not isinstance(body, (bytes, bytearray)) or not bytes(body).strip():
            return (
                f"The pre-append image for {base} is empty, so the failed "
                "batch was left in place rather than replace it."
            )
        _put_object_key(
            store, cfg, bucket, base, bytes(body), "application/octet-stream"
        )
        for stale in (backup, object_staging_key(base)):
            try:
                _delete_object_key(store, cfg, bucket, stale)
            except Exception:  # noqa: BLE001 — leftover cleanup is best-effort
                logger.debug(
                    "append-backup cleanup skipped for %s", stale, exc_info=True
                )
        before = dest_summary.get(PRECOUNT_KEY)
        dest_summary["partial_batch_removed"] = True
        if isinstance(before, int):
            dest_summary["partial_batch_rows_after_undo"] = before
        return (
            f"The failed append was removed: {base} was restored to its "
            "pre-run content from the snapshot this run stored before "
            "merging, so a retry appends this batch exactly once."
        )
    except Exception as exc:  # noqa: BLE001 — undo must not hide the failure
        logger.warning(
            "Object-store append restore did not run: %s", exc, exc_info=True
        )
        return (
            "The failed batch was left in place because the pre-append "
            f"restore could not run ({exc})."
        )


def _clear_object_store(
    dest_summary: dict[str, Any],
    kind: str,
    cfg: dict[str, Any],
    *,
    schema: str,
    table_name: str,
) -> str:
    """Delete the object this run created when the bucket key was absent before.

    A blank CSV counts as zero rows and a JSONL of ``{}`` counts as rows.
    Either way the key is the partial batch. Saying the destination is still
    empty while the object remains is a false proof (R3-C1).
    """
    from connectors.object_store_common import normalize_object_base_key
    from connectors.object_store_leftover import _delete_object_key
    from services.dest_precount import observed_object_export_keys

    bucket = str(cfg.get("database") or "").strip()
    prefix = schema or str(cfg.get("schema") or "")
    base = normalize_object_base_key(table_name, prefix, str(cfg.get("file_format") or ""))
    # Presence is the listing, not the Gate-8 read set. That set invents
    # ``[base]`` when the parts prefix is empty so a GET is attempted, and
    # undo used to report that invented key as a file still in the bucket.
    present = observed_object_export_keys(kind, cfg, bucket, table_name)
    keys = list(present or [])
    if present is not None and base not in keys:
        keys.append(base)
    deleted = False
    error = ""
    for obj_key in keys:
        try:
            _delete_object_key(kind, cfg, bucket, obj_key)
            deleted = True
        except Exception as exc:  # noqa: BLE001 — a missing key is not presence
            error = str(exc)
    after_keys = observed_object_export_keys(kind, cfg, bucket, table_name)
    dest_summary["partial_batch_rows_after_undo"] = (
        None if after_keys is None else len(after_keys)
    )
    if after_keys == []:
        dest_summary["partial_batch_removed"] = True
        if present == []:
            return (
                "The destination object was absent before this run and is still absent."
            )
        return (
            "The destination object was absent before this run. "
            "The partial object was removed."
        )
    if after_keys:
        return (
            "The destination was empty before this run, but the partial object "
            f"could not be removed ({base}). The failed file is still in the bucket."
            + (f" {error}" if error else "")
        )
    # Listing failed. A delete that returned is a confirmed removal: keep the
    # cursor and the next run would skip rows that are gone (DW-D463). A
    # delete that did not return is unconfirmed and waits for the next read.
    if deleted and not error:
        # The rewind runs after this note, and it adds the watermark sentence.
        # Saying it here as well claimed a rollback that had not happened yet.
        dest_summary["partial_batch_removed"] = True
        return (
            "The partial object was deleted, but the bucket could not be listed "
            "afterwards, so this run does not claim the bucket is empty."
        )
    return _unconfirmed_cleanup_note(
        dest_summary,
        cause="the bucket could not be listed after the write",
    )


def _delete_all_rows(
    db_type: str,
    cfg: dict[str, Any],
    *,
    schema: str,
    table_name: str,
    job_id: str = "",
) -> bool:
    from connectors.sql_identifiers import quote_table_ref

    if db_type == "sqlite":
        from connectors.sqlite_common import sqlite_file_path

        database = sqlite_file_path(
            str(cfg.get("database") or ""),
            str(cfg.get("connection_string") or ""),
            str(cfg.get("host") or ""),
        )
        if not database:
            return False
        ref = quote_table_ref(table_name, dialect="sqlite")
        with closing(sqlite3.connect(database)) as conn:
            conn.execute(f"DELETE FROM {ref}")  # nosec B608
            conn.commit()
        return True

    if db_type == "postgresql":
        from connectors.postgresql_conn import get_connection

        ref = quote_table_ref(table_name, schema or "public", dialect="postgresql")
        conn = get_connection(
            host=str(cfg.get("host") or ""),
            port=int(cfg.get("port") or 5432),
            database=str(cfg.get("database") or ""),
            username=str(cfg.get("username") or ""),
            password=str(cfg.get("password") or ""),
            connection_string=str(cfg.get("connection_string") or ""),
            ssl=bool(cfg.get("ssl", False)),
        )
        try:
            with conn.cursor() as cur:
                cur.execute(f"DELETE FROM {ref}")  # nosec B608
            from services.file_manifest import forget_job

            forget_job(
                conn,
                dialect="postgresql",
                schema=schema or "public",
                job_id=job_id,
            )
            conn.commit()
        finally:
            conn.close()
        return True

    if db_type == "mysql":
        from connectors.mysql_conn import get_connection

        ref = quote_table_ref(table_name, dialect="mysql")
        conn = get_connection(
            host=str(cfg.get("host") or ""),
            port=int(cfg.get("port") or 3306),
            database=str(cfg.get("database") or ""),
            username=str(cfg.get("username") or ""),
            password=str(cfg.get("password") or ""),
            connection_string=str(cfg.get("connection_string") or ""),
            ssl=bool(cfg.get("ssl", False)),
        )
        try:
            with conn.cursor() as cur:
                cur.execute(f"DELETE FROM {ref}")  # nosec B608
            conn.commit()
        finally:
            conn.close()
        return True

    if db_type in {"mongodb", "mongo"}:
        from pymongo import MongoClient
        from connectors.mongodb_common import guarded_mongo_client

        from src.transfer.adapters import mongodb_connection_string

        database = str(cfg.get("database") or "")
        if not database:
            return False
        client: MongoClient = guarded_mongo_client(
            mongodb_connection_string(cfg),
            workspace_id=str(cfg.get("workspace_id") or ""),
            serverSelectionTimeoutMS=5000,
        )
        try:
            client[database][table_name].delete_many({})
        finally:
            client.close()
        return True

    if db_type == "bigquery":
        from connectors.bigquery_conn import get_client
        from services.copy_bigquery_common import bigquery_table_ref
        from services.dest_precount import _bigquery_run_job

        project = str(cfg.get("database") or cfg.get("project_id") or "")
        dataset = str(schema or cfg.get("schema") or cfg.get("dataset") or "")
        if not project or not dataset:
            return False
        client = get_client(
            project_id=project,
            credentials_path=str(cfg.get("connection_string") or ""),
            service_account=str(cfg.get("service_account") or ""),
            host=str(cfg.get("host") or ""),
            port=int(cfg.get("port") or 0),
        )
        ref = bigquery_table_ref(project, dataset, table_name)
        _bigquery_run_job(client, f"DELETE FROM {ref} WHERE TRUE")  # nosec B608
        return True

    from services.dialect_profiles import warehouse_sql_quote_dialect
    from services.dest_precount import warehouse_sql_engine, warehouse_sql_table_ref

    dialect = warehouse_sql_quote_dialect(db_type)
    if dialect not in {"sqlserver", "oracle"}:
        # SQLAlchemy-writer dialects (DuckDB, Trino, RisingWave, Databricks…)
        # fell through to "left in place" with no cleanup attempted — a
        # failed batch on them silently stayed landed (G-1i-R1 / X-18).
        from src.transfer.connector_capabilities import resolve_driver_type

        raw_type = str(cfg.get("type") or db_type)
        if resolve_driver_type(raw_type) != "generic_sql":
            return False
        dialect = db_type
    import sqlalchemy as sa

    ref = warehouse_sql_table_ref(dialect, cfg, schema, table_name)
    with warehouse_sql_engine(db_type, cfg) as engine:
        with engine.begin() as conn:
            conn.execute(sa.text(f"DELETE FROM {ref}"))  # nosec B608
    return True
