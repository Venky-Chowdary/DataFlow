"""MySQL bulk writer — batched INSERT with checkpoint callbacks."""

from __future__ import annotations

import logging
import re
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from services import reflection_cache
from services.error_handling import TransferCancelled  # noqa: E402
from services.decision_kernel import materialize_dest_ddl
from services.reversibility_enforce import scan_pass

from connectors.destination_naming import column_key
from connectors.mysql_conn import get_connection
from connectors.column_widen_restore import (
    bind_restore_cursor,
    settle_widen_restore,
    widen_restore_pending,
    writer_restore_guard,
)
from connectors.schema_drift import widen_existing_columns_native
from connectors.batch_salvage import salvage_in_order
from connectors.contract_salvage import SALVAGE_POLICIES, salvage_policy
from connectors.sql_temporal import (
    extract_column_from_sql_error,
    is_sql_data_error,
)
from connectors.write_resilience import (
    build_write_batch_key,
    close_quietly,
    ensure_raw_write_ledger,
    is_connection_lost,
    is_public_proxy_host,
    mark_raw_chunk_committed,
    raw_chunk_rows_written,
    reconnect_backoff_seconds,
    should_retry_connection_lost,
    write_chunk_size,
)
from connectors.writer_common import (
    DF_LSN_COL,
    _coerced_null_row_count,
    _rejected_row_count,
    early_array_strategy_gate,
    flush_normalized_child_batches,
    filter_stale_lsn_rows,
    bind_sql_mapped_rows_with_quarantine,
    quote_sql_identifier,
    resolve_conflict_targets,
    resolve_target_columns,
    reject_on_strict_policy,
    sanitize_identifier,
    transform_error_policy,
)
from connectors.writer_common import (
    WriteResult as _WriteResult,
)
from connectors.writer_common import widen_skip_key_columns, writer_meta_with_source_rows
from services.brand import PRODUCT_NAME

logger = logging.getLogger(__name__)

def _mysql_full_width_key_columns(
    cursor: Any,
    *,
    table_name: str,
    table_q: str,
    conflict_cols: list[str],
) -> None:
    """Make an existing table's LOB key columns indexable on their full value.

    The rule lives in :func:`services.upsert_identity.mysql_full_width_key_plan`
    — the same one Validate discloses (D101) — so the ALTER run here is the one
    the operator approved. A key that cannot be enforced on its full value
    refuses with the reason. Never a prefix (CR-D126).
    """
    from services.upsert_identity import mysql_full_width_key_plan

    def _query(sql: str, params: Any) -> list[tuple]:
        cursor.execute(sql, tuple(params) if params else None)
        return list(cursor.fetchall())

    modify, refusal = mysql_full_width_key_plan(
        _query, table_name=table_name, table_q=table_q, key_columns=conflict_cols
    )
    if refusal:
        raise ValueError(refusal)
    if not modify:
        return
    cursor.execute(f"ALTER TABLE {table_q} {', '.join(modify)}")
    logger.info(
        "MySQL upsert key on %s made full-width for a unique key: %s",
        table_name, modify,
    )


@dataclass
class WriteResult(_WriteResult):
    driver: str = "pymysql"


def _execute_mysql_create(cursor: Any, sql: str, table_name: str) -> None:
    """CREATE, translating error 3750 into the plan-time primary-key finding."""
    try:
        cursor.execute(sql)
    except Exception as exc:
        from services.dest_require_primary_key import mysql_create_primary_key_message

        message = mysql_create_primary_key_message(exc, table=table_name)
        if message:
            raise ValueError(message) from exc
        raise


def mysql_type(inferred: str) -> str:
    raw = materialize_dest_ddl("mysql", inferred)
    # MySQL 1064: bare VARCHAR/CHAR/BINARY need a width. LOGICAL_STRING is TEXT.
    # Do not invent VARCHAR(255) — that is a different uniqueness/prefix rule.
    compact = "".join((raw or "").split()).upper()
    if compact in {"VARCHAR", "CHAR", "VARBINARY", "BINARY"}:
        return materialize_dest_ddl("mysql", "string")
    return raw


def _fetch_mysql_column_types(
    cursor: Any,
    table_name: str,
    identity: str = "",
    required_columns: list[str] | None = None,
) -> dict[str, str]:
    """Return physical ``COLUMN_TYPE`` for an existing table (empty if missing).

    Cached per table when ``identity`` is supplied. This runs once per write
    chunk, so on a large load it was thousands of identical
    ``INFORMATION_SCHEMA.COLUMNS`` scans describing a table that only changes
    when the drift path below alters it — and that path invalidates.

    An empty result is never cached. Empty means "table missing or not
    readable", which is precisely the answer that goes stale the moment the
    ``CREATE TABLE IF NOT EXISTS`` above succeeds.

    ``required_columns`` are the mapped targets whose absence would *refuse*
    the write. The cache is only coherent with DDL this process ran, so an
    operator who recreated or altered the destination between runs would be
    told "physical DDL missing for mapped column(s) …" about a column that is
    there — an unactionable error against a stale answer. A cached answer that
    fails to cover them is therefore re-read from the catalog before it can
    block anything.
    """

    def _load() -> dict[str, str]:
        try:
            cursor.execute(
                "SELECT COLUMN_NAME, COLUMN_TYPE FROM INFORMATION_SCHEMA.COLUMNS "
                "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s",
                (table_name,),
            )
            return {str(name): str(ctype or "") for name, ctype in cursor.fetchall()}
        except Exception:
            return {}

    if not identity:
        return _load()

    cached = reflection_cache.peek_by_identity(identity, "", table_name, "mysql_col_types")
    if cached and _covers_columns(dict(cached), required_columns):
        return dict(cached)
    if cached:
        reflection_cache.invalidate_by_identity(identity, "", table_name)
    fresh = _load()
    if fresh:
        reflection_cache.put_by_identity(identity, "", table_name, "mysql_col_types", fresh)
    return fresh


def _covers_columns(physical: dict[str, str], columns: list[str] | None) -> bool:
    """True when every requested column has a physical type (any case)."""
    for col in columns or []:
        name = str(col)
        if not (
            physical.get(name) or physical.get(name.lower()) or physical.get(name.upper())
        ):
            return False
    return True


def _apply_physical_temporal_types(
    target_cols: list[str],
    target_types: list[str],
    physical: dict[str, str],
) -> list[str]:
    """Prefer live MySQL column types for temporal coercion.

    Mapping/schema may label a TIMESTAMP source as TEXT after cell serialize, while
    the destination column is DATETIME — without this, ISO ``…T…Z`` literals hit
    MySQL 1292 Incorrect datetime value.
    """
    from connectors.sql_temporal import is_temporal_ddl, sql_base_type

    if not physical:
        return target_types
    out = list(target_types)
    for i, col in enumerate(target_cols):
        phys = physical.get(col) or physical.get(col.lower()) or physical.get(col.upper())
        if not phys:
            continue
        base = sql_base_type(phys)
        if is_temporal_ddl(base) or base in {
            "DATETIME", "TIMESTAMP", "DATE", "TIME", "YEAR",
        }:
            out[i] = phys
    return out


def _to_mysql_value(value: Any, source_type: str) -> Any:
    """Normalize transform-engine values to forms pymysql/MySQL can bind."""
    from connectors.sql_bind import normalize_sql_bind_value
    from services.value_serializer import is_missing_sentinel

    if is_missing_sentinel(value):
        return value
    return normalize_sql_bind_value(value, source_type, engine="mysql")


def _mysql_apply_sparse_upsert(
    cursor: Any,
    *,
    table_q: str,
    target_cols: list[str],
    conflict_columns: list[str],
    sparse_rows: list[tuple],
    rejected_details: list[dict[str, Any]] | None = None,
    policy: str = "quarantine",
) -> tuple[int, int, list[tuple]]:
    """Per-row upsert that omits DF_MISSING columns (never SET col=NULL for absent)."""
    from connectors.writer_common import resolve_conflict_targets, run_sparse_cdc_upsert

    conflict = resolve_conflict_targets(conflict_columns, target_cols, strict=True)
    if not conflict:
        raise ValueError("sparse MySQL upsert requires conflict_columns")
    select_sql = ", ".join(quote_sql_identifier(c, "`") for c in target_cols)
    where_sql = " AND ".join(
        f"{quote_sql_identifier(c, '`')}=%s" for c in conflict
    )

    def fetch_existing(pk_vals: list[Any]) -> tuple | None:
        cursor.execute(
            f"SELECT {select_sql} FROM {table_q} WHERE {where_sql}",  # nosec B608
            pk_vals,
        )
        return cursor.fetchone()

    def update_non_pk(non_pk: dict[str, Any], pk_vals: list[Any]) -> int:
        from services.mirror_engine import upsert_set_columns

        set_cols = upsert_set_columns(list(non_pk.keys()), [])
        if not set_cols:
            return 0
        set_sql = ", ".join(
            f"{quote_sql_identifier(c, '`')}=%s" for c in set_cols
        )
        cursor.execute(
            f"UPDATE {table_q} SET {set_sql} WHERE {where_sql}",  # nosec B608
            [non_pk[c] for c in set_cols] + pk_vals,
        )
        return int(cursor.rowcount or 0)

    def insert_present(present: dict[str, Any]) -> None:
        from services.mirror_engine import upsert_insert_columns

        cols = upsert_insert_columns(list(present.keys()))
        if not cols:
            return
        col_sql = ", ".join(quote_sql_identifier(c, "`") for c in cols)
        ph = ", ".join(["%s"] * len(cols))
        cursor.execute(
            f"INSERT INTO {table_q} ({col_sql}) VALUES ({ph})",  # nosec B608
            [present[c] for c in cols],
        )

    return run_sparse_cdc_upsert(
        target_cols=target_cols,
        conflict_columns=conflict,
        sparse_rows=sparse_rows,
        fetch_existing_row=fetch_existing,
        update_non_pk=update_non_pk,
        insert_present=insert_present,
        rejected_details=rejected_details,
        policy=policy,
    )

def _open_mysql(
    *,
    host: str,
    port: int,
    database: str,
    username: str,
    password: str,
    connection_string: str,
    ssl: bool,
    purpose: str = "write",
):
    conn = get_connection(
        host=host,
        port=port,
        database=database,
        username=username,
        password=password,
        connection_string=connection_string,
        ssl=ssl,
        purpose=purpose,
    )
    conn.autocommit = False
    return conn


def _mysql_insert_sql(
    *,
    table_q: str,
    target_cols: list[str],
    write_mode: str,
    conflict_columns: list[str] | None,
    allow_equal_lsn: bool = False,
) -> str:
    """INSERT / ON DUPLICATE KEY SQL for the current mapped column list."""
    placeholders = ", ".join(["%s"] * len(target_cols))
    col_names = ", ".join(quote_sql_identifier(c, "`") for c in target_cols)
    if write_mode == "upsert" and conflict_columns:
        conflict = [c for c in conflict_columns if c in target_cols]
        if conflict:
            from services.mirror_engine import upsert_set_columns

            update_cols = upsert_set_columns(target_cols, conflict)
            if update_cols:
                if DF_LSN_COL in target_cols:
                    from connectors.writer_common import mysql_lsn_values_newer_sql

                    newer = mysql_lsn_values_newer_sql(
                        DF_LSN_COL,
                        quote="`",
                        allow_equal_lsn=allow_equal_lsn,
                    )
                    updates = ", ".join(
                        f"{quote_sql_identifier(c, '`')}=IF({newer}, VALUES({quote_sql_identifier(c, '`')}), {quote_sql_identifier(c, '`')})"
                        for c in update_cols
                    )
                else:
                    updates = ", ".join(
                        f"{quote_sql_identifier(c, '`')}=VALUES({quote_sql_identifier(c, '`')})"
                        for c in update_cols
                    )
                return (
                    f"INSERT INTO {table_q} ({col_names}) VALUES ({placeholders}) "  # nosec B608
                    f"ON DUPLICATE KEY UPDATE {updates}"
                )
            return (
                f"INSERT IGNORE INTO {table_q} ({col_names}) VALUES ({placeholders})"
            )
    return f"INSERT INTO {table_q} ({col_names}) VALUES ({placeholders})"  # nosec B608


@dataclass
class _MysqlMaterializedBatch:
    mapped_rows: list[tuple]
    sparse_rows: list[tuple]
    transform_errors: list[str]
    rejected_details: list
    target_types: list[str]
    rows_for_checksum: list[tuple]
    source_row_count: int = 0


def _mysql_resolve_carriers(
    *,
    target_cols: list[str],
    dest_types: dict[str, str],
    logical_types: list[str],
    allow_logical_fallback: bool = True,
) -> list[str]:
    target_types: list[str] = []
    for i, c in enumerate(target_cols):
        carrier = str(dest_types.get(c) or "").strip()
        if not carrier and allow_logical_fallback:
            carrier = str(logical_types[i] if i < len(logical_types) else "").strip()
        target_types.append(mysql_type(carrier) if carrier else "")
    return target_types


def _mysql_map_kwargs(
    *,
    headers: list[str],
    data_rows: list,
    mappings: list,
    target_cols: list[str],
    column_types: dict[str, str] | None,
    dest_types: dict[str, str],
    policy: Any,
    destination_pk_columns: list[str] | None,
    destination_column_nullability: Any,
    empty_cells_as_null: bool,
    records: list[dict[str, Any]] | None,
    source_spool: Any,
    extra: dict[str, Any] | None,
    materialize_batch: int | None,
) -> dict[str, Any]:
    return {
        "headers": headers,
        "data_rows": data_rows,
        "mappings": mappings,
        "target_cols": target_cols,
        "column_types": column_types,
        "dest_types": dest_types,
        "error_policy": policy,
        "preserve_case": True,
        "dest_kind": "mysql",
        "destination_pk_columns": list(destination_pk_columns or []) or None,
        "destination_column_nullability": destination_column_nullability,
        "empty_cells_as_null": bool(empty_cells_as_null),
        "records": records,
        "source_spool": source_spool,
        "extra": extra,
        "batch_size": materialize_batch,
    }


def _mysql_finish_mapped_bundle(
    bundle: Any,
    *,
    target_cols: list[str],
    dest_types: dict[str, str],
    logical_types: list[str],
    policy: Any,
    conflict_columns: list[str] | None,
    write_mode: str,
    mappings: list,
    allow_logical_fallback: bool = True,
    target_types: list[str] | None = None,
    bind: bool = True,
) -> Any:
    """Quarantine + in-bundle dedupe + optional bind. Peak RAM is this bundle."""
    from connectors.sql_write_materialize import finish_sql_mapped_bundle
    from connectors.writer_common import (
        combined_mapped_rows_for_checksum,
        materialize_missing_as_null_for_dense_write,
    )

    if target_types is None:
        target_types = _mysql_resolve_carriers(
            target_cols=target_cols,
            dest_types=dest_types,
            logical_types=logical_types,
            allow_logical_fallback=allow_logical_fallback,
        )
    finished = finish_sql_mapped_bundle(
        bundle,
        target_cols=target_cols,
        target_types=target_types,
        policy=policy,
        dialect_label="MySQL",
        dest_db="mysql",
        mappings=mappings,
        write_mode=write_mode,
        conflict_columns=conflict_columns,
    )
    if bind:
        finished.dense_rows = bind_sql_mapped_rows_with_quarantine(
            finished.dense_rows,
            target_cols,
            target_types,
            finished.rejected_details,
            policy,
            engine="mysql",
            dialect_label="MySQL",
            mappings=mappings,
            row_numbers=finished.dense_row_numbers or None,
        )
        finished.sparse_rows = bind_sql_mapped_rows_with_quarantine(
            finished.sparse_rows,
            target_cols,
            target_types,
            finished.rejected_details,
            policy,
            engine="mysql",
            dialect_label="MySQL",
            mappings=mappings,
            row_numbers=finished.sparse_row_numbers or None,
        )
        finished.dense_rows = materialize_missing_as_null_for_dense_write(
            finished.dense_rows
        )
        finished.checksum_rows = combined_mapped_rows_for_checksum(
            finished.dense_rows, finished.sparse_rows
        )
    finished.target_types = list(target_types)
    return finished


def iter_mysql_finished_bundles(
    *,
    headers: list[str],
    data_rows: list,
    mappings: list,
    target_cols: list[str],
    column_types: dict[str, str] | None,
    dest_types: dict[str, str],
    logical_types: list[str],
    policy: Any,
    conflict_columns: list[str] | None,
    write_mode: str,
    destination_pk_columns: list[str] | None = None,
    destination_column_nullability: Any = None,
    allow_logical_fallback: bool = True,
    empty_cells_as_null: bool = False,
    records: list[dict[str, Any]] | None = None,
    source_spool: Any = None,
    extra: dict[str, Any] | None = None,
    materialize_batch: int | None = None,
    target_types: list[str] | None = None,
    bind: bool = True,
) -> Any:
    from connectors.sql_write_materialize import iter_finished_sql_bundles

    def _finish(bundle):
        return _mysql_finish_mapped_bundle(
            bundle,
            target_cols=target_cols,
            dest_types=dest_types,
            logical_types=logical_types,
            policy=policy,
            conflict_columns=conflict_columns,
            write_mode=write_mode,
            mappings=mappings,
            allow_logical_fallback=allow_logical_fallback,
            target_types=target_types,
            bind=bind,
        )

    yield from iter_finished_sql_bundles(
        finish=_finish,
        **_mysql_map_kwargs(
            headers=headers,
            data_rows=data_rows,
            mappings=mappings,
            target_cols=target_cols,
            column_types=column_types,
            dest_types=dest_types,
            policy=policy,
            destination_pk_columns=destination_pk_columns,
            destination_column_nullability=destination_column_nullability,
            empty_cells_as_null=empty_cells_as_null,
            records=records,
            source_spool=source_spool,
            extra=extra,
            materialize_batch=materialize_batch,
        ),
    )


@scan_pass  # its rows are mapped again by the write: checked here, counted there (review 5, H-1)
def _mysql_scan_finished_bundles(**kwargs: Any) -> Any:
    from connectors.sql_write_materialize import SqlWriteAccumulator

    acc = SqlWriteAccumulator(
        target_cols=kwargs["target_cols"],
        dest_db_type="mysql",
        dest_types=kwargs.get("dest_types") if isinstance(kwargs.get("dest_types"), dict) else {},
        dialect_label="MySQL",
    )
    source_row_count = 0
    target_types: list[str] = []
    for finished in iter_mysql_finished_bundles(**kwargs):
        acc.note_rejects(finished.rejected_details, finished.transform_errors)
        source_row_count = finished.source_row_count
        target_types = finished.target_types
        del finished
    acc.stop_writing()
    if not target_types and kwargs.get("target_cols"):
        # DATA-6: no bundle (an empty source) left the carriers unresolved and
        # the CREATE rendered ``()`` — MySQL 1064 on an emptied-source mirror.
        target_types = _mysql_resolve_carriers(
            target_cols=list(kwargs["target_cols"]),
            dest_types=kwargs.get("dest_types") if isinstance(kwargs.get("dest_types"), dict) else {},
            logical_types=list(kwargs.get("logical_types") or []),
            allow_logical_fallback=bool(kwargs.get("allow_logical_fallback", True)),
        )
    return acc, source_row_count, target_types


def _mysql_materialize_mapped_batch(
    *,
    headers: list[str],
    data_rows: list,
    mappings: list,
    target_cols: list[str],
    column_types: dict[str, str] | None,
    dest_types: dict[str, str],
    logical_types: list[str],
    policy: Any,
    conflict_columns: list[str] | None,
    write_mode: str,
    destination_pk_columns: list[str] | None = None,
    destination_column_nullability: Any = None,
    allow_logical_fallback: bool = True,
    empty_cells_as_null: bool = False,
    records: list[dict[str, Any]] | None = None,
    source_spool: Any = None,
    extra: dict[str, Any] | None = None,
    materialize_batch: int | None = None,
) -> _MysqlMaterializedBatch:
    """Map + quarantine against ``dest_types`` (call again after live DDL overlay).

    STRUCT flatten/explode streams through ``SourceRowSpool``. Each bundle is
    finished independently then concatenated for the retain contract. The write
    loop must call :func:`iter_mysql_finished_bundles` instead of this helper.
    Bind is deferred so live DDL overlay can stamp physical carriers first.
    """
    mapped_rows: list[tuple] = []
    sparse_rows: list[tuple] = []
    transform_errors: list[str] = []
    rejected_details: list = []
    rows_for_checksum: list[tuple] = []
    source_row_count = 0
    target_types = _mysql_resolve_carriers(
        target_cols=target_cols,
        dest_types=dest_types,
        logical_types=logical_types,
        allow_logical_fallback=allow_logical_fallback,
    )
    for finished in iter_mysql_finished_bundles(
        headers=headers,
        data_rows=data_rows,
        mappings=mappings,
        target_cols=target_cols,
        column_types=column_types,
        dest_types=dest_types,
        logical_types=logical_types,
        policy=policy,
        conflict_columns=conflict_columns,
        write_mode=write_mode,
        destination_pk_columns=destination_pk_columns,
        destination_column_nullability=destination_column_nullability,
        allow_logical_fallback=allow_logical_fallback,
        empty_cells_as_null=empty_cells_as_null,
        records=records,
        source_spool=source_spool,
        extra=extra,
        materialize_batch=materialize_batch,
        target_types=target_types,
        bind=False,
    ):
        mapped_rows.extend(finished.dense_rows)
        sparse_rows.extend(finished.sparse_rows)
        rows_for_checksum.extend(finished.checksum_rows)
        transform_errors.extend(finished.transform_errors)
        rejected_details.extend(finished.rejected_details)
        source_row_count = finished.source_row_count
        target_types = finished.target_types
        del finished
    return _MysqlMaterializedBatch(
        mapped_rows=mapped_rows,
        sparse_rows=sparse_rows,
        transform_errors=list(transform_errors or []),
        rejected_details=rejected_details,
        target_types=target_types,
        rows_for_checksum=rows_for_checksum,
        source_row_count=source_row_count,
    )


def _plan_declares_primary_key(plan: Any) -> bool:
    if plan is None:
        return False
    if getattr(plan, "primary_key", None):
        return True
    return any(
        str(c).strip().upper().startswith("PRIMARY KEY")
        for c in (getattr(plan, "table_constraints", None) or [])
    )


def _settle_forced_primary_key(
    cursor: Any,
    plan: Any,
    *,
    replan: Any,
    approved: bool,
    kwargs: dict[str, Any],
) -> tuple[Any, str]:
    """The CREATE's key on a server that forces a PRIMARY KEY (D396 / D377).

    Owner decision: when the server forces a key (``sql_require_primary_key``
    / ``innodb_force_primary_key``) and the planned CREATE declares none, the
    source's own key is carried on every write mode (unless the operator's
    append policy says keys repeat); a keyless source gets Datawrap's
    surrogate ``_dw_row_id`` only when Validate disclosed it and the operator
    approved that DDL. Otherwise nothing is added and the server's refusal
    stands (Validate already blocked it). Returns ``(plan, surrogate_sql)``.
    """
    if _plan_declares_primary_key(plan):
        return plan, ""
    from services.dest_require_primary_key import (
        SURROGATE_KEY_COLUMN,
        server_forces_primary_key_on,
        surrogate_key_column_sql,
    )

    forced, version = server_forces_primary_key_on(cursor)
    if not forced:
        return plan, ""
    from services.duplicate_policy import current_duplicates_allowed

    if not current_duplicates_allowed():
        try:
            keyed = replan()
        except Exception as exc:  # noqa: BLE001 — keep the plan Validate judged
            logger.warning("forced-key re-plan failed: %s", exc)
            keyed = None
        if _plan_declares_primary_key(keyed):
            return keyed, ""
    if not approved:
        return plan, ""
    column_sql = surrogate_key_column_sql(version)
    kwargs["_datawrap_added_columns"] = [{
        "name": SURROGATE_KEY_COLUMN,
        "ddl": column_sql,
        "reason": "the destination forces a PRIMARY KEY and the source has none",
        "excluded_from_parity": True,
    }]
    return plan, column_sql


_SPLIT_SAFE_ENGINES = frozenset({"INNODB"})
_ENGINE_CLAUSE = re.compile(r"\)\s*ENGINE\s*=\s*([A-Za-z0-9_]+)", re.I)


def _split_salvage_safe(cur: Any, table_name: str, cache: dict[str, bool] | None = None) -> bool:
    """True when a failed multi-row INSERT into ``table_name`` leaves nothing behind.

    Only a transactional engine (InnoDB) rolls a failed statement back whole;
    MyISAM / Aria / MEMORY keep the rows before the bad one. Read through the
    session's own view (``SHOW CREATE TABLE``), so a temporary table shadowing
    the permanent one is what is judged — and any temporary table counts as not
    safe. Unknown → False. ``cache`` holds the answer per table for one
    ``write_mapped_rows`` call (a later call probes again).
    """
    if cache is not None and table_name in cache:
        return cache[table_name]
    safe = False
    try:
        cur.execute("SHOW CREATE TABLE `" + str(table_name).replace("`", "``") + "`")
        row = cur.fetchone()
        if isinstance(row, dict):
            ddl = str(row.get("Create Table") or "")
        else:
            ddl = str(row[1]) if row and len(row) > 1 else ""
        engine = _ENGINE_CLAUSE.search(ddl)
        safe = (
            "CREATE TEMPORARY TABLE" not in ddl.upper()
            and engine is not None
            and engine.group(1).upper() in _SPLIT_SAFE_ENGINES
        )
    except Exception:  # noqa: BLE001 - an unknown engine salvages row by row
        logger.debug("table engine probe failed", exc_info=True)
        safe = False
    if cache is not None:
        cache[table_name] = safe
    return safe


@writer_restore_guard
def write_mapped_rows(
    *,
    host: str,
    port: int,
    database: str,
    username: str,
    password: str,
    schema: str,
    connection_string: str,
    ssl: bool,
    table_name: str,
    headers: list[str],
    data_rows: list[list[str]],
    mappings: list[dict],
    column_types: dict[str, str],
    on_checkpoint: Callable[[int, int, int], None] | None = None,
    create_table: bool = True,
    error_policy: str | None = None,
    write_mode: str = "insert",
    conflict_columns: list[str] | None = None,
    backfill_new_fields: bool = False,
    **_kwargs: Any,
) -> WriteResult:
    del schema
    from connectors.writer_common import resolve_writer_backfill

    backfill_new_fields = resolve_writer_backfill(
        backfill_new_fields=backfill_new_fields,
        mappings=mappings,
        schema_policy=_kwargs.get("schema_policy"),
    )
    # X-31: normalize/hybrid contract gate must block before the parent
    # INSERT — a bad child_table_spec must never half-write on the
    # schedule path (interactive preflight already blocked it).
    _array_gate = early_array_strategy_gate(headers=headers, mappings=mappings)
    if _array_gate:
        return WriteResult(
            ok=False, rows_written=0, table_name=table_name,
            target_schema=database, checksum="", chunks_completed=0,
            error=_array_gate,
        )
    try:
        import pymysql
    except ImportError:
        pymysql = None
    if pymysql is None:
        from connectors.driver_guard import require_driver, stub_writes_allowed
        from connectors.stub_writer import simulate_stub_write

        if not stub_writes_allowed():
            return WriteResult(
                ok=False, rows_written=0, table_name=table_name, target_schema=database,
                checksum="", chunks_completed=0,
                error=require_driver("pymysql"),
                driver="none",
            )
        rows, checksum, chunks = simulate_stub_write(
            data_rows=data_rows, table_name=table_name, target_schema=database,
            on_checkpoint=on_checkpoint,
        )
        return WriteResult(
            ok=True, rows_written=rows, table_name=table_name, target_schema=database,
            checksum=checksum, chunks_completed=chunks, driver="stub",
        )

    from connectors.sql_write_materialize import (
        SqlWriteAccumulator,
        dest_types_signature,
        ensure_sql_source_spool,
        sample_sql_source_values,
        sql_source_from_writer,
    )

    _sql_src = sql_source_from_writer(
        _kwargs,
        _kwargs.get("dest_extra") if isinstance(_kwargs.get("dest_extra"), dict) else {},
    )
    batch_samples = sample_sql_source_values(
        headers, data_rows, mappings, records=_sql_src["records"]
    )
    target_cols, logical_types = resolve_target_columns(
        mappings,
        column_types,
        preserve_case=True,
        sample_values_by_source=batch_samples,
        table_exists=False if create_table else None,
        dest_db="mysql",
    )
    if not target_cols:
        return WriteResult(
            ok=False, rows_written=0, table_name=table_name, target_schema=database,
            checksum="", chunks_completed=0, error="No column mappings",
        )

    from connectors.writer_common import omit_generated_always_columns

    target_cols, logical_types, _, _ = omit_generated_always_columns(
        target_cols, logical_types, []
    )
    if not target_cols:
        return WriteResult(
            ok=False, rows_written=0, table_name=table_name, target_schema=database,
            checksum="", chunks_completed=0,
            error="All mapped columns are GENERATED ALWAYS — nothing to insert",
        )

    if conflict_columns:
        try:
            conflict_columns = resolve_conflict_targets(
                conflict_columns, target_cols, strict=True
            )
        except ValueError as exc:
            return WriteResult(
                ok=False,
                rows_written=0,
                table_name=table_name,
                target_schema=database,
                checksum="",
                chunks_completed=0,
                error=str(exc),
            )

    table_name = sanitize_identifier(table_name, preserve_case=True)
    # Prefer Studio-probed live DDL over Map stamps (BOOLEAN→VARCHAR invent cliff).
    from connectors.writer_common import resolve_studio_or_map_dest_types

    live_dest = _kwargs.get("destination_column_types")
    dest_types, studio_err = resolve_studio_or_map_dest_types(
        target_cols,
        mappings,
        column_types,
        logical_types=logical_types,
        studio_types=live_dest if isinstance(live_dest, dict) else None,
        product="MySQL",
        dest_db="mysql",
    )
    policy = transform_error_policy(error_policy)
    extra = _kwargs.get("dest_extra") if isinstance(_kwargs.get("dest_extra"), dict) else {}
    spool, close_spool = ensure_sql_source_spool(
        headers=headers,
        data_rows=data_rows,
        records=_sql_src["records"],
        mappings=mappings,
        extra=extra,
        source_spool=_sql_src.get("source_spool"),
        spill_max=_sql_src.get("source_spill_max"),
    )

    def _cleanup_spool() -> None:
        nonlocal close_spool
        if not close_spool:
            return
        close_spool = False
        try:
            spool.close()
        except Exception:
            logger.debug("sql source spool close skipped", exc_info=True)

    transform_errors: list[str] = []
    rejected_details: list = []
    target_types = _mysql_resolve_carriers(
        target_cols=target_cols,
        dest_types=dest_types if isinstance(dest_types, dict) else {},
        logical_types=logical_types,
        allow_logical_fallback=True,
    )
    rejected_rows = 0
    coerced_null_rows = 0
    source_row_count = int(getattr(spool, "row_count", 0) or 0)
    scanned_dest_sig: tuple[str, ...] | None = None
    write_acc = SqlWriteAccumulator(
        target_cols=target_cols,
        dest_db_type="mysql",
        dest_types=dest_types if isinstance(dest_types, dict) else {},
        dialect_label="MySQL",
    )
    _mysql_finish_kwargs = dict(
        headers=headers,
        data_rows=data_rows,
        mappings=mappings,
        target_cols=target_cols,
        column_types=column_types,
        dest_types=dest_types,
        logical_types=logical_types,
        policy=policy,
        conflict_columns=conflict_columns,
        write_mode=write_mode,
        destination_pk_columns=list(conflict_columns or []) or None,
        destination_column_nullability=_kwargs.get("destination_column_nullability"),
        allow_logical_fallback=True,
        empty_cells_as_null=bool(_kwargs.get("empty_cells_as_null")),
        records=None,
        source_spool=spool,
        extra=extra,
        materialize_batch=_sql_src["materialize_batch"],
        bind=True,
    )
    deferred_map_abort: str | None = None
    if not studio_err and policy == "fail":
        scan_acc, source_row_count, target_types = _mysql_scan_finished_bundles(
            **_mysql_finish_kwargs
        )
        rejected_details = list(scan_acc.rejected_details)
        transform_errors = list(scan_acc.transform_errors)
        scanned_dest_sig = dest_types_signature(
            dest_types if isinstance(dest_types, dict) else {}, target_cols
        )
        rejected_rows = _rejected_row_count(
            data_rows,
            [],
            rejected_details,
            policy,
            source_row_count=source_row_count or None,
        )
        coerced_null_rows = _coerced_null_row_count(rejected_details, policy)
        _map_abort = scan_acc.abort_error(policy)
        # Live carriers are not final while backfill may still widen them in
        # setup: a value that overflows today's DECIMAL(8,2) fits the
        # DECIMAL(12,2) the source grew to, and the widen runs before any row.
        if _map_abort and backfill_new_fields:
            deferred_map_abort = _map_abort
            _map_abort = None
        if _map_abort:
            _cleanup_spool()
            return WriteResult(
                ok=False,
                rows_written=0,
                table_name=table_name,
                target_schema=database,
                checksum="",
                chunks_completed=0,
                error=_map_abort
                or f"Transform errors: {'; '.join(transform_errors[:3])}",
                rejected_rows=rejected_rows,
                rejected_details=rejected_details,
                warnings=transform_errors,
            )

    chunk_size = write_chunk_size(host, connection_string=connection_string)
    total = source_row_count
    chunks = max(1, (total + chunk_size - 1) // chunk_size) if total else 0
    written = 0
    chunks_completed = 0
    child_flush_error: str | None = None
    table_q = quote_sql_identifier(table_name, "`")
    insert_sql = _mysql_insert_sql(
        table_q=table_q,
        target_cols=target_cols,
        write_mode=write_mode,
        conflict_columns=conflict_columns,
        allow_equal_lsn=bool(_kwargs.get("allow_equal_lsn")),
    )

    proxy_dest = is_public_proxy_host(host) or is_public_proxy_host(connection_string)
    from connectors.mysql_load_data import (
        mysql_load_data_eligible,
        mysql_load_data_session_ready,
        try_mysql_load_data_local,
    )

    use_load_data, load_data_skip_reason = mysql_load_data_eligible(
        write_mode=write_mode,
        conflict_columns=conflict_columns,
        target_cols=target_cols,
        target_types=target_types,
        proxy=proxy_dest,
    )
    load_session_ok = False
    load_data_chunks = 0
    load_data_fallbacks = 0
    if load_data_skip_reason:
        logger.info("MySQL LOAD DATA not eligible: %s", load_data_skip_reason)
    job_id = str(_kwargs.get("job_id") or "").strip()
    write_batch_key = str(_kwargs.get("write_batch_key") or "").strip() or build_write_batch_key(
        table_name=table_name,
        file_batch_idx=_kwargs.get("file_batch_idx"),
    )
    # Ledger dedupes insert retries. Upserts already converge on conflict keys —
    # skipping a ledgered upsert would suppress a legitimate value update.
    use_ledger = bool(job_id) and not (
        write_mode == "upsert" and conflict_columns
    )
    conn = None
    # Probed before CREATE so fail-closed overlay can distinguish create-new.
    table_existed = False
    additive_refuse: str | None = None

    # CREATE/ALTER opens with purpose="setup" (short lock wait) so contended
    # metadata locks fail fast. After setup we reconnect with purpose="write"
    # for the proxy-friendly INSERT budget. DROP uses purpose="ddl" in
    # table_manager separately.
    def _reconnect(*, purpose: str = "write"):
        nonlocal conn, cur, load_session_ok
        close_quietly(conn)
        conn = _open_mysql(
            host=host, port=port, database=database,
            username=username, password=password,
            connection_string=connection_string, ssl=ssl,
            purpose=purpose,
        )
        cur = conn.cursor()
        load_session_ok = False
        if use_load_data and purpose in {"write", "bulk"}:
            ready, why = mysql_load_data_session_ready(cur, conn)
            load_session_ok = ready
            if not ready:
                logger.info("MySQL LOAD DATA not used this session: %s", why)

    _identity = reflection_cache.dsn_identity(
        driver="mysql",
        host=host,
        port=port,
        database=database,
        username=username,
        connection_string=connection_string,
    )

    def _run_setup(cursor) -> None:
        nonlocal target_types, dest_types, additive_refuse
        nonlocal transform_errors, rejected_details
        instant_fraction_guard: list[tuple[str, str, str]] = []
        nonlocal insert_sql
        nonlocal scanned_dest_sig, source_row_count, rejected_rows, coerced_null_rows
        nonlocal deferred_map_abort
        if use_ledger:
            ensure_raw_write_ledger(cursor, dialect="mysql")
        if create_table:
            from services.identity_carry import dbapi_percent_fetchall
            from services.schema_fidelity import (
                create_key_inputs,
                empty_unsupported_report,
                plan_covers_unique,
                render_create_column_defs,
                resolve_create_fidelity_plan,
                settle_create_new_on_destination,
            )

            fidelity_plan = None
            try:
                fidelity_plan = resolve_create_fidelity_plan(
                    source_schema_catalog=_kwargs.get("source_schema_catalog"),
                    mappings=mappings,
                    target_columns=target_cols,
                    target_types=target_types,
                    dest_dialect="mysql",
                    table_already_exists=bool(table_existed),
                    dest_table=table_name,
                    dest_schema="",
                    **create_key_inputs(write_mode=write_mode, conflict_columns=conflict_columns, carry_source_keys=bool(_kwargs.get("carry_source_keys"))),
                )
            except Exception as exc:  # noqa: BLE001 — planner failure is types-only + certificate
                logger.warning(
                    "MySQL schema fidelity plan failed (types-only CREATE): %s",
                    exc,
                )
                fidelity_plan = None
                _kwargs["_schema_fidelity_report"] = empty_unsupported_report(
                    source_dialect="",
                    dest_dialect="mysql",
                    reason=(
                        f"Schema fidelity planner raised ({type(exc).__name__}); "
                        "create-new emitted column types only."
                    ),
                ).to_dict()
            surrogate_sql = ""
            if not table_existed:
                fidelity_plan, surrogate_sql = _settle_forced_primary_key(
                    cursor,
                    fidelity_plan,
                    replan=lambda: resolve_create_fidelity_plan(
                        source_schema_catalog=_kwargs.get("source_schema_catalog"),
                        mappings=mappings,
                        target_columns=target_cols,
                        target_types=target_types,
                        dest_dialect="mysql",
                        table_already_exists=False,
                        dest_table=table_name,
                        dest_schema="",
                        **create_key_inputs(
                            write_mode=write_mode, conflict_columns=conflict_columns,
                            carry_source_keys=True,
                        ),
                    ),
                    approved=bool(_kwargs.get("upsert_ddl_approved")),
                    kwargs=_kwargs,
                )
            if fidelity_plan is not None:
                if fidelity_plan.column_renames and fidelity_plan.dest_columns:
                    target_cols[:] = list(fidelity_plan.dest_columns)
                    insert_sql = _mysql_insert_sql(
                        table_q=table_q,
                        target_cols=target_cols,
                        write_mode=write_mode,
                        conflict_columns=conflict_columns,
                        allow_equal_lsn=bool(_kwargs.get("allow_equal_lsn")),
                    )
                col_defs = render_create_column_defs(
                    columns=target_cols,
                    types=target_types,
                    plan=(None if table_existed else fidelity_plan),
                    dialect="mysql",
                )
                if not table_existed:
                    from services.overwrite_keep import append_kept_column_sql

                    col_defs = append_kept_column_sql(
                        col_defs,
                        list(_kwargs.get("preserve_columns") or []),
                        dialect="mysql",
                        existing=list(target_cols),
                    )
                if (
                    write_mode == "upsert"
                    and conflict_columns
                    and not table_existed
                    and not plan_covers_unique(fidelity_plan, list(conflict_columns))
                ):
                    conflict_cols = [c for c in conflict_columns if c in target_cols]
                    if conflict_cols:
                        index_name = sanitize_identifier(
                            f"uidx_{table_name}_{'_'.join(conflict_cols)}"
                        )
                        # Full-width key only: mysql_key_compatible_types
                        # already sized a LOB key to VARCHAR(n) or refused the
                        # run — a prefix would enforce a different rule (CR-D126).
                        cols = ", ".join(
                            quote_sql_identifier(c, "`") for c in conflict_cols
                        )
                        col_defs += (
                            f", UNIQUE KEY {quote_sql_identifier(index_name, '`')} ({cols})"
                        )
                if surrogate_sql:
                    col_defs += f", {surrogate_sql}"
                suffix = ""
                if not table_existed:
                    suffix = (fidelity_plan.create_suffix or "").strip()
                create_sql = f"CREATE TABLE IF NOT EXISTS {table_q} ({col_defs})"
                if suffix:
                    create_sql = f"{create_sql} {suffix}"
                # Dest-exists must not invent create-new. MySQL still *parses*
                # IF NOT EXISTS, so a bare VARCHAR Map stamp 1064s on replay
                # into a live table (``near ' `age` BIGINT)'``).
                if not table_existed:
                    # 'dataflow:managed' — same marker as the fallback branch
                    # below: without it the D101 gate treats a table this run
                    # created as operator-owned and refuses the unique index a
                    # later keyed upsert/quarantine replay needs.
                    from services.brand import new_marker_comment

                    _execute_mysql_create(
                        cursor,
                        f"{create_sql} COMMENT='{new_marker_comment(table_name)}'",
                        table_name,
                    )
                _kwargs["_schema_fidelity_report"] = settle_create_new_on_destination(
                    fidelity_plan,
                    dest_dialect="mysql",
                    dest_schema="",
                    dest_table=table_name,
                    table_already_exists=bool(table_existed),
                    execute=cursor.execute,
                    fetchall=dbapi_percent_fetchall(cursor),
                    cursor=cursor,
                )
            else:
                col_defs = ", ".join(
                    f"{quote_sql_identifier(c, '`')} {t}"
                    for c, t in zip(target_cols, target_types)
                )
                if not table_existed:
                    from services.overwrite_keep import append_kept_column_sql

                    col_defs = append_kept_column_sql(
                        col_defs,
                        list(_kwargs.get("preserve_columns") or []),
                        dialect="mysql",
                        existing=list(target_cols),
                    )
                if write_mode == "upsert" and conflict_columns:
                    conflict_cols = [c for c in conflict_columns if c in target_cols]
                    if conflict_cols:
                        index_name = sanitize_identifier(
                            f"uidx_{table_name}_{'_'.join(conflict_cols)}"
                        )
                        # Full-width key only: mysql_key_compatible_types
                        # already sized a LOB key to VARCHAR(n) or refused the
                        # run — a prefix would enforce a different rule (CR-D126).
                        cols = ", ".join(
                            quote_sql_identifier(c, "`") for c in conflict_cols
                        )
                        col_defs += (
                            f", UNIQUE KEY {quote_sql_identifier(index_name, '`')} ({cols})"
                        )
                if surrogate_sql and "PRIMARY KEY" not in col_defs.upper():
                    col_defs += f", {surrogate_sql}"
                if not table_existed:
                    # 'dataflow:managed' marks a table this run created so the
                    # D101 gate below can tell it from an operator's table on
                    # later upserts/replays.
                    from services.brand import new_marker_comment

                    _execute_mysql_create(
                        cursor,
                        f"CREATE TABLE IF NOT EXISTS {table_q} ({col_defs}) "
                        f"COMMENT='{new_marker_comment(table_name)}'",
                        table_name,
                    )
                _kwargs.setdefault(
                    "_schema_fidelity_report",
                    empty_unsupported_report(
                        source_dialect="",
                        dest_dialect="mysql",
                        reason=(
                            "Schema fidelity plan unavailable; "
                            "create-new emitted column types only."
                        ),
                    ).to_dict(),
                )
            # Empty physical-type answers are never cached (see
            # ``_fetch_mysql_column_types``), so a just-created table has no
            # stale entry to drop — only real ALTER paths invalidate.

        # D101: upsert into an EXISTING table needs a unique key on the
        # conflict columns — without one, ON DUPLICATE KEY UPDATE never
        # triggers and every row lands as a duplicate. DDL on an operator's
        # table is disclosed and approved at Validate, never created silently.
        if write_mode == "upsert" and conflict_columns and table_existed:
            conflict_cols = [c for c in conflict_columns if c in target_cols]
            if conflict_cols:
                cursor.execute(
                    "SELECT INDEX_NAME, COLUMN_NAME, SUB_PART "
                    "FROM INFORMATION_SCHEMA.STATISTICS "
                    "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s "
                    "AND NON_UNIQUE = 0",
                    (table_name,),
                )
                index_cols: dict[str, set[str]] = {}
                prefixed: set[str] = set()
                for idx_name, col_name, sub_part in cursor.fetchall():
                    index_cols.setdefault(str(idx_name), set()).add(str(col_name))
                    if sub_part is not None:
                        prefixed.add(str(idx_name))
                want = {str(c) for c in conflict_cols}
                index_name = sanitize_identifier(
                    f"uidx_{table_name}_{'_'.join(conflict_cols)}"
                )
                # A prefix index (an older run's ``col(191)``) is unique on the
                # prefix only — it does not cover the key (CR-D126).
                covered = any(
                    cols == want and name not in prefixed
                    for name, cols in index_cols.items()
                )
                if not covered:
                    # A table a prior run created carries 'dataflow:managed' (or,
                    # flag on, 'datawrap:managed') — index DDL on it is ours to
                    # make; only unmarked (operator-owned) tables gate.
                    managed = False
                    try:
                        cursor.execute(
                            "SELECT TABLE_COMMENT FROM INFORMATION_SCHEMA.TABLES "
                            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s",
                            (table_name,),
                        )
                        _mrow = cursor.fetchone()
                        from services.brand import is_own

                        managed = bool(_mrow and is_own("managed_table_comment", _mrow[0]))
                    except Exception:
                        managed = False
                    if not managed and not bool(_kwargs.get("upsert_ddl_approved")):
                        raise ValueError(
                            f"Upsert into existing table '{table_name}' needs "
                            f"unique index {index_name} on "
                            f"({', '.join(conflict_cols)}) — destination DDL "
                            "must be disclosed and approved at Validate "
                            f"(ddl_changes_acknowledged); {PRODUCT_NAME} does not "
                            "silently alter a table it did not create. To "
                            "proceed: re-run Validate and acknowledge the "
                            "planned DDL change, or create the index "
                            f"yourself — CREATE UNIQUE INDEX {index_name} "
                            f"ON {table_name} ({', '.join(conflict_cols)});"
                        )
                    _mysql_full_width_key_columns(
                        cursor,
                        table_name=table_name,
                        table_q=table_q,
                        conflict_cols=conflict_cols,
                    )
                    if index_name in index_cols:
                        # Our own earlier prefix index: replaced, not duplicated.
                        cursor.execute(
                            f"DROP INDEX {quote_sql_identifier(index_name, '`')} "
                            f"ON {table_q}"
                        )
                    cols = ", ".join(quote_sql_identifier(c, "`") for c in conflict_cols)
                    cursor.execute(
                        f"CREATE UNIQUE INDEX "
                        f"{quote_sql_identifier(index_name, '`')} "
                        f"ON {table_q} ({cols})"
                    )

        if backfill_new_fields:
            cursor.execute(
                "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
                "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s",
                (table_name,),
            )
            existing = {row[0] for row in cursor.fetchall()}
            from connectors.writer_common import gate_additive_types_under_partial_studio

            target_types, add_err = gate_additive_types_under_partial_studio(
                target_cols=target_cols,
                target_types=target_types,
                existing=existing,
                mappings=mappings,
                studio_err=studio_err,
                product="MySQL",
                materialize_stamp=mysql_type,
                dest_db="mysql",
                column_types=column_types,
            )
            if add_err:
                additive_refuse = add_err
                return
            altered = False
            for col, typ in zip(target_cols, target_types):
                if col not in existing:
                    cursor.execute(
                        f"ALTER TABLE {table_q} ADD COLUMN {quote_sql_identifier(col, '`')} {typ}"
                    )
                    altered = True
            if altered:
                # Real shape change: any cached physical types describe the
                # table as it was before these columns existed.
                reflection_cache.invalidate_by_identity(_identity, "", table_name)

            # Map≡ALTER: source DDL may propose a wider type, but an explicit
            # Map target_type is a hard ceiling — never MODIFY past it.
            from connectors.writer_common import desired_types_honoring_map_stamps
            from services.mapping_constraints import write_mappings

            active_by_tgt: dict[str, dict] = {}
            for mapping in write_mappings(mappings):
                # G11: keyed as the writer names columns (case, real length).
                tgt = column_key(str(mapping.get("target") or ""))
                if tgt and tgt not in active_by_tgt:
                    active_by_tgt[tgt] = mapping
            candidate_by_col: dict[str, str] = {}
            source_type_by_col: dict[str, str] = {}
            for col in target_cols:
                mapping = active_by_tgt.get(column_key(col)) or {}
                source = mapping.get("source") or ""
                source_type = (
                    column_types.get(source)
                    or mapping.get("source_type")
                    or ""
                )
                # Unknown source DDL: do not invent VARCHAR widen candidate —
                # keep Map/current ceiling (desired_types falls back to cur_type).
                if not str(source_type or "").strip():
                    continue
                source_type_by_col[col] = str(source_type)
                candidate_by_col[col] = mysql_type(source_type)
                # An approved widen names its carrier, collation included
                # (schema_drift.widened_dest_carrier); re-deriving it from the
                # source spelling dropped the column's COLLATE on MODIFY.
                widen_to = str(mapping.get("target_type") or "").strip()
                if mapping.get("dest_widen") and widen_to:
                    candidate_by_col[col] = widen_to

            desired_types, alter_refusals = desired_types_honoring_map_stamps(
                target_cols=target_cols,
                current_target_types=target_types,
                mappings=mappings,
                candidate_by_col=candidate_by_col,
            )
            if alter_refusals:
                logger.info(
                    "mysql Map≡ALTER refusals (stamp ceiling): %s",
                    alter_refusals,
                )

            suppressed_widens: dict[str, str] = {}
            bind_restore_cursor(cursor)
            widen_existing_columns_native(
                cursor,
                "mysql",
                database,
                table_name,
                target_cols,
                desired_types,
                backfill=backfill_new_fields,
                skip_cols=widen_skip_key_columns(conflict_columns, mappings),
                key_columns=list(conflict_columns or []),
                source_types=source_type_by_col,
                suppressed_out=suppressed_widens,
                # A BSON datetime on TIMESTAMP(0) must MODIFY to DATETIME(3)
                # even when the operator did not ask to backfill new columns.
                temporal_fsp_without_backfill=True,
            )
            if suppressed_widens:
                desired_types = [
                    suppressed_widens.get(col, typ)
                    for col, typ in zip(target_cols, desired_types)
                ]
            target_types = desired_types
            from services.type_system import (
                destination_temporal_fractional_digits,
                normalize_logical_type,
            )

            for col, planned in zip(target_cols, target_types):
                source = source_type_by_col.get(col) or ""
                planned_p = destination_temporal_fractional_digits(
                    planned, dest_db="mysql"
                )
                if (
                    source
                    and planned_p is not None
                    and planned_p >= 3
                    and normalize_logical_type(source) == "datetime"
                ):
                    instant_fraction_guard.append((col, str(planned), source))
            reflection_cache.invalidate_by_identity(_identity, "", table_name)

        # Map VARCHAR + live DATE/INT/BOOL/JSON — shared overlay before bind refuse.
        # Empty physical on an existing table → fail closed (never invent NULL).
        from connectors.writer_common import (
            overlay_physical_bind_types,
            require_physical_types_for_existing_table,
        )

        # Cache is coherent with DDL this process ran. An operator ALTER
        # between the parent job and a quarantine replay keeps the same
        # column names, so a cached DECIMAL/INT answer would quarantine
        # values the live DOUBLE/widened column now holds (DW-D488).
        reflection_cache.invalidate_by_identity(_identity, "", table_name)
        physical = _fetch_mysql_column_types(
            cursor, table_name, identity=_identity, required_columns=list(target_cols)
        )
        overlay_err = require_physical_types_for_existing_table(
            table_existed=table_existed,
            physical=physical,
            dialect_label="MySQL",
            target_cols=target_cols,
        )
        if overlay_err:
            raise RuntimeError(overlay_err)
        if physical and instant_fraction_guard:
            from services.decision_kernel import is_lossy_coercion
            from services.type_system import destination_temporal_fractional_digits

            for col, planned, source in instant_fraction_guard:
                live = (
                    physical.get(col)
                    or physical.get(col.lower())
                    or physical.get(col.upper())
                    or ""
                )
                live_p = destination_temporal_fractional_digits(
                    str(live), dest_db="mysql"
                )
                planned_p = destination_temporal_fractional_digits(
                    planned, dest_db="mysql"
                )
                if (
                    planned_p is not None
                    and live_p is not None
                    and live_p < planned_p
                    and is_lossy_coercion(source, str(live), dest_db="mysql")
                ):
                    raise RuntimeError(
                        f"MySQL column {col} is {live}, which drops fractional "
                        f"seconds from {source}. ALTER to {planned} did not "
                        "apply, so the write was refused."
                    )
        if not physical and deferred_map_abort:
            raise RuntimeError(deferred_map_abort)
        if physical:
            from connectors.writer_common import rematerialize_live_dest_types

            live_dest_types = rematerialize_live_dest_types(
                physical, list(target_cols or []), product="MySQL"
            )
            if live_dest_types is None:
                raise RuntimeError(
                    "MySQL live DDL incomplete for mapped columns — refuse Map "
                    "VARCHAR rematerialize invent. Re-run destination schema "
                    "introspect and retry."
                )
            carriers_differ = any(
                str(dest_types.get(c) or "").strip().upper()
                != str(live_dest_types.get(c) or "").strip().upper()
                for c in target_cols
            )
            need_remap = carriers_differ or bool(studio_err)
            if need_remap:
                dest_types = live_dest_types
                target_types = _mysql_resolve_carriers(
                    target_cols=target_cols,
                    dest_types=dest_types,
                    logical_types=logical_types,
                    allow_logical_fallback=False,
                )
                _mysql_finish_kwargs["dest_types"] = dest_types
                _mysql_finish_kwargs["allow_logical_fallback"] = False
                _mysql_finish_kwargs["target_types"] = target_types
            else:
                target_types = overlay_physical_bind_types(
                    target_cols, target_types, physical
                )
                _mysql_finish_kwargs["target_types"] = target_types
            write_acc.dest_types = dest_types if isinstance(dest_types, dict) else {}
            final_sig = dest_types_signature(
                dest_types if isinstance(dest_types, dict) else {}, target_cols
            )
            if deferred_map_abort and final_sig == scanned_dest_sig:
                # Setup left the carriers exactly as scanned: the verdict
                # computed against them stands.
                raise RuntimeError(deferred_map_abort)
            deferred_map_abort = None
            if policy == "fail" and final_sig != scanned_dest_sig:
                scan_acc, source_row_count, scanned_types = _mysql_scan_finished_bundles(
                    **_mysql_finish_kwargs
                )
                target_types = scanned_types or target_types
                rejected_details[:] = list(scan_acc.rejected_details)
                transform_errors[:] = list(scan_acc.transform_errors)
                rejected_rows = _rejected_row_count(
                    data_rows,
                    [],
                    rejected_details,
                    policy,
                    source_row_count=source_row_count or None,
                )
                coerced_null_rows = _coerced_null_row_count(rejected_details, policy)
                _phys_abort = scan_acc.abort_error(policy)
                if _phys_abort:
                    raise RuntimeError(_phys_abort)

        conn.commit()

    try:
        conn = _open_mysql(
            host=host, port=port, database=database,
            username=username, password=password,
            connection_string=connection_string, ssl=ssl,
            purpose="setup",
        )
        cur = conn.cursor()
        try:
            # Existence before CREATE — create-new may skip overlay require.
            table_existed = False
            try:
                cur.execute(
                    "SELECT 1 FROM information_schema.tables "
                    "WHERE table_schema = DATABASE() AND table_name = %s "
                    "LIMIT 1",
                    (table_name,),
                )
                table_existed = cur.fetchone() is not None
            except Exception:
                table_existed = not create_table

            # Create-new: partial Studio must not soft-bind Map VARCHAR.
            if not table_existed and studio_err:
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=table_name,
                    target_schema=database,
                    checksum="",
                    chunks_completed=0,
                    error=studio_err,
                    rejected_details=rejected_details,
                    warnings=transform_errors,
                )
            if table_existed and backfill_new_fields:
                from connectors.writer_common import additive_ddl_would_write_nothing
                from services.batch_progress import mappings_require_dest_widen

                _scan = None
                if not mappings_require_dest_widen(mappings):
                    _scan = _mysql_scan_finished_bundles(**_mysql_finish_kwargs)
                if _scan is not None and additive_ddl_would_write_nothing(
                    rejected_details=list(_scan[0].rejected_details),
                    policy=policy,
                    source_row_count=_scan[1],
                ):
                    _cleanup_spool()
                    return WriteResult(
                        ok=True,
                        rows_written=0,
                        table_name=table_name,
                        target_schema=database,
                        checksum="",
                        chunks_completed=0,
                        rejected_rows=_scan[1],
                        rejected_details=list(_scan[0].rejected_details),
                        warnings=list(_scan[0].transform_errors),
                    )
            if not table_existed and create_table and (write_mode == "upsert" or conflict_columns):
                from services.schema_fidelity import mysql_key_compatible_types

                target_types, key_refusal = mysql_key_compatible_types(
                    table_name=table_name,
                    conflict_columns=conflict_columns,
                    target_cols=target_cols,
                    target_types=target_types,
                    mappings=mappings,
                    column_types=column_types,
                )
                if key_refusal:
                    return WriteResult(
                        ok=False,
                        rows_written=0,
                        table_name=table_name,
                        target_schema=database,
                        checksum="",
                        chunks_completed=0,
                        error=key_refusal,
                        rejected_details=rejected_details,
                        warnings=transform_errors,
                    )

            if not table_existed and create_table:
                # DATA-17: Validate asks the same rule; a run that skipped it
                # still never reaches CREATE only to die on 1117 / 1118.
                from services.mysql_row_limits import mysql_create_limit_refusal

                row_limit = mysql_create_limit_refusal(
                    target_cols, target_types, key_cols=conflict_columns or (), table=table_name
                )
                if row_limit:
                    return WriteResult(
                        ok=False,
                        rows_written=0,
                        table_name=table_name,
                        target_schema=database,
                        checksum="",
                        chunks_completed=0,
                        error=str(row_limit["message"]),
                        rejected_details=rejected_details,
                        warnings=transform_errors,
                    )

            setup_attempt = 0
            setup_started = time.monotonic()
            while True:
                try:
                    _run_setup(cur)
                    break
                except RuntimeError as setup_exc:
                    # Fail-closed physical overlay — do not reconnect-retry.
                    if (
                        "refuse silent Map VARCHAR bind" in str(setup_exc)
                        or "blocks partial write" in str(setup_exc)
                    ):
                        return WriteResult(
                            ok=False,
                            rows_written=0,
                            table_name=table_name,
                            target_schema=database,
                            checksum="",
                            chunks_completed=0,
                            error=str(setup_exc),
                            rejected_details=rejected_details,
                            warnings=transform_errors,
                        )
                    raise
                except Exception as setup_exc:
                    try:
                        conn.rollback()
                    except Exception as exc:
                        logger.debug("Cleanup exception suppressed: %s", exc, exc_info=exc)
                    setup_attempt += 1
                    if not is_connection_lost(setup_exc) or not should_retry_connection_lost(
                        attempt=setup_attempt, started_at=setup_started, proxy=proxy_dest
                    ):
                        raise
                    time.sleep(reconnect_backoff_seconds(setup_attempt))
                    _reconnect(purpose="setup")

            if additive_refuse:
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=table_name,
                    target_schema=database,
                    checksum="",
                    chunks_completed=0,
                    error=additive_refuse,
                    rejected_details=rejected_details,
                    warnings=transform_errors,
                )

            # Setup used short lock waits; INSERT/UPSERT needs write I/O budget.
            _reconnect(purpose="write")

            _bind_abort = reject_on_strict_policy(
                policy, rejected_details, "MySQL", transform_errors
            )
            if _bind_abort:
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=table_name,
                    target_schema=database,
                    checksum="",
                    chunks_completed=0,
                    error=_bind_abort,
                    rejected_rows=_rejected_row_count(
                        data_rows, [], rejected_details, policy,
                        source_row_count=source_row_count or None,
                    ),
                    rejected_details=rejected_details,
                    warnings=transform_errors,
                )

            if write_mode == "insert" and table_existed and data_rows:
                from services.destination_key_collision_probe import (
                    refuse_enforced_append_before_write,
                )

                refusal = refuse_enforced_append_before_write(
                    destination_config={
                        "type": "mysql",
                        "host": host,
                        "port": port,
                        "database": database,
                        "username": username,
                        "password": password,
                        "connection_string": connection_string,
                        "ssl": ssl,
                    },
                    destination_db_type="mysql",
                    destination_table=table_name,
                    headers=headers,
                    data_rows=data_rows,
                    mappings=mappings,
                )
                if refusal:
                    return WriteResult(
                        ok=False,
                        rows_written=0,
                        table_name=table_name,
                        target_schema=database,
                        checksum="",
                        chunks_completed=0,
                        error=refusal,
                        rejected_details=rejected_details,
                        warnings=transform_errors,
                    )

            rows_skipped = 0
            skipped_identity_keys: list[str] = []

            def _chunk_may_load_data() -> bool:
                if not use_load_data or not load_session_ok:
                    return False
                ok, _reason = mysql_load_data_eligible(
                    write_mode=write_mode,
                    conflict_columns=conflict_columns,
                    target_cols=target_cols,
                    target_types=target_types,
                    proxy=proxy_dest,
                )
                return ok

            # Per write call (not per run): is a split salvage safe for this table
            # (one engine probe per table per call).
            split_safe_cache: dict[str, bool] = {}

            def _land_dense_chunk(batch, chunk_idx, row_numbers):
                nonlocal written, rows_skipped, rejected_details, transform_errors
                nonlocal load_data_chunks, load_data_fallbacks
                if not batch:
                    return 0
                # D102: stop the NEXT chunk when the job was cancelled.
                from services.cancel_check import cancel_checkpoint

                cancel_checkpoint(written)
                start = int(row_numbers[0]) if row_numbers else 1
                attempt = 0
                chunk_started = time.monotonic()
                chunk_written = 0
                write_batch = batch
                while True:
                    try:
                        if use_ledger:
                            already = raw_chunk_rows_written(
                                cur,
                                dialect="mysql",
                                job_id=job_id,
                                batch_key=write_batch_key,
                                chunk_idx=chunk_idx,
                            )
                            if already is not None:
                                # Credit what the first attempt actually landed.
                                # The chunk may have quarantined rows, so
                                # len(batch) would over-report and make the
                                # reconcile checksum disagree with the table.
                                chunk_written = already
                                break
                        from services.null_marker_guard import refuse_unbound_marker

                        # A NULL marker is never bound (or LOAD DATA-ed) as text.
                        refuse_unbound_marker(batch, target_cols, table=table_name)
                        write_batch = batch
                        if (
                            write_mode == "upsert"
                            and conflict_columns
                            and DF_LSN_COL in target_cols
                        ):
                            conflict_cols = [c for c in conflict_columns if c in target_cols]
                            write_batch, skipped = filter_stale_lsn_rows(
                                cur,
                                table_name,
                                None,
                                conflict_cols,
                                write_batch,
                                target_cols,
                                quote="`",
                                placeholder="%s",
                                allow_equal_lsn=bool(_kwargs.get("allow_equal_lsn")),
                            )
                            rows_skipped += skipped
                        loaded = False
                        if write_batch and _chunk_may_load_data():
                            ld = try_mysql_load_data_local(
                                cur,
                                table_q=table_q,
                                columns=target_cols,
                                rows=write_batch,
                                conn=conn,
                            )
                            if ld.ok:
                                loaded = True
                                load_data_chunks += 1
                            else:
                                load_data_fallbacks += 1
                                try:
                                    conn.rollback()
                                except Exception as exc:
                                    logger.debug(
                                        "LOAD DATA rollback skipped: %s",
                                        exc,
                                        exc_info=exc,
                                    )
                                logger.info(
                                    "MySQL LOAD DATA chunk fallback to INSERT: %s",
                                    ld.reason,
                                )
                        if write_batch and not loaded:
                            cur.executemany(insert_sql, write_batch)
                        if use_ledger:
                            mark_raw_chunk_committed(
                                cur,
                                dialect="mysql",
                                job_id=job_id,
                                batch_key=write_batch_key,
                                chunk_idx=chunk_idx,
                                rows_written=len(write_batch),
                                row_start=start,
                                row_end=start + max(len(write_batch) - 1, 0),
                                attempt=1,
                            )
                        conn.commit()
                        chunk_written = len(write_batch)
                        break
                    except Exception as chunk_exc:
                        try:
                            conn.rollback()
                        except Exception as exc:
                            logger.warning("Exception suppressed: %s", exc, exc_info=exc)
                        # Bad cells: write row-by-row and quarantine failures so one
                        # Incorrect datetime cannot abort a 100k-row transfer.
                        # write_batch is empty-PK partitioned (pre-loop); never retry
                        # raw batch conflict keys that would ON DUPLICATE mass-touch.
                        if is_sql_data_error(chunk_exc) and salvage_policy(
                            policy, mappings
                        ) in SALVAGE_POLICIES:

                            def _salvage_one(row_i: int) -> None:
                                nonlocal chunk_written
                                row = write_batch[row_i]
                                # D299: a cancel stops before the next per-row
                                # commit, counting the rows already committed.
                                cancel_checkpoint(written + chunk_written)
                                try:
                                    cur.execute(insert_sql, row)
                                    conn.commit()
                                    chunk_written += 1
                                except Exception as row_exc:
                                    try:
                                        conn.rollback()
                                    except Exception as exc:
                                        logger.debug("Cleanup exception suppressed: %s", exc, exc_info=exc)
                                    if is_connection_lost(row_exc):
                                        raise
                                    source_row = (
                                        int(row_numbers[row_i])
                                        if row_numbers and row_i < len(row_numbers)
                                        else start + row_i
                                    )
                                    col_name = extract_column_from_sql_error(row_exc) or "*"
                                    sample_val = ""
                                    if col_name != "*" and col_name in target_cols:
                                        try:
                                            sample_val = str(row[target_cols.index(col_name)])[:120]
                                        except Exception:
                                            sample_val = ""
                                    from connectors.writer_common import (
                                        append_write_quarantine_detail,
                                    )

                                    append_write_quarantine_detail(
                                        rejected_details,
                                        {
                                            "row": source_row,
                                            "column": col_name,
                                            "value": sample_val,
                                            "reason": str(row_exc)[:300],
                                            "policy": policy,
                                        },
                                        mapped_row=row,
                                        target_cols=target_cols,
                                        mappings=mappings,
                                    )
                                    transform_errors.append(str(row_exc)[:200])

                            def _salvage_range(lo: int, hi: int) -> bool:
                                """Rows ``lo..hi-1`` as one committed batch, or nothing."""
                                nonlocal chunk_written
                                cancel_checkpoint(written + chunk_written)
                                try:
                                    cur.executemany(insert_sql, write_batch[lo:hi])
                                    conn.commit()
                                except Exception as range_exc:
                                    try:
                                        conn.rollback()
                                    except Exception as exc:
                                        logger.debug("Cleanup exception suppressed: %s", exc, exc_info=exc)
                                    if is_connection_lost(range_exc):
                                        raise
                                    return False
                                chunk_written += hi - lo
                                return True

                            if _split_salvage_safe(cur, table_name, split_safe_cache):
                                # Split the failed chunk until the bad rows stand alone
                                # (connectors.batch_salvage): good halves commit as
                                # batches, bad rows take the per-row path above.
                                salvage_in_order(
                                    len(write_batch),
                                    attempt_range=_salvage_range,
                                    salvage_row=_salvage_one,
                                )
                            else:
                                # A non-transactional table keeps the rows a failed
                                # multi-row INSERT wrote before its bad row: a batch
                                # retry would write them twice. Row by row there.
                                for row_i in range(len(write_batch)):
                                    _salvage_one(row_i)
                            if use_ledger and chunk_written:
                                try:
                                    mark_raw_chunk_committed(
                                        cur,
                                        dialect="mysql",
                                        job_id=job_id,
                                        batch_key=write_batch_key,
                                        chunk_idx=chunk_idx,
                                        rows_written=chunk_written,
                                        row_start=start,
                                        row_end=start + max(chunk_written - 1, 0),
                                        attempt=1,
                                    )
                                    conn.commit()
                                except Exception as exc:
                                    logger.warning("Exception suppressed: %s", exc, exc_info=exc)
                            break
                        attempt += 1
                        if not is_connection_lost(chunk_exc) or not should_retry_connection_lost(
                            attempt=attempt, started_at=chunk_started, proxy=proxy_dest
                        ):
                            raise
                        time.sleep(reconnect_backoff_seconds(attempt))
                        _reconnect()

                written += chunk_written
                chunks_completed = chunk_idx + 1
                if on_checkpoint:
                    on_checkpoint(chunks_completed, max(chunks, chunk_idx + 1), written)
                return chunk_written

            chunk_idx = 0
            writing = True
            collect_map_details = policy != "fail"
            if write_mode == "upsert" and conflict_columns:
                write_acc.conflict_columns = [
                    c for c in conflict_columns if c in target_cols
                ]
            for finished in iter_mysql_finished_bundles(**_mysql_finish_kwargs):
                if collect_map_details:
                    rejected_details.extend(finished.rejected_details)
                    transform_errors.extend(finished.transform_errors)
                if writing and reject_on_strict_policy(
                    policy, rejected_details, "MySQL", transform_errors
                ):
                    writing = False
                    write_acc.stop_writing()
                if writing:
                    if finished.sparse_rows and write_mode == "upsert" and conflict_columns:
                        sparse_converted = [
                            tuple(
                                _to_mysql_value(v, target_types[i])
                                for i, v in enumerate(row)
                            )
                            for row in finished.sparse_rows
                        ]
                        sparse_written, sparse_skipped, sparse_checksum = (
                            _mysql_apply_sparse_upsert(
                                cur,
                                table_q=table_q,
                                target_cols=target_cols,
                                conflict_columns=conflict_columns,
                                sparse_rows=sparse_converted,
                                rejected_details=rejected_details,
                                policy=policy,
                            )
                        )
                        conn.commit()
                        written += sparse_written
                        rows_skipped += sparse_skipped
                        write_acc.add_accepted(list(sparse_checksum))
                    dense = list(finished.dense_rows)
                    dense_nums = list(finished.dense_row_numbers or [])
                    if write_mode == "upsert" and conflict_columns and dense:
                        from connectors.writer_common import (
                            assert_dense_upsert_keys_present,
                            partition_dense_upsert_rows,
                        )

                        conflict_cols = [c for c in conflict_columns if c in target_cols]
                        if conflict_cols:
                            dense = partition_dense_upsert_rows(
                                dense,
                                conflict_cols,
                                target_cols=target_cols,
                                rejected_details=rejected_details,
                                policy=policy,
                                source_row_numbers=dense_nums or None,
                            )
                            # Quarantine owns the null key. Do not also skip it.
                            if dense_nums and len(dense) != len(dense_nums):
                                kept_nums: list[int] = []
                                for i, row in enumerate(finished.dense_rows):
                                    try:
                                        assert_dense_upsert_keys_present(
                                            [row],
                                            conflict_cols,
                                            target_cols=target_cols,
                                        )
                                        kept_nums.append(finished.dense_row_numbers[i])
                                    except ValueError:
                                        continue
                                dense_nums = kept_nums
                        from connectors.writer_common import drop_stored_key_rows

                        dense, kept_keys, dense_nums = drop_stored_key_rows(
                            cur,
                            table_name,
                            None,
                            conflict_cols,
                            dense,
                            target_cols,
                            quote="`",
                            placeholder="%s",
                            row_numbers=dense_nums,
                        )
                        rows_skipped += len(kept_keys)
                        skipped_identity_keys.extend(kept_keys)
                    for offset in range(0, len(dense), chunk_size) if dense else []:
                        sub = dense[offset : offset + chunk_size]
                        sub_nums = (
                            dense_nums[offset : offset + chunk_size]
                            if dense_nums
                            else None
                        )
                        _land_dense_chunk(sub, chunk_idx, sub_nums)
                        chunk_idx += 1
                    write_acc.note_collapsed_duplicates(
                        finished.collapsed_duplicate_rows
                    )
                    write_acc.add_accepted(dense)
                del finished
            chunks = chunk_idx
            from connectors.sql_write_materialize import accounted_rejected_rows

            # Keys a dedupe_skip write left stored were decided, not rejected.
            rejected_rows = _rejected_row_count(
                data_rows,
                [()] * (write_acc.accepted_row_count + len(skipped_identity_keys)),
                rejected_details,
                policy,
                source_row_count=source_row_count or None,
                collapsed_duplicates=write_acc.collapsed_duplicate_rows,
            )
            coerced_null_rows = _coerced_null_row_count(rejected_details, policy)

            # Document → relational child fan-out (normalize/hybrid) after parent land.
            child_flush = flush_normalized_child_batches(
                headers=headers,
                data_rows=data_rows,
                mappings=mappings,
                dest_db="mysql",
                create_table=create_table,
                cursor=cur,
                quote="`",
                placeholder="%s",
                parent_rows_written=written,
            )
            if not child_flush.get("ok", True):
                try:
                    conn.rollback()
                except Exception as exc:
                    logger.warning("Exception suppressed: %s", exc, exc_info=exc)
                child_flush_error = "; ".join(
                    child_flush.get("errors") or ["child table flush failed"]
                )
            elif child_flush.get("rows_written"):
                try:
                    conn.commit()
                except Exception as exc:
                    logger.warning("Exception suppressed: %s", exc, exc_info=exc)
                for t in child_flush.get("tables") or []:
                    transform_errors.append(f"normalized child table wrote {t}")
        finally:
            try:
                cur.close()
            except Exception as exc:
                logger.warning("Exception suppressed: %s", exc, exc_info=exc)

        # Quarantine does not set the abort flag. A widen with nothing
        # committed is restored on every policy, before close (D368).
        _final_abort = reject_on_strict_policy(policy, rejected_details, "MySQL")
        restore_empty_widen = int(written or 0) == 0 and widen_restore_pending()
        settle_widen_restore(
            conn,
            rows_written=written,
            failed=bool(child_flush_error) or restore_empty_widen,
        )
        close_quietly(conn)
        load_method = (
            "load_data"
            if load_data_chunks and not load_data_fallbacks
            else ("load_data_fallback_insert" if load_data_chunks else "insert")
        )
        if child_flush_error:
            return WriteResult(
                ok=False,
                rows_written=written,
                table_name=table_name,
                target_schema=database,
                checksum="",
                chunks_completed=chunks_completed or chunks,
                error=child_flush_error,
                rejected_rows=accounted_rejected_rows(
                    rejected_rows,
                    source_count=(source_row_count or len(data_rows)),
                    written=written,
                    rows_skipped=rows_skipped,
                ),
                rejected_details=rejected_details,
                coerced_null_rows=coerced_null_rows,
                rows_skipped=rows_skipped,
                warnings=transform_errors,
                load_method=load_method,
            )
        if _final_abort:
            return WriteResult(
                ok=False,
                rows_written=written,
                table_name=table_name,
                target_schema=database,
                checksum="",
                chunks_completed=chunks_completed or chunks,
                error=_final_abort,
                rejected_rows=accounted_rejected_rows(
                    rejected_rows,
                    source_count=(source_row_count or len(data_rows)),
                    written=written,
                    rows_skipped=rows_skipped,
                ),
                rejected_details=rejected_details,
                coerced_null_rows=coerced_null_rows,
                rows_skipped=rows_skipped,
                warnings=transform_errors,
                load_method=load_method,
            )
        return WriteResult(
            ok=True, rows_written=written, table_name=table_name, target_schema=database,
            checksum=write_acc.digest(),
            chunks_completed=chunks_completed or chunks,
            rejected_rows=accounted_rejected_rows(
                    rejected_rows,
                    source_count=(source_row_count or len(data_rows)),
                    written=written,
                    rows_skipped=rows_skipped,
                ),
            rejected_details=rejected_details,
            coerced_null_rows=coerced_null_rows,
            rows_skipped=rows_skipped,
            warnings=transform_errors,
            load_method=load_method,
            # One Gate-8 meta seam for every SQL writer: the accumulator stamps
            # the sample, written ids and the images an upsert collapsed.
            meta=writer_meta_with_source_rows(
                {
                    **write_acc.gate8_meta(conflict_columns=write_acc.conflict_columns or None),
                    **(
                        {"skipped_identity_keys": list(skipped_identity_keys)}
                        if skipped_identity_keys
                        else {}
                    ),
                    **(
                        {"schema_fidelity": {
                            **_kwargs["_schema_fidelity_report"],
                            # D396: Datawrap's own row key, disclosed and
                            # approved at Validate; parity never compares it.
                            **(
                                {"datawrap_added_columns": list(_kwargs["_datawrap_added_columns"])}
                                if _kwargs.get("_datawrap_added_columns")
                                else {}
                            ),
                        }}
                        if isinstance(_kwargs.get("_schema_fidelity_report"), dict)
                        else {}
                    ),
                },
                source_row_count,
            ),
        )
    except TransferCancelled:
        # D102: cancel is control flow, not a write failure.
        raise
    except Exception as exc:
        settle_widen_restore(
            conn, rows_written=written, failed=True, original=exc
        )
        close_quietly(conn)
        return WriteResult(
            ok=False,
            rows_written=written,
            table_name=table_name,
            target_schema=database,
            checksum=write_acc.digest() if written else "",
            chunks_completed=chunks_completed,
            error=str(exc),
            rejected_rows=rejected_rows,
            rejected_details=rejected_details,
            coerced_null_rows=coerced_null_rows,
            rows_skipped=rows_skipped if 'rows_skipped' in locals() else 0,
            warnings=transform_errors,
            load_method=(
                "load_data"
                if load_data_chunks and not load_data_fallbacks
                else ("load_data_fallback_insert" if load_data_chunks else "insert")
            ) if "load_data_chunks" in locals() else "insert",
        )
    finally:
        _cleanup_spool()
