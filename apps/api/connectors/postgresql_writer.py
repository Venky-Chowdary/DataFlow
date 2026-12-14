"""PostgreSQL bulk writer — CSV file to table with checkpoint batches."""

from __future__ import annotations

import importlib.util
import tempfile
import json
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from services.error_handling import TransferCancelled  # noqa: E402
from services.schema_inference import infer_type
from services.decision_kernel import materialize_dest_ddl
from services.reversibility_enforce import scan_pass
from services.value_serializer import json_default

from connectors.destination_naming import column_key, writer_identifier
from connectors.postgresql_conn import get_connection
from connectors.pg_tx_guard import explain_aborted as pg_explain_aborted
from connectors.pg_tx_guard import savepoint as pg_savepoint
from connectors.pg_tx_guard import tolerated as pg_tolerated
from connectors.column_widen_restore import (
    bind_restore_cursor,
    settle_widen_restore,
    widen_restore_pending,
    writer_restore_guard,
)
from connectors.schema_drift import widen_existing_columns_native
from connectors.batch_salvage import salvage_in_order
from connectors.contract_salvage import SALVAGE_POLICIES, salvage_policy
from connectors.salvage_cancel import SalvageCancelGuard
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
    _is_nullish_conflict_key,
    _rejected_row_count,
    early_array_strategy_gate,
    flush_normalized_child_batches,
    filter_stale_lsn_rows,
    postgres_lsn_update_guard_sql,
    bind_sql_mapped_rows_with_quarantine,
    overlay_physical_bind_types,
    require_physical_types_for_existing_table,
    resolve_conflict_targets,
    resolve_target_columns,
    sanitize_identifier,
    reject_on_strict_policy,
    transform_error_policy,
)
from connectors.writer_common import (
    WriteResult as _WriteResult,
)
from connectors.writer_common import widen_skip_key_columns
from services.transform_resolver import LiveDestTypes
from services.brand import PRODUCT_NAME

logger = logging.getLogger(__name__)



def _pg_apply_sparse_upsert(
    cursor: Any,
    sql: Any,
    *,
    schema: str,
    table_name: str,
    target_cols: list[str],
    conflict_columns: list[str],
    sparse_rows: list[tuple],
    rejected_details: list[dict[str, Any]] | None = None,
    policy: str = "quarantine",
) -> tuple[int, int, list[tuple]]:
    """Per-row upsert omitting DF_MISSING — never SET col=NULL for absent CDC fields."""
    from connectors.writer_common import resolve_conflict_targets, run_sparse_cdc_upsert

    conflict = resolve_conflict_targets(conflict_columns, target_cols, strict=True)
    if not conflict:
        raise ValueError("sparse PostgreSQL upsert requires conflict_columns")
    where = sql.SQL(" AND ").join(
        sql.SQL("{} = %s").format(sql.Identifier(c)) for c in conflict
    )

    def fetch_existing(pk_vals: list[Any]) -> tuple | None:
        cursor.execute(
            sql.SQL("SELECT {} FROM {}.{} WHERE {}").format(
                sql.SQL(", ").join(sql.Identifier(c) for c in target_cols),
                sql.Identifier(schema),
                sql.Identifier(table_name),
                where,
            ),
            pk_vals,
        )
        return cursor.fetchone()

    def update_non_pk(non_pk: dict[str, Any], pk_vals: list[Any]) -> int:
        from services.mirror_engine import upsert_set_columns

        set_cols = upsert_set_columns(list(non_pk.keys()), [])
        if not set_cols:
            return 0
        set_clause = sql.SQL(", ").join(
            sql.SQL("{} = %s").format(sql.Identifier(c)) for c in set_cols
        )
        cursor.execute(
            sql.SQL("UPDATE {}.{} SET {} WHERE {}").format(
                sql.Identifier(schema),
                sql.Identifier(table_name),
                set_clause,
                where,
            ),
            [non_pk[c] for c in set_cols] + pk_vals,
        )
        return int(cursor.rowcount or 0)

    def insert_present(present: dict[str, Any]) -> None:
        from services.mirror_engine import upsert_insert_columns

        cols = upsert_insert_columns(list(present.keys()))
        if not cols:
            return
        cursor.execute(
            sql.SQL("INSERT INTO {}.{} ({}) VALUES ({})").format(
                sql.Identifier(schema),
                sql.Identifier(table_name),
                sql.SQL(", ").join(sql.Identifier(c) for c in cols),
                sql.SQL(", ").join(sql.Placeholder() * len(cols)),
            ),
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


_PG_TEMPORAL_WITH_PRECISION = {
    "TIMESTAMP": "TIMESTAMP",
    "TIMESTAMP WITHOUT TIME ZONE": "TIMESTAMP",
    "TIMESTAMP WITH TIME ZONE": "TIMESTAMPTZ",
    "TIME WITHOUT TIME ZONE": "TIME",
    "TIME WITH TIME ZONE": "TIMETZ",
}


def _fetch_pg_column_types(cursor: Any, schema: str, table_name: str) -> dict[str, str]:
    """Live PostgreSQL/Redshift column DDL for physical bind overlay."""
    try:
        cursor.execute(
            """
            SELECT column_name, data_type, udt_name,
                   character_maximum_length, numeric_precision, numeric_scale,
                   datetime_precision
            FROM information_schema.columns
            WHERE table_schema = %s AND table_name = %s
            """,
            (schema, table_name),
        )
        out: dict[str, str] = {}
        _udt_scalar = {
            "INT2": "SMALLINT",
            "INT4": "INTEGER",
            "INT8": "BIGINT",
            "FLOAT4": "REAL",
            "FLOAT8": "DOUBLE PRECISION",
            "BOOL": "BOOLEAN",
            "UUID": "UUID",
            "JSON": "JSON",
            "JSONB": "JSONB",
            "TEXT": "TEXT",
            "VARCHAR": "VARCHAR",
            "BPCHAR": "CHAR",
            "NAME": "NAME",
            "OID": "OID",
            "INET": "INET",
            "CIDR": "CIDR",
            "MACADDR": "MACADDR",
            "MACADDR8": "MACADDR8",
            "BYTEA": "BYTEA",
            "XML": "XML",
            "HSTORE": "HSTORE",
            "LTREE": "LTREE",
        }
        for row in cursor.fetchall():
            name, data_type, udt_name, char_len, precision, scale = row[:6]
            fsp = row[6] if len(row) > 6 else None
            udt = str(udt_name or "").upper()
            data = str(data_type or "").upper()
            # Array udts are ``_INT4`` / ``_TEXT`` — never invent scalar INT4 over
            # live INTEGER[] (Map VARCHAR rematerialize polarity cliff).
            if data == "ARRAY" or udt.startswith("_"):
                elem_udt = udt[1:] if udt.startswith("_") else udt
                elem = _udt_scalar.get(elem_udt, elem_udt or "TEXT")
                ddl = f"{elem}[]"
            elif data in {"CHARACTER VARYING", "VARCHAR"} and char_len:
                ddl = f"VARCHAR({int(char_len)})"
            elif data in {"CHARACTER", "CHAR"} and char_len:
                ddl = f"CHAR({int(char_len)})"
            elif data in {"BIT", "BIT VARYING"} and char_len:
                # Bare ``BIT`` reads as the BOOLEAN logical and cast every
                # ``10101010`` cell as a boolean; the width is the bitstring.
                ddl = f"{data}({int(char_len)})"
            elif udt in _udt_scalar:
                ddl = _udt_scalar[udt]
            elif data in {
                "DATE",
                "TIME",
                "TIMESTAMP",
                "TIMESTAMP WITHOUT TIME ZONE",
                "TIMESTAMP WITH TIME ZONE",
                "TIME WITHOUT TIME ZONE",
                "TIME WITH TIME ZONE",
            }:
                # The column's own precision: a bare spelling is re-read as a
                # BSON millisecond date when the source is a document store,
                # which quarantined every microsecond row into TIMESTAMPTZ(6).
                ddl = _PG_TEMPORAL_WITH_PRECISION.get(data, data)
                if ddl != data and fsp is not None:
                    ddl = f"{ddl}({int(fsp)})"
                else:
                    ddl = data
            elif data in {"NUMERIC", "DECIMAL"} and precision is not None:
                ddl = f"NUMERIC({int(precision)},{int(scale or 0)})"
            else:
                ddl = udt or data
            key = str(name)
            out[key] = ddl
            out[key.lower()] = ddl
            out[key.upper()] = ddl
        return out
    except Exception:
        logger.debug("postgresql physical column introspection failed", exc_info=True)
        return {}


def uses_pg_on_conflict_upsert(engine: str) -> bool:
    """Redshift rejects ``ON CONFLICT`` — never emit it for redshift engines."""
    return (engine or "postgresql").lower() not in {"redshift", "amazon_redshift", "redshift_serverless"}


def _pg_probe_physical_lattice(
    cursor: Any,
    sql_mod: Any,
    *,
    schema: str,
    table_name: str,
) -> tuple[str, ...]:
    """Catalog lookup of ``_deleted``. Failure must not abort the write txn.

    A bare ``SELECT col WHERE FALSE`` that does not raise is not proof — unit
    mocks succeed on any SELECT. The catalog must *name* the column.
    """
    from services.mirror_engine import SOFT_DELETE_COLUMN, lattice_column_names

    del sql_mod
    sp = "df_lat_probe"
    try:
        cursor.execute(f"SAVEPOINT {sp}")
    except Exception:
        sp = ""
    try:
        cursor.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = %s "
            "AND LOWER(CAST(column_name AS VARCHAR)) = %s",
            (schema, table_name, SOFT_DELETE_COLUMN.casefold()),
        )
        row = cursor.fetchone()
        if sp:
            cursor.execute(f"RELEASE SAVEPOINT {sp}")
        if not row:
            return ()
        return lattice_column_names([row[0]])
    except Exception:
        if sp:
            try:
                cursor.execute(f"ROLLBACK TO SAVEPOINT {sp}")
            except Exception as exc:
                logger.debug("Exception suppressed: %s", exc, exc_info=exc)
        return ()


def _pg_family_update_insert_upsert(
    cursor: Any,
    sql_mod: Any,
    *,
    schema: str,
    table_name: str,
    target_cols: list[str],
    conflict_cols: list[str],
    batch: list[Any],
    lattice: tuple[str, ...],
) -> list[Any]:
    """psycopg spelling of ``merge_dialects.update_insert_upsert``. Never DELETE."""
    from services.mirror_engine import upsert_insert_columns, upsert_set_columns

    update_cols = upsert_set_columns(target_cols, conflict_cols, lattice)
    insert_cols = upsert_insert_columns(target_cols, lattice)

    def _project(row: Any, cols: list[str]) -> tuple[Any, ...]:
        if isinstance(row, dict):
            return tuple(row.get(c) for c in cols)
        return tuple(row[target_cols.index(c)] for c in cols)

    keys = [_project(row, conflict_cols) for row in batch]
    existing: set[tuple[Any, ...]] = set()
    pk_idents = sql_mod.SQL(", ").join(sql_mod.Identifier(c) for c in conflict_cols)
    for i in range(0, len(keys), 400):
        part = keys[i : i + 400]
        row_ph = sql_mod.SQL(", ").join(
            sql_mod.SQL("(" + ", ".join(["%s"] * len(conflict_cols)) + ")")
            for _ in part
        )
        cursor.execute(
            sql_mod.SQL("SELECT {} FROM {}.{} WHERE ({}) IN ({})").format(
                pk_idents,
                sql_mod.Identifier(schema),
                sql_mod.Identifier(table_name),
                pk_idents,
                row_ph,
            ),
            [v for key in part for v in key],
        )
        existing.update(tuple(found) for found in cursor.fetchall())
    to_update: list[tuple[Any, ...]] = []
    to_insert: list[tuple[Any, ...]] = []
    for row, key in zip(batch, keys):
        if key in existing:
            if update_cols:
                to_update.append(_project(row, update_cols) + key)
        else:
            to_insert.append(_project(row, insert_cols))
    if to_update and update_cols:
        set_clause = sql_mod.SQL(", ").join(
            sql_mod.SQL("{} = %s").format(sql_mod.Identifier(c)) for c in update_cols
        )
        where = sql_mod.SQL(" AND ").join(
            sql_mod.SQL("{} = %s").format(sql_mod.Identifier(c)) for c in conflict_cols
        )
        cursor.executemany(
            sql_mod.SQL("UPDATE {}.{} SET {} WHERE {}").format(
                sql_mod.Identifier(schema),
                sql_mod.Identifier(table_name),
                set_clause,
                where,
            ),
            to_update,
        )
    if to_insert:
        cols_sql = sql_mod.SQL(", ").join(sql_mod.Identifier(c) for c in insert_cols)
        ph = sql_mod.SQL(", ").join(sql_mod.Placeholder() * len(insert_cols))
        cursor.executemany(
            sql_mod.SQL("INSERT INTO {}.{} ({}) VALUES ({})").format(
                sql_mod.Identifier(schema),
                sql_mod.Identifier(table_name),
                cols_sql,
                ph,
            ),
            to_insert,
        )
    return []


def _redshift_delete_by_keys(
    cursor: Any,
    sql_mod: Any,
    *,
    schema: str,
    table_name: str,
    target_cols: list[str],
    conflict_cols: list[str],
    batch: list[tuple] | list[list],
    rejected_details: list[dict[str, Any]] | None = None,
    policy: str = "quarantine",
    copy_config: Any | None = None,
    s3_client: Any | None = None,
    job_id: str = "",
    dest_types: dict[str, str] | None = None,
    stage_format: str = "tsv",
) -> list[tuple] | list[list]:
    """Upsert matching keys on Redshift (MERGE preferred).

    Prefer native ``MERGE`` so update+insert is one statement. Dest-owned
    lattice is never SET. When MERGE is unavailable and the dest has lattice
    columns, portable UPDATE+INSERT runs — never DELETE (INSERT DEFAULT would
    un-delete). Delete+insert remains only when the dest has no lattice.
    Honors ``_df_lsn``. Returns rows that still need INSERT (empty when this
    function applied the batch).
    """
    if not batch or not conflict_cols:
        return list(batch)

    from connectors.writer_common import partition_dense_upsert_rows

    # Quarantine null keys — never abort the whole Redshift upsert chunk.
    batch = partition_dense_upsert_rows(
        list(batch),
        conflict_cols,
        target_cols=target_cols,
        rejected_details=rejected_details,
        policy=policy,
    )
    if not batch:
        return []

    try:
        return _redshift_merge_upsert(
            cursor,
            sql_mod,
            schema=schema,
            table_name=table_name,
            target_cols=target_cols,
            conflict_cols=conflict_cols,
            batch=batch,
            copy_config=copy_config,
            s3_client=s3_client,
            job_id=job_id,
            dest_types=dest_types,
            stage_format=stage_format,
        )
    except ValueError:
        raise
    except Exception as exc:
        logger.warning(
            "Redshift MERGE unavailable (%s); falling back",
            exc,
            exc_info=exc,
        )

    from services.mirror_engine import lattice_column_names

    lattice = lattice_column_names(target_cols) or _pg_probe_physical_lattice(
        cursor, sql_mod, schema=schema, table_name=table_name
    )
    if lattice:
        return _pg_family_update_insert_upsert(
            cursor,
            sql_mod,
            schema=schema,
            table_name=table_name,
            target_cols=target_cols,
            conflict_cols=conflict_cols,
            batch=batch,
            lattice=lattice,
        )

    # Set-based path: stage → DELETE USING → return rows that should insert.
    try:
        return _redshift_stage_delete(
            cursor,
            sql_mod,
            schema=schema,
            table_name=table_name,
            target_cols=target_cols,
            conflict_cols=conflict_cols,
            batch=batch,
        )
    except ValueError:
        raise
    except Exception as exc:
        logger.warning("Exception suppressed: %s", exc, exc_info=exc)

    from connectors.writer_common import DF_LSN_COL, compare_lsn

    conflict_idxs = [target_cols.index(c) for c in conflict_cols]
    lsn_idx = target_cols.index(DF_LSN_COL) if DF_LSN_COL in target_cols else None
    to_write: list[Any] = []

    for row in batch:
        predicates = []
        values: list[Any] = []
        for col, idx in zip(conflict_cols, conflict_idxs):
            val = row[idx] if idx < len(row) else None
            if _is_nullish_conflict_key(val):
                raise ValueError(
                    f"Redshift upsert delete refused null/empty conflict key {col!r} — "
                    "IS NULL predicates would mass-delete destination rows"
                )
            predicates.append(
                sql_mod.SQL("{} = {}").format(sql_mod.Identifier(col), sql_mod.Placeholder())
            )
            values.append(val)
        where = sql_mod.SQL(" AND ").join(predicates)

        if lsn_idx is not None:
            cursor.execute(
                sql_mod.SQL("SELECT {} FROM {}.{} WHERE {} LIMIT 1").format(
                    sql_mod.Identifier(DF_LSN_COL),
                    sql_mod.Identifier(schema),
                    sql_mod.Identifier(table_name),
                    where,
                ),
                values,
            )
            existing = cursor.fetchone()
            incoming_lsn = row[lsn_idx] if lsn_idx < len(row) else None
            if existing is not None and compare_lsn(incoming_lsn, existing[0]) <= 0:
                continue

        cursor.execute(
            sql_mod.SQL("DELETE FROM {}.{} WHERE {}").format(
                sql_mod.Identifier(schema),
                sql_mod.Identifier(table_name),
                where,
            ),
            values,
        )
        to_write.append(row)
    return to_write


def _redshift_null_safe_match(sql_mod: Any, conflict_cols: list[str], *, left: str, right: str):
    """Airbyte-class NULL-safe PK match: ``(a=b) OR (a IS NULL AND b IS NULL)``."""
    parts = []
    for c in conflict_cols:
        col = sql_mod.Identifier(c)
        parts.append(
            sql_mod.SQL(
                "(({l}.{c} = {r}.{c}) OR ({l}.{c} IS NULL AND {r}.{c} IS NULL))"
            ).format(l=sql_mod.Identifier(left), r=sql_mod.Identifier(right), c=col)
        )
    return sql_mod.SQL(" AND ").join(parts)


def _conflict_key_sql_predicates(
    sql_mod: Any,
    conflict_cols: list[str],
    conflict_idxs: list[int],
    row: Any,
) -> tuple[list[Any], list[Any]]:
    """IS NULL for reader-null / blank keys; equality otherwise.

    Shared by Redshift LSN lookup and stage-delete so extract
    ``SQL_NULL_SENTINEL`` never binds as ``col = '__DF_SQL_NULL__'``.
    """
    from services.value_serializer import unescape_wire_text

    predicates: list[Any] = []
    values: list[Any] = []
    for col, idx in zip(conflict_cols, conflict_idxs):
        val = row[idx] if idx < len(row) else None
        if _is_nullish_conflict_key(val):
            predicates.append(sql_mod.SQL("{} IS NULL").format(sql_mod.Identifier(col)))
        else:
            predicates.append(
                sql_mod.SQL("{} = {}").format(
                    sql_mod.Identifier(col), sql_mod.Placeholder()
                )
            )
            values.append(unescape_wire_text(val))
    return predicates, values


def _redshift_filter_stale_lsn_rows(
    cursor: Any,
    sql_mod: Any,
    *,
    schema: str,
    table_name: str,
    target_cols: list[str],
    conflict_cols: list[str],
    batch: list[tuple] | list[list],
) -> list[Any]:
    from connectors.writer_common import DF_LSN_COL, compare_lsn

    conflict_idxs = [target_cols.index(c) for c in conflict_cols]
    lsn_idx = target_cols.index(DF_LSN_COL) if DF_LSN_COL in target_cols else None
    to_write: list[Any] = []
    for row in batch:
        if lsn_idx is not None:
            predicates, values = _conflict_key_sql_predicates(
                sql_mod, conflict_cols, conflict_idxs, row
            )
            where = sql_mod.SQL(" AND ").join(predicates)
            cursor.execute(
                sql_mod.SQL("SELECT {} FROM {}.{} WHERE {} LIMIT 1").format(
                    sql_mod.Identifier(DF_LSN_COL),
                    sql_mod.Identifier(schema),
                    sql_mod.Identifier(table_name),
                    where,
                ),
                values,
            )
            existing = cursor.fetchone()
            incoming_lsn = row[lsn_idx] if lsn_idx < len(row) else None
            if existing is not None and compare_lsn(incoming_lsn, existing[0]) <= 0:
                continue
        to_write.append(row)
    return to_write


def _redshift_merge_upsert(
    cursor: Any,
    sql_mod: Any,
    *,
    schema: str,
    table_name: str,
    target_cols: list[str],
    conflict_cols: list[str],
    batch: list[tuple] | list[list],
    copy_config: Any | None = None,
    s3_client: Any | None = None,
    job_id: str = "",
    dest_types: dict[str, str] | None = None,
    stage_format: str = "tsv",
) -> list[tuple] | list[list]:
    """Apply batch via native Redshift MERGE; return [] (nothing left to INSERT)."""
    to_write = _redshift_filter_stale_lsn_rows(
        cursor,
        sql_mod,
        schema=schema,
        table_name=table_name,
        target_cols=target_cols,
        conflict_cols=conflict_cols,
        batch=batch,
    )
    if not to_write:
        return []

    stage = f"_df_merge_stage_{abs(hash((schema, table_name, tuple(conflict_cols)))) % 10_000_000}"
    # Clone target shape — avoids inventing VARCHAR widths for SUPER/VARBYTE.
    cursor.execute(
        sql_mod.SQL("CREATE TEMP TABLE {} AS SELECT * FROM {}.{} WHERE 0=1").format(
            sql_mod.Identifier(stage),
            sql_mod.Identifier(schema),
            sql_mod.Identifier(table_name),
        )
    )
    insert_cols = sql_mod.SQL(", ").join(sql_mod.Identifier(c) for c in target_cols)
    placeholders = sql_mod.SQL(", ").join(sql_mod.Placeholder() for _ in target_cols)
    insert_sql = sql_mod.SQL("INSERT INTO {} ({}) VALUES ({})").format(
        sql_mod.Identifier(stage), insert_cols, placeholders
    )
    rows_out = []
    for row in to_write:
        rows_out.append(
            tuple(row[i] if i < len(row) else None for i in range(len(target_cols)))
        )
    batch_stage = _redshift_batch_stage(rows_out, stage_format) if copy_config is not None else ""
    if batch_stage:
        from connectors.redshift_copy import copy_redshift_rows_from_s3

        copy_redshift_rows_from_s3(
            cursor,
            schema="",
            table=stage,
            columns=target_cols,
            rows=rows_out,
            config=copy_config,
            s3_client=s3_client,
            job_id=job_id,
            dest_types=dest_types,
            stage_format=batch_stage,
        )
    else:
        cursor.executemany(insert_sql, rows_out)

    # Redshift MERGE: target without alias; source aliased as s.
    # NULL-safe ON (Airbyte destination-redshift class). Lattice is dest-owned
    # — never SET (Fivetran ``_fivetran_deleted=false`` hole).
    from services.mirror_engine import upsert_insert_columns, upsert_set_columns

    tgt = sql_mod.SQL("{}.{}").format(
        sql_mod.Identifier(schema), sql_mod.Identifier(table_name)
    )
    set_cols = upsert_set_columns(target_cols, conflict_cols)
    insert_cols_src = upsert_insert_columns(target_cols)
    insert_col_list = sql_mod.SQL(", ").join(
        sql_mod.Identifier(c) for c in insert_cols_src
    )
    insert_val_list = sql_mod.SQL(", ").join(
        sql_mod.SQL("s.{}").format(sql_mod.Identifier(c)) for c in insert_cols_src
    )
    on_parts = []
    for c in conflict_cols:
        col = sql_mod.Identifier(c)
        on_parts.append(
            sql_mod.SQL(
                "(({t}.{c} = s.{c}) OR ({t}.{c} IS NULL AND s.{c} IS NULL))"
            ).format(t=tgt, c=col)
        )
    on_sql = sql_mod.SQL(" AND ").join(on_parts)
    if set_cols:
        set_clause = sql_mod.SQL(", ").join(
            sql_mod.SQL("{} = s.{}").format(sql_mod.Identifier(c), sql_mod.Identifier(c))
            for c in set_cols
        )
        merge_sql = sql_mod.SQL(
            "MERGE INTO {} USING {} AS s ON {} "
            "WHEN MATCHED THEN UPDATE SET {} "
            "WHEN NOT MATCHED THEN INSERT ({}) VALUES ({})"
        ).format(
            tgt,
            sql_mod.Identifier(stage),
            on_sql,
            set_clause,
            insert_col_list,
            insert_val_list,
        )
    else:
        merge_sql = sql_mod.SQL(
            "MERGE INTO {} USING {} AS s ON {} "
            "WHEN NOT MATCHED THEN INSERT ({}) VALUES ({})"
        ).format(
            tgt, sql_mod.Identifier(stage), on_sql, insert_col_list, insert_val_list
        )
    cursor.execute(merge_sql)
    try:
        cursor.execute(sql_mod.SQL("DROP TABLE IF EXISTS {}").format(sql_mod.Identifier(stage)))
    except Exception as exc:
        logger.warning("Exception suppressed: %s", exc, exc_info=exc)
    # MERGE already wrote — caller must not INSERT again.
    return []


def _redshift_stage_delete(
    cursor: Any,
    sql_mod: Any,
    *,
    schema: str,
    table_name: str,
    target_cols: list[str],
    conflict_cols: list[str],
    batch: list[tuple] | list[list],
) -> list[tuple] | list[list]:
    """Stage batch keys and delete matches in one statement (txn-atomic)."""
    stage = f"_df_upsert_stage_{abs(hash((schema, table_name, tuple(conflict_cols)))) % 10_000_000}"
    conflict_idxs = [target_cols.index(c) for c in conflict_cols]

    # Filter stale LSN rows client-side first (same honesty as MERGE path).
    to_write = _redshift_filter_stale_lsn_rows(
        cursor,
        sql_mod,
        schema=schema,
        table_name=table_name,
        target_cols=target_cols,
        conflict_cols=conflict_cols,
        batch=batch,
    )
    if not to_write:
        return []

    for row in to_write:
        for col, idx in zip(conflict_cols, conflict_idxs):
            val = row[idx] if idx < len(row) else None
            if _is_nullish_conflict_key(val):
                raise ValueError(
                    f"Redshift upsert stage-delete refused null/empty conflict key "
                    f"{col!r} — NULL-safe join would mass-delete destination rows"
                )

    # Build TEMP table of conflict key columns only.
    col_defs = sql_mod.SQL(", ").join(
        sql_mod.SQL("{} VARCHAR(65535)").format(sql_mod.Identifier(c)) for c in conflict_cols
    )
    cursor.execute(
        sql_mod.SQL("CREATE TEMP TABLE {} ({})").format(sql_mod.Identifier(stage), col_defs)
    )
    insert_cols = sql_mod.SQL(", ").join(sql_mod.Identifier(c) for c in conflict_cols)
    placeholders = sql_mod.SQL(", ").join(sql_mod.Placeholder() for _ in conflict_cols)
    insert_sql = sql_mod.SQL("INSERT INTO {} ({}) VALUES ({})").format(
        sql_mod.Identifier(stage), insert_cols, placeholders
    )
    key_rows = []
    for row in to_write:
        key_rows.append(tuple(row[idx] if idx < len(row) else None for idx in conflict_idxs))
    cursor.executemany(insert_sql, key_rows)

    # Null-safe equality spelled without IS NOT DISTINCT FROM, which Redshift
    # lacks: trying it first aborted the transaction, so the fallback DELETE
    # failed "current transaction is aborted" (Redshift has no savepoints; R11).
    eq_pred = sql_mod.SQL(" AND ").join(
        sql_mod.SQL("(({t} = s.{c}) OR ({t} IS NULL AND s.{c} IS NULL))").format(
            t=sql_mod.Identifier(table_name, c), c=sql_mod.Identifier(c)
        )
        for c in conflict_cols
    )
    cursor.execute(
        sql_mod.SQL("DELETE FROM {}.{} USING {} AS s WHERE {}").format(
            sql_mod.Identifier(schema),
            sql_mod.Identifier(table_name),
            sql_mod.Identifier(stage),
            eq_pred,
        )
    )
    try:
        cursor.execute(sql_mod.SQL("DROP TABLE IF EXISTS {}").format(sql_mod.Identifier(stage)))
    except Exception as exc:
        logger.warning("Exception suppressed: %s", exc, exc_info=exc)
    return to_write


@dataclass
class WriteResult(_WriteResult):
    driver: str = "psycopg2"


def pg_type(inferred: str, engine: str = "postgresql") -> str:
    """Map logical type to Postgres or Redshift DDL (never invent Redshift JSONB).

    Honors Map physical stamps via materialize_dest_ddl — never REAL→DOUBLE etc.
    """
    db = "redshift" if (engine or "").lower() == "redshift" else "postgresql"
    return materialize_dest_ddl(db, inferred)


@dataclass
class _PgMaterializedBatch:
    """Map + quarantine + bind output for Postgres/Redshift writes."""

    mapped_rows: list[tuple]
    sparse_rows: list[tuple]
    transform_errors: list[str]
    rejected_details: list
    target_types: list[str]
    bind_types: list[str]
    rows_for_checksum: list[tuple]
    source_row_count: int = 0


def _pg_resolve_carriers(
    *,
    target_cols: list[str],
    dest_types: dict[str, str],
    logical_types: list[str],
    engine: str,
    allow_logical_fallback: bool = True,
) -> tuple[list[str], list[str]]:
    """Physical + bind DDL from dest carriers. Does not map a row."""
    from services.type_system import parse_enum_or_set_ordered_members

    target_types: list[str] = []
    for i, c in enumerate(target_cols):
        carrier = str(dest_types.get(c) or "").strip()
        if not carrier and allow_logical_fallback:
            carrier = str(logical_types[i] if i < len(logical_types) else "").strip()
        target_types.append(pg_type(carrier, engine=engine) if carrier else "")

    def _bind_ddl(idx: int) -> str:
        logical = logical_types[idx] if idx < len(logical_types) else ""
        target = target_types[idx] if idx < len(target_types) else ""
        if logical and parse_enum_or_set_ordered_members(logical) is not None:
            return logical
        logical_u = (logical or "").strip().upper()
        if logical_u in {"ROWVERSION", "HIERARCHYID", "SQL_VARIANT", "ROWID", "UROWID"}:
            return logical
        return target or logical

    bind_types = [_bind_ddl(i) for i in range(len(target_cols))]
    return target_types, bind_types


def _pg_coerce_bytea_rows(
    rows: list[tuple],
    target_types: list[str],
) -> list[tuple]:
    if not rows or not any(t == "BYTEA" for t in target_types):
        return rows
    from connectors.sql_bind import coerce_binary_wire
    from services.value_serializer import is_missing_sentinel

    bytea_positions = [i for i, t in enumerate(target_types) if t == "BYTEA"]

    def _coerce_bytea_row(row: tuple) -> tuple:
        row_list = list(row)
        for idx in bytea_positions:
            val = row_list[idx]
            if is_missing_sentinel(val) or val is None:
                continue
            row_list[idx] = coerce_binary_wire(val)
        return tuple(row_list)

    return [_coerce_bytea_row(row) for row in rows]


def _pg_map_kwargs(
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
        "dest_kind": "postgresql",
        "destination_pk_columns": list(destination_pk_columns or []) or None,
        "destination_column_nullability": destination_column_nullability,
        "empty_cells_as_null": bool(empty_cells_as_null),
        "records": records,
        "source_spool": source_spool,
        "extra": extra,
        "batch_size": materialize_batch,
    }


def _pg_finish_mapped_bundle(
    bundle: Any,
    *,
    target_cols: list[str],
    dest_types: dict[str, str],
    logical_types: list[str],
    policy: Any,
    engine: str,
    conflict_columns: list[str] | None,
    write_mode: str,
    mappings: list,
    allow_logical_fallback: bool = True,
    bind_types: list[str] | None = None,
) -> Any:
    """Quarantine + in-bundle dedupe + bind one bundle. Peak RAM is this bundle."""
    from connectors.sql_write_materialize import finish_sql_mapped_bundle
    from connectors.writer_common import (
        combined_mapped_rows_for_checksum,
        materialize_missing_as_null_for_dense_write,
    )

    dest_db = (
        "redshift"
        if str(engine or "").startswith("redshift")
        or str(engine or "") in {"amazon_redshift", "redshift_serverless"}
        else "postgresql"
    )
    dialect_label = "Redshift" if dest_db == "redshift" else "PostgreSQL"
    target_types, resolved_bind = _pg_resolve_carriers(
        target_cols=target_cols,
        dest_types=dest_types,
        logical_types=logical_types,
        engine=engine,
        allow_logical_fallback=allow_logical_fallback,
    )
    if bind_types is None:
        bind_types = resolved_bind
    finished = finish_sql_mapped_bundle(
        bundle,
        target_cols=target_cols,
        target_types=target_types,
        policy=policy,
        dialect_label=dialect_label,
        dest_db=dest_db,
        mappings=mappings,
        write_mode=write_mode,
        conflict_columns=conflict_columns,
    )
    finished.dense_rows = _pg_coerce_bytea_rows(finished.dense_rows, target_types)
    finished.sparse_rows = _pg_coerce_bytea_rows(finished.sparse_rows, target_types)
    finished.dense_rows = bind_sql_mapped_rows_with_quarantine(
        finished.dense_rows,
        target_cols,
        bind_types,
        finished.rejected_details,
        policy,
        engine="postgresql",
        dialect_label="PostgreSQL",
        mappings=mappings,
        row_numbers=finished.dense_row_numbers or None,
    )
    finished.sparse_rows = bind_sql_mapped_rows_with_quarantine(
        finished.sparse_rows,
        target_cols,
        bind_types,
        finished.rejected_details,
        policy,
        engine="postgresql",
        dialect_label="PostgreSQL",
        mappings=mappings,
        row_numbers=finished.sparse_row_numbers or None,
    )
    finished.dense_rows = materialize_missing_as_null_for_dense_write(finished.dense_rows)
    finished.checksum_rows = combined_mapped_rows_for_checksum(
        finished.dense_rows, finished.sparse_rows
    )
    finished.target_types = target_types
    finished.bind_types = list(bind_types)
    return finished


def iter_pg_finished_bundles(
    *,
    headers: list[str],
    data_rows: list,
    mappings: list,
    target_cols: list[str],
    column_types: dict[str, str] | None,
    dest_types: dict[str, str],
    logical_types: list[str],
    policy: Any,
    engine: str,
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
    bind_types: list[str] | None = None,
) -> Any:
    """Yield finished PG/Redshift bundles. Caller writes and drops each one."""
    from connectors.sql_write_materialize import iter_finished_sql_bundles

    def _finish(bundle):
        return _pg_finish_mapped_bundle(
            bundle,
            target_cols=target_cols,
            dest_types=dest_types,
            logical_types=logical_types,
            policy=policy,
            engine=engine,
            conflict_columns=conflict_columns,
            write_mode=write_mode,
            mappings=mappings,
            allow_logical_fallback=allow_logical_fallback,
            bind_types=bind_types,
        )

    yield from iter_finished_sql_bundles(
        finish=_finish,
        **_pg_map_kwargs(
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
def _pg_scan_finished_bundles(**kwargs: Any) -> Any:
    """Map + finish every bundle, keep rejects, discard accepted tuples."""
    from connectors.sql_write_materialize import SqlWriteAccumulator

    target_cols = kwargs["target_cols"]
    dest_types = kwargs["dest_types"]
    engine = str(kwargs.get("engine") or "postgresql")
    dest_db = (
        "redshift"
        if engine.startswith("redshift") or engine in {"amazon_redshift", "redshift_serverless"}
        else "postgresql"
    )
    acc = SqlWriteAccumulator(
        target_cols=target_cols,
        dest_db_type=dest_db,
        dest_types=dest_types if isinstance(dest_types, dict) else {},
        dialect_label="Redshift" if dest_db == "redshift" else "PostgreSQL",
    )
    source_row_count = 0
    target_types: list[str] = []
    bind_types: list[str] = []
    for finished in iter_pg_finished_bundles(**kwargs):
        acc.note_rejects(finished.rejected_details, finished.transform_errors)
        source_row_count = finished.source_row_count
        target_types = finished.target_types
        bind_types = finished.bind_types
        del finished
    acc.stop_writing()
    return acc, source_row_count, target_types, bind_types


def _pg_materialize_mapped_batch(
    *,
    headers: list[str],
    data_rows: list,
    mappings: list,
    target_cols: list[str],
    column_types: dict[str, str] | None,
    dest_types: dict[str, str],
    logical_types: list[str],
    policy: Any,
    engine: str,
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
) -> _PgMaterializedBatch:
    """Build mapped rows against ``dest_types`` then quarantine/bind.

    STRUCT flatten/explode streams through ``SourceRowSpool``. Each bundle is
    finished independently (in-bundle last-write-wins) then concatenated so
    existing unit tests that inspect ``.mapped_rows`` stay green. The write
    loop must call :func:`iter_pg_finished_bundles` instead of this helper —
    concatenating here is the retain contract, not the production RAM path.
    """
    mapped_rows: list[tuple] = []
    sparse_rows: list[tuple] = []
    transform_errors: list[str] = []
    rejected_details: list = []
    rows_for_checksum: list[tuple] = []
    source_row_count = 0
    target_types, bind_types = _pg_resolve_carriers(
        target_cols=target_cols,
        dest_types=dest_types,
        logical_types=logical_types,
        engine=engine,
        allow_logical_fallback=allow_logical_fallback,
    )
    for finished in iter_pg_finished_bundles(
        headers=headers,
        data_rows=data_rows,
        mappings=mappings,
        target_cols=target_cols,
        column_types=column_types,
        dest_types=dest_types,
        logical_types=logical_types,
        policy=policy,
        engine=engine,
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
    ):
        mapped_rows.extend(finished.dense_rows)
        sparse_rows.extend(finished.sparse_rows)
        rows_for_checksum.extend(finished.checksum_rows)
        transform_errors.extend(finished.transform_errors)
        rejected_details.extend(finished.rejected_details)
        source_row_count = finished.source_row_count
        target_types = finished.target_types
        bind_types = finished.bind_types
        del finished
    return _PgMaterializedBatch(
        mapped_rows=mapped_rows,
        sparse_rows=sparse_rows,
        transform_errors=list(transform_errors or []),
        rejected_details=rejected_details,
        target_types=target_types,
        bind_types=bind_types,
        rows_for_checksum=rows_for_checksum,
        source_row_count=source_row_count,
    )


def _escape_copy_text(text: str) -> str:
    """Escape one field for ``COPY ... WITH (FORMAT text)``.

    COPY reads backslash sequences in its input, so every backslash a value
    carries has to be doubled before the delimiter and newline escapes are
    added. Applying this to *all* field text — rather than per type — is what
    keeps the rule from being forgotten by whichever branch renders next.
    """
    return (
        text.replace("\\", "\\\\")
        .replace("\t", "\\t")
        .replace("\n", "\\n")
        .replace("\r", "\\r")
    )


def _copy_text_value(value: Any) -> str:
    from services.value_serializer import is_reader_null_cell

    # Dense COPY: reader-null / Missing → SQL NULL (never bind sentinel text).
    if is_reader_null_cell(value):
        return "\\N"
    if isinstance(value, bool):
        # PostgreSQL's canonical boolean text. A boolean column reads it the
        # same as 't'; a text column (a source field that is not boolean in
        # every row) keeps a real boolean distinct from the string 't' — the
        # bind path already lands 'true' there (boolean::text).
        return "true" if value else "false"
    if isinstance(value, (dict, list)):
        # json.dumps escapes backslashes for JSON; COPY would then eat that
        # escape and hand jsonb a different string — "C:\\temp" arrives as
        # "C:\temp", whose \t jsonb reads as a tab. Where the leftover escape is
        # not valid JSON at all the row is rejected outright.
        # Document numbers stay numbers — a Decimal leaf is not a string
        # (``{"pi": 3.14}`` must not write ``{"pi": "3.14"}``, D74).
        from services.value_serializer import json_document_text

        raw = json_document_text(value)
    elif isinstance(value, (bytes, bytearray, memoryview)):
        # ``\x`` is COPY's hex character escape, so an unescaped
        # ``\x68656c6c6f`` is consumed as the byte 0x68 plus the literal text
        # "656c6c6f" and b"hello" lands as b"h656c6c6f". Escaped, COPY emits the
        # field ``\x68656c6c6f``, which bytea parses as hex.
        raw = "\\x" + bytes(value).hex()
    elif isinstance(value, Decimal):
        from services.value_serializer import safe_decimal_text

        # Dest-canonical text — str(Decimal("1E+2")) is "1E+2" so COPY and
        # parameter binds checksum-diverged after extract emits 100.
        return safe_decimal_text(value) or str(value)
    elif isinstance(value, (int, float)):
        return str(value)
    else:
        raw = str(value)
    return _escape_copy_text(raw)



def _redshift_batch_stage(rows: list, requested: str) -> str:
    """:func:`connectors.redshift_copy.redshift_batch_stage_format` (lazy import: no cycle).

    ``""`` means the batch cannot be staged (no pyarrow for the Parquet the
    batch needs): the caller INSERTs and this logs the performance warning.
    """
    from connectors.redshift_copy import REDSHIFT_INSERT_FALLBACK_WARNING, redshift_batch_stage_format

    stage = redshift_batch_stage_format(rows, requested)
    if not stage:
        logger.warning(REDSHIFT_INSERT_FALLBACK_WARNING)
    return stage


def _copy_buffer():
    """Memory-bounded buffer for COPY — spills to disk when wide batches exceed 1 MiB."""
    return tempfile.SpooledTemporaryFile(max_size=1 * 1024 * 1024, mode="w+", encoding="utf-8", newline="")

def _copy_rows(cur, schema: str, table_name: str, columns: list[str], rows: list[tuple]) -> None:
    from psycopg2 import sql
    from services.null_marker_guard import refuse_unbound_marker

    refuse_unbound_marker(rows, columns, table=table_name, copy_mode=True)  # no undecoded escape

    cols_sql = sql.SQL(", ").join(map(sql.Identifier, columns))
    copy_sql = sql.SQL("COPY {}.{} ({}) FROM STDIN WITH (FORMAT text, DELIMITER E'\\t', NULL '\\N')").format(
        sql.Identifier(schema),
        sql.Identifier(table_name),
        cols_sql,
    )
    buf = _copy_buffer()
    try:
        for row in rows:
            buf.write("\t".join(_copy_text_value(v) for v in row))
            buf.write("\n")
        buf.seek(0)
        cur.copy_expert(copy_sql, buf)
    finally:
        buf.close()


def _copy_rows_temp(cur, table_name: str, columns: list[str], rows: list[tuple]) -> None:
    """COPY into a session TEMP table (unqualified identifier)."""
    from psycopg2 import sql
    from services.null_marker_guard import refuse_unbound_marker

    refuse_unbound_marker(rows, columns, table=table_name, copy_mode=True)  # no undecoded escape

    cols_sql = sql.SQL(", ").join(map(sql.Identifier, columns))
    copy_sql = sql.SQL(
        "COPY {} ({}) FROM STDIN WITH (FORMAT text, DELIMITER E'\\t', NULL '\\N')"
    ).format(sql.Identifier(table_name), cols_sql)
    buf = _copy_buffer()
    try:
        for row in rows:
            buf.write("\t".join(_copy_text_value(v) for v in row))
            buf.write("\n")
        buf.seek(0)
        cur.copy_expert(copy_sql, buf)
    finally:
        buf.close()


def _execute_values_insert(cur, insert_sql: Any, rows: list[tuple] | list[list], *, page_size: int = 1000) -> None:
    """Bulk INSERT via ``execute_values`` (one round-trip per page, not per row)."""
    from services.null_marker_guard import refuse_unbound_marker

    refuse_unbound_marker(rows)  # a NULL marker is never bound as text
    try:
        from psycopg2.extras import execute_values
    except ImportError:
        cur.executemany(insert_sql, rows)
        return
    # ``execute_values`` expects ``INSERT ... VALUES %s`` template form.
    sql_text = insert_sql.as_string(cur) if hasattr(insert_sql, "as_string") else str(insert_sql)
    # Convert ``VALUES (%s, %s, ...)`` → ``VALUES %s`` for execute_values.
    marker = " VALUES "
    idx = sql_text.upper().rfind(marker)
    if idx < 0:
        cur.executemany(insert_sql, rows)
        return
    template_sql = sql_text[: idx + len(marker)] + "%s"
    # Strip trailing ON CONFLICT clause for the values template — keep it after %s.
    on_conflict = ""
    upper = sql_text.upper()
    oc_idx = upper.find(" ON CONFLICT ")
    if oc_idx > idx:
        on_conflict = " " + sql_text[oc_idx:].strip()
        # Rebuild: INSERT ... VALUES %s ON CONFLICT ...
        head = sql_text[:idx + len(marker)]
        template_sql = head + "%s" + on_conflict
    execute_values(cur, template_sql, rows, page_size=page_size)


def _copy_upsert_batch(
    cur: Any,
    sql_mod: Any,
    *,
    schema: str,
    table_name: str,
    target_cols: list[str],
    conflict_cols: list[str],
    batch: list[tuple] | list[list],
    insert_sql: Any,
) -> int:
    """Stage via COPY into a TEMP table, then INSERT…ON CONFLICT from the stage.

    Avoids per-row RTTs on upsert paths while preserving conflict semantics.
    Falls back to ``execute_values`` when COPY staging is unavailable.
    """
    import uuid

    if not batch or not conflict_cols:
        if batch:
            _execute_values_insert(cur, insert_sql, [tuple(r) for r in batch])
        return len(batch)

    # Per-call UUID so a failed prior stage left on a reused session cannot collide.
    stage = f"_df_copy_ups_{uuid.uuid4().hex[:16]}"
    savepoint = sql_mod.Identifier(f"{stage}_sp")
    cur.execute(sql_mod.SQL("SAVEPOINT {}").format(savepoint))
    try:
        cur.execute(
            sql_mod.SQL("CREATE TEMP TABLE {} AS SELECT * FROM {}.{} WHERE 0=1").format(
                sql_mod.Identifier(stage),
                sql_mod.Identifier(schema),
                sql_mod.Identifier(table_name),
            )
        )
        _copy_rows_temp(cur, stage, target_cols, [tuple(r) for r in batch])
        col_list = sql_mod.SQL(", ").join(sql_mod.Identifier(c) for c in target_cols)
        conflict = sql_mod.SQL(", ").join(sql_mod.Identifier(c) for c in conflict_cols)
        from services.mirror_engine import upsert_set_columns

        update_cols = upsert_set_columns(target_cols, conflict_cols)
        if update_cols:
            set_clause = sql_mod.SQL(", ").join(
                sql_mod.SQL("{} = EXCLUDED.{}").format(
                    sql_mod.Identifier(c), sql_mod.Identifier(c)
                )
                for c in update_cols
            )
            merge = sql_mod.SQL(
                "INSERT INTO {}.{} ({}) SELECT {} FROM {} "
                "ON CONFLICT ({}) DO UPDATE SET {}"
            ).format(
                sql_mod.Identifier(schema),
                sql_mod.Identifier(table_name),
                col_list,
                col_list,
                sql_mod.Identifier(stage),
                conflict,
                set_clause,
            )
        else:
            merge = sql_mod.SQL(
                "INSERT INTO {}.{} ({}) SELECT {} FROM {} "
                "ON CONFLICT ({}) DO NOTHING"
            ).format(
                sql_mod.Identifier(schema),
                sql_mod.Identifier(table_name),
                col_list,
                col_list,
                sql_mod.Identifier(stage),
                conflict,
            )
        cur.execute(merge)
        cur.execute(sql_mod.SQL("DROP TABLE IF EXISTS {}").format(sql_mod.Identifier(stage)))
    except Exception as exc:
        try:
            cur.execute(sql_mod.SQL("ROLLBACK TO SAVEPOINT {}").format(savepoint))
        except Exception as recovery_exc:
            raise exc from recovery_exc
        try:
            _execute_values_insert(cur, insert_sql, [tuple(r) for r in batch])
        except Exception as fallback_exc:
            fallback = str(fallback_exc).lower()
            if "current transaction is aborted" in fallback or "infailedsqltransaction" in fallback:
                raise exc from fallback_exc
            raise
    cur.execute(sql_mod.SQL("RELEASE SAVEPOINT {}").format(savepoint))
    return len(batch)


def _open_pg(
    *,
    host: str,
    port: int,
    database: str,
    username: str,
    password: str,
    connection_string: str,
    ssl: bool,
):
    conn = get_connection(
        host=host,
        port=port,
        database=database,
        username=username,
        password=password,
        connection_string=connection_string,
        ssl=ssl,
    )
    conn.autocommit = False
    return conn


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
    connection: Any | None = None,
    close_connection: bool | None = None,
    connection_holder: dict[str, Any] | None = None,
    **_kwargs: Any,
) -> WriteResult:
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
    # Shared connection (stream reuse): default to not closing the caller's conn.
    if close_connection is None:
        close_connection = connection is None
    # Prefer explicit holder; also accept kwargs for older call sites.
    if connection_holder is None:
        raw_holder = _kwargs.get("connection_holder")
        connection_holder = raw_holder if isinstance(raw_holder, dict) else None
    if importlib.util.find_spec("psycopg2") is None:
        from connectors.driver_guard import require_driver, stub_writes_allowed
        from connectors.stub_writer import simulate_stub_write

        if not stub_writes_allowed():
            return WriteResult(
                ok=False, rows_written=0, table_name=table_name, target_schema=schema or "public",
                checksum="", chunks_completed=0,
                error=require_driver("psycopg2", "psycopg2-binary"),
                driver="none",
            )
        _stub_rows = data_rows
        if not _stub_rows and isinstance(_kwargs.get("records"), list):
            _stub_rows = [list(r.values()) for r in _kwargs["records"]]
        rows, checksum, chunks = simulate_stub_write(
            data_rows=_stub_rows, table_name=table_name, target_schema=schema or "public",
            on_checkpoint=on_checkpoint,
        )
        return WriteResult(
            ok=True, rows_written=rows, table_name=table_name, target_schema=schema or "public",
            checksum=checksum, chunks_completed=chunks, driver="stub",
        )

    from psycopg2 import sql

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
    _pg_family_engine = str(_kwargs.get("engine") or _kwargs.get("db_type") or "postgresql")
    target_cols, logical_types = resolve_target_columns(
        mappings,
        column_types,
        preserve_case=True,
        sample_values_by_source=batch_samples,
        table_exists=False if create_table else None,
        # G11: Redshift shares this writer but names (and folds) columns by its own rules.
        dest_db=_pg_family_engine,
        identifier=writer_identifier(_pg_family_engine, preserve_case=True),
    )
    if not target_cols:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table_name,
            target_schema=schema or "public",
            checksum="",
            chunks_completed=0,
            error="No column mappings",
        )

    # GENERATED ALWAYS must not appear in INSERT — DB assigns values.
    from connectors.writer_common import omit_generated_always_columns

    target_cols, logical_types, _, _omitted_identity = omit_generated_always_columns(
        target_cols, logical_types, []
    )
    if not target_cols:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table_name,
            target_schema=schema or "public",
            checksum="",
            chunks_completed=0,
            error="All mapped columns are GENERATED ALWAYS — nothing to insert",
        )

    # Normalize upsert identity onto Map targets (casefold + refuse partial composite).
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
                target_schema=schema or "public",
                checksum="",
                chunks_completed=0,
                error=str(exc),
            )

    from connectors.sql_identifiers import split_qualified_table

    schema, table_name = split_qualified_table(table_name, schema or "public")
    schema = schema or "public"
    table_name = sanitize_identifier(table_name, preserve_case=True)
    engine = str(_kwargs.get("engine") or _kwargs.get("db_type") or "postgresql").lower()
    # Prefer Studio-probed live DDL over Map stamps (BOOLEAN→VARCHAR invent cliff).
    from connectors.writer_common import resolve_studio_or_map_dest_types

    live_dest = _kwargs.get("destination_column_types")
    dest_types, studio_err = resolve_studio_or_map_dest_types(
        target_cols,
        mappings,
        column_types,
        logical_types=logical_types,
        studio_types=live_dest if isinstance(live_dest, dict) else None,
        product="PostgreSQL",
        dest_db="redshift" if engine == "redshift" else "postgresql",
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

    # Partial Studio: defer Map + strict abort until live DDL rematerialize
    # (Map-blank invent must not fail batches that succeed against physical carriers).
    # Matches generic_sql / BigQuery. Create-new already refused below on studio_err.
    transform_errors: list[str] = []
    rejected_details: list = []
    target_types, bind_types = _pg_resolve_carriers(
        target_cols=target_cols,
        dest_types=dest_types if isinstance(dest_types, dict) else {},
        logical_types=logical_types,
        engine=engine,
        allow_logical_fallback=True,
    )
    rejected_rows = 0
    coerced_null_rows = 0
    source_row_count = int(getattr(spool, "row_count", 0) or 0)
    scanned_dest_sig: tuple[str, ...] | None = None
    write_acc = SqlWriteAccumulator(
        target_cols=target_cols,
        dest_db_type="redshift" if engine.startswith("redshift") else "postgresql",
        dest_types=dest_types if isinstance(dest_types, dict) else {},
        dialect_label="Redshift" if engine.startswith("redshift") else "PostgreSQL",
    )
    # Strict-policy abort withheld from the Map-projected pass until live DDL
    # either confirms it or rematerializes it away.
    deferred_map_abort: str | None = None
    _pg_finish_kwargs = dict(
        headers=headers,
        data_rows=data_rows,
        mappings=mappings,
        target_cols=target_cols,
        column_types=column_types,
        dest_types=dest_types,
        logical_types=logical_types,
        policy=policy,
        engine=engine,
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
    )
    if not studio_err and policy == "fail":
        # Scan without retaining accepted tuples so public proxies are not
        # opened when Map/live types already refuse the batch.
        scan_acc, source_row_count, target_types, bind_types = _pg_scan_finished_bundles(
            **_pg_finish_kwargs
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
        # Live carriers are not final either while backfill may still widen
        # them in setup: a value that overflows today's NUMERIC(8,2) fits the
        # NUMERIC(12,2) the source grew to, and the widen runs before any row.
        if _map_abort and (
            not isinstance(dest_types, LiveDestTypes) or backfill_new_fields
        ):
            deferred_map_abort = _map_abort
            _map_abort = None
        if _map_abort:
            _cleanup_spool()
            return WriteResult(
                ok=False,
                rows_written=0,
                table_name=table_name,
                target_schema=schema,
                checksum="",
                chunks_completed=0,
                error=_map_abort or f"Transform errors: {'; '.join(transform_errors[:3])}",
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
    proxy_dest = is_public_proxy_host(host) or is_public_proxy_host(connection_string)
    # Chunked COPY (PROXY_CHUNK_SIZE / CHUNK_SIZE) + per-chunk commit + ledger
    # resume. Blanket proxy COPY-off forced executemany at ~1k rows and made
    # 1M CSV→PG loads look like multi-hour jobs vs competitors using COPY.
    use_copy = (
        write_mode == "insert"
        and not conflict_columns
        and not any(t == "BYTEA" for t in target_types)
        and port != 5439
    )
    redshift_copy_cfg = None
    redshift_copy_warning = ""
    redshift_stage_format = "tsv"
    if engine in {"redshift", "amazon_redshift", "redshift_serverless"}:
        from connectors.redshift_copy import (
            resolve_redshift_copy_config,
            resolve_redshift_stage_format,
            should_use_redshift_s3_copy_for_insert,
        )

        extra = _kwargs.get("dest_extra") if isinstance(_kwargs.get("dest_extra"), dict) else {}
        redshift_stage_format = resolve_redshift_stage_format(extra)
        try:
            redshift_copy_cfg = resolve_redshift_copy_config(extra)
        except ValueError as exc:
            _cleanup_spool()
            return WriteResult(
                ok=False,
                rows_written=0,
                table_name=table_name,
                target_schema=schema,
                checksum="",
                chunks_completed=0,
                error=str(exc),
            )
        if redshift_copy_cfg is None:
            redshift_copy_warning = (
                "Redshift bulk COPY FROM S3 is available when staging_bucket and "
                "iam_role are set; this load uses the PostgreSQL-wire insert path."
            )
            transform_errors.append(redshift_copy_warning)
    use_redshift_s3_copy = should_use_redshift_s3_copy_for_insert(
        copy_config=redshift_copy_cfg,
        write_mode=write_mode,
        conflict_columns=conflict_columns,
        row_count=total,
    ) if engine in {"redshift", "amazon_redshift", "redshift_serverless"} else False
    load_method = (
        "s3_copy" if use_redshift_s3_copy else ("copy" if use_copy else "insert")
    )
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

    def _held_overwrite():
        from connectors.write_resilience import overwrite_transaction_for

        return overwrite_transaction_for(conn)

    def _build_insert():
        placeholders = sql.SQL(", ").join(sql.Placeholder() * len(target_cols))
        # Redshift: no ON CONFLICT — plain INSERT after delete-by-key (see chunk loop).
        if (
            write_mode == "upsert"
            and conflict_columns
            and uses_pg_on_conflict_upsert(engine)
        ):
            conflict = [c for c in conflict_columns if c in target_cols]
            if conflict:
                from services.mirror_engine import upsert_set_columns

                update_cols = upsert_set_columns(target_cols, conflict)
                if update_cols:
                    set_clause = sql.SQL(", ").join(
                        sql.SQL("{} = EXCLUDED.{}").format(
                            sql.Identifier(c), sql.Identifier(c)
                        )
                        for c in update_cols
                    )
                    if DF_LSN_COL in target_cols:
                        return sql.SQL(
                            "INSERT INTO {}.{} ({}) VALUES ({}) ON CONFLICT ({}) "
                            "DO UPDATE SET {} WHERE {}"
                        ).format(
                            sql.Identifier(schema),
                            sql.Identifier(table_name),
                            sql.SQL(", ").join(map(sql.Identifier, target_cols)),
                            placeholders,
                            sql.SQL(", ").join(map(sql.Identifier, conflict)),
                            set_clause,
                            sql.SQL(
                                postgres_lsn_update_guard_sql(
                                    table_name,
                                    allow_equal_lsn=bool(_kwargs.get("allow_equal_lsn")),
                                )
                            ),
                        )
                    return sql.SQL(
                        "INSERT INTO {}.{} ({}) VALUES ({}) ON CONFLICT ({}) DO UPDATE SET {}"
                    ).format(
                        sql.Identifier(schema),
                        sql.Identifier(table_name),
                        sql.SQL(", ").join(map(sql.Identifier, target_cols)),
                        placeholders,
                        sql.SQL(", ").join(map(sql.Identifier, conflict)),
                        set_clause,
                    )
                return sql.SQL(
                    "INSERT INTO {}.{} ({}) VALUES ({}) ON CONFLICT ({}) DO NOTHING"
                ).format(
                    sql.Identifier(schema),
                    sql.Identifier(table_name),
                    sql.SQL(", ").join(map(sql.Identifier, target_cols)),
                    placeholders,
                    sql.SQL(", ").join(map(sql.Identifier, conflict)),
                )
        return sql.SQL("INSERT INTO {}.{} ({}) VALUES ({})").format(
            sql.Identifier(schema),
            sql.Identifier(table_name),
            sql.SQL(", ").join(map(sql.Identifier, target_cols)),
            placeholders,
        )

    def _reconnect():
        nonlocal conn, cur, close_connection
        # A socket that died mid-transaction leaves SQLAlchemy unable to
        # reconnect until this transaction is rolled back (D406).
        from connectors.write_resilience import rollback_pending_transaction

        rollback_pending_transaction(conn)
        # Drop the dead handle.
        close_quietly(conn)
        conn = _open_pg(
            host=host,
            port=port,
            database=database,
            username=username,
            password=password,
            connection_string=connection_string,
            ssl=ssl,
        )
        if connection_holder is not None:
            # Hand the replacement back to the stream so later chunks reuse it
            # and we do not close the live socket at the end of this write.
            connection_holder["conn"] = conn
            close_connection = False
        else:
            close_connection = True
        cur = conn.cursor()

    additive_refuse: str | None = None

    def _run_setup(cursor) -> None:
        nonlocal target_types, additive_refuse
        # The chunk ledger is ``_dataflow_write_*`` in this schema. Creating it
        # before the schema exists fails the job after preflight already passed.
        if schema:
            cursor.execute(
                sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema))
            )
        if use_ledger:
            ensure_raw_write_ledger(cursor, dialect="postgresql", schema=schema)
        # None = existence never established; only a proven False allows the
        # orphan-rollback registration below to drop the object. Declared at
        # write scope: the upsert unique-key check below reads it on the
        # create_table=False path too (operator's existing table).
        pg_table_existed: bool | None = None
        if create_table:
            if engine not in {"redshift", "amazon_redshift", "redshift_serverless"}:
                from services.type_system import collect_pg_enum_prerequisites

                for stmt in collect_pg_enum_prerequisites(logical_types):
                    cursor.execute(stmt)
                from connectors.pgvector_extension import ensure_vector_extension

                ensure_vector_extension(cursor, target_types, engine=engine)  # R11
            fidelity_plan = None
            from services.schema_fidelity import (
                create_key_inputs,
                empty_unsupported_report,
                render_create_column_defs,
                resolve_create_fidelity_plan,
            )

            try:
                # A refused fidelity CREATE is rolled back before the types-only
                # fallback runs; otherwise the fallback failed "aborted" (R11).
                with pg_savepoint(cursor, engine=engine, label="schema fidelity CREATE"):
                    # Probe existence so we do not claim PK carry on IF NOT EXISTS no-op.
                    cursor.execute(
                        """
                        SELECT 1 FROM information_schema.tables
                        WHERE table_schema = %s AND table_name = %s
                        LIMIT 1
                        """,
                        (schema, table_name),
                    )
                    pg_table_existed = cursor.fetchone() is not None
                    from services.physical_placement_ddl import (
                        list_destination_tablespaces,
                    )

                    fidelity_plan = resolve_create_fidelity_plan(
                        source_schema_catalog=_kwargs.get("source_schema_catalog"),
                        mappings=mappings,
                        target_columns=target_cols,
                        target_types=target_types,
                        dest_dialect="postgresql",
                        table_already_exists=pg_table_existed,
                        dest_table=table_name,
                        dest_schema=schema,
                        dest_tablespaces=list_destination_tablespaces(
                            "postgresql", cursor
                        ),
                        **create_key_inputs(write_mode=write_mode, conflict_columns=conflict_columns, carry_source_keys=bool(_kwargs.get("carry_source_keys"))),
                    )
                    if fidelity_plan.column_renames and fidelity_plan.dest_columns:
                        target_cols[:] = list(fidelity_plan.dest_columns)
                    body = render_create_column_defs(
                        columns=target_cols,
                        types=target_types,
                        plan=(None if pg_table_existed else fidelity_plan),
                        dialect="postgresql",
                    )
                    if not pg_table_existed:
                        from services.overwrite_keep import append_kept_column_sql

                        body = append_kept_column_sql(
                            body,
                            list(_kwargs.get("preserve_columns") or []),
                            dialect="postgresql",
                            existing=list(target_cols),
                        )
                    # Placement (PARTITION BY / TABLESPACE) is part of the CREATE
                    # itself — a table cannot be partitioned after the fact.
                    cursor.execute(
                        sql.SQL("CREATE TABLE IF NOT EXISTS {}.{} ({}) {}").format(
                            sql.Identifier(schema),
                            sql.Identifier(table_name),
                            sql.SQL(body),
                            sql.SQL(fidelity_plan.create_suffix or ""),
                        )
                    )
                    from services.schema_fidelity import apply_post_create_sql

                    # A refused CREATE INDEX must not abort the load or leave the
                    # certificate claiming an index the destination does not have;
                    # each statement gets its own savepoint.
                    def _run_post_create(stmt: str) -> None:
                        cursor.execute("SAVEPOINT df_post_create")
                        try:
                            cursor.execute(stmt)
                        except Exception:
                            cursor.execute("ROLLBACK TO SAVEPOINT df_post_create")
                            raise
                        cursor.execute("RELEASE SAVEPOINT df_post_create")

                    apply_post_create_sql(fidelity_plan, _run_post_create)
                    from services.schema_fidelity import (
                        certify_placement_on_destination,
                    )

                    certify_placement_on_destination(
                        fidelity_plan,
                        dialect="postgresql",
                        cursor=cursor,
                        schema=schema,
                        table=table_name,
                    )
                    from services.identity_carry import psycopg2_fetchall
                    from services.schema_fidelity import (
                        certify_identity_on_destination,
                    )

                    certify_identity_on_destination(
                        fidelity_plan,
                        dialect="postgresql",
                        schema=schema,
                        table=table_name,
                        fetchall=psycopg2_fetchall(cursor),
                    )
                    from services.schema_fidelity import (
                        certify_collation_on_destination,
                    )

                    certify_collation_on_destination(
                        fidelity_plan,
                        dialect="postgresql",
                        schema=schema,
                        table=table_name,
                        fetchall=psycopg2_fetchall(cursor),
                    )
                    from services.schema_fidelity import (
                        certify_structure_on_destination,
                    )

                    certify_structure_on_destination(
                        fidelity_plan,
                        dialect="postgresql",
                        schema=schema,
                        table=table_name,
                        fetchall=psycopg2_fetchall(cursor),
                    )
                    _kwargs["_schema_fidelity_report"] = fidelity_plan.report.to_dict()
            except Exception as exc:
                logger.warning(
                    "PostgreSQL schema fidelity plan failed; falling back to types-only CREATE: %s",
                    exc,
                )
                col_defs = sql.SQL(", ").join(
                    sql.SQL("{} {}").format(sql.Identifier(c), sql.SQL(t))
                    for c, t in zip(target_cols, target_types)
                )
                if not pg_table_existed:
                    have = {str(c).casefold() for c in target_cols}
                    extras = []
                    for col in list(_kwargs.get("preserve_columns") or []):
                        if not isinstance(col, dict):
                            continue
                        name = str(col.get("name") or "").strip()
                        if not name or name.casefold() in have:
                            continue
                        ddl = str(col.get("ddl_type") or "text").strip() or "text"
                        extras.append(
                            sql.SQL("{} {} NULL").format(
                                sql.Identifier(name), sql.SQL(ddl)
                            )
                        )
                        have.add(name.casefold())
                    if extras:
                        col_defs = sql.SQL(", ").join([col_defs, *extras])
                cursor.execute(
                    sql.SQL("CREATE TABLE IF NOT EXISTS {}.{} ({})").format(
                        sql.Identifier(schema),
                        sql.Identifier(table_name),
                        col_defs,
                    )
                )
                # Never silence a types-only fallback — Property 6 certificate required.
                _kwargs["_schema_fidelity_report"] = empty_unsupported_report(
                    source_dialect="",
                    dest_dialect="postgresql",
                    reason=(
                        f"Schema fidelity CREATE failed ({type(exc).__name__}: "
                        f"{str(exc).strip().splitlines()[0][:300] if str(exc).strip() else ''}); "
                        "fell back to types-only CREATE TABLE — constraints not carried."
                    ),
                ).to_dict()
            # Track empty shell for orphan rollback if the job fails before the
            # first ack. Only a table this run actually created may be dropped:
            # ``CREATE TABLE IF NOT EXISTS`` is a no-op on an operator's existing
            # table, and registering that made a failed write (a NOT NULL
            # violation on row 1) drop a populated destination.
            if pg_table_existed is False:
                # Durable ownership marker: a table this run created is ours —
                # later upserts/replays may add the unique index without the
                # operator-table disclosed-DDL gate (D101). Operator tables
                # never carry this comment, so the gate stays fail-closed.
                with pg_tolerated(cursor, "managed-table comment", engine=engine):
                    from services.brand import new_marker_comment

                    cursor.execute(
                        sql.SQL("COMMENT ON TABLE {}.{} IS {}").format(
                            sql.Identifier(schema),
                            sql.Identifier(table_name),
                            sql.Literal(new_marker_comment(f"{schema}.{table_name}")),
                        )
                    )
                try:
                    from services.auto_create_lifecycle import register_auto_create

                    register_auto_create(
                        db_type=(
                            "postgresql"
                            if engine not in {"redshift", "amazon_redshift"}
                            else "redshift"
                        ),
                        table=table_name,
                        schema=schema,
                        config={
                            "host": host,
                            "port": port,
                            "user": username,
                            "username": username,
                            "password": password,
                            "database": database,
                            "connection_string": connection_string,
                        },
                        job_id=job_id,
                    )
                except Exception:
                    logger.debug("auto_create register skipped", exc_info=True)

        if backfill_new_fields:
            cursor.execute(
                """SELECT column_name FROM information_schema.columns
                   WHERE table_schema = %s AND table_name = %s""",
                (schema, table_name),
            )
            existing = {row[0] for row in cursor.fetchall()}
            from connectors.writer_common import gate_additive_types_under_partial_studio

            target_types, add_err = gate_additive_types_under_partial_studio(
                target_cols=target_cols,
                target_types=target_types,
                existing=existing,
                mappings=mappings,
                studio_err=studio_err,
                product="PostgreSQL",
                materialize_stamp=lambda stamp: pg_type(stamp, engine=engine),
                dest_db="redshift" if engine == "redshift" else "postgresql",
                column_types=column_types,
            )
            if add_err:
                additive_refuse = add_err
                return
            for col, typ in zip(target_cols, target_types):
                if col not in existing:
                    cursor.execute(
                        sql.SQL("ALTER TABLE {}.{} ADD COLUMN {} {}").format(
                            sql.Identifier(schema),
                            sql.Identifier(table_name),
                            sql.Identifier(col),
                            sql.SQL(typ),
                        )
                    )

            # Map≡ALTER: source/batch DDL may propose a wider type, but an
            # explicit Map target_type is a hard ceiling — never ALTER past it.
            # Unfit cells quarantine on write (overflow), not silent widen.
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
                source_samples = batch_samples.get(source, []) if batch_samples else []
                # Declared source DDL wins over sample inference: inferring from
                # a batch drops the parameters that decide drift (VARCHAR(40)
                # became a bare VARCHAR, which reads as "already fits" against a
                # live VARCHAR(10) and suppressed the widen the rows needed).
                declared = str(
                    column_types.get(source) or mapping.get("source_type") or ""
                ).strip()
                if declared:
                    source_type = declared
                elif source_samples:
                    source_type = infer_type(source_samples, field_name=source)
                else:
                    source_type = ""
                # Unknown source DDL: do not invent VARCHAR widen candidate —
                # keep Map/current ceiling (desired_types falls back to cur_type).
                if not str(source_type or "").strip():
                    continue
                source_type_by_col[col] = str(source_type)
                candidate_by_col[col] = pg_type(source_type, engine=engine)

            desired_types, alter_refusals = desired_types_honoring_map_stamps(
                target_cols=target_cols,
                current_target_types=target_types,
                mappings=mappings,
                candidate_by_col=candidate_by_col,
            )
            if alter_refusals:
                logger.info(
                    "postgresql Map≡ALTER refusals (stamp ceiling): %s",
                    alter_refusals,
                )

            suppressed_widens: dict[str, str] = {}
            bind_restore_cursor(cursor)
            widen_existing_columns_native(
                cursor,
                "postgresql",
                schema,
                table_name,
                target_cols,
                desired_types,
                backfill=backfill_new_fields,
                skip_cols=widen_skip_key_columns(conflict_columns, mappings),
                key_columns=list(conflict_columns or []),
                source_types=source_type_by_col,
                suppressed_out=suppressed_widens,
            )
            if suppressed_widens:
                desired_types = [
                    suppressed_widens.get(col, typ)
                    for col, typ in zip(target_cols, desired_types)
                ]
            target_types = desired_types

        if write_mode == "upsert" and conflict_columns and uses_pg_on_conflict_upsert(engine):
            conflict_cols = [c for c in conflict_columns if c in target_cols]
            if conflict_cols:
                index_name = sanitize_identifier(
                    f"uidx_{table_name}_{'_'.join(conflict_cols)}"
                )
                if pg_table_existed is None:
                    # create_table=False path never probed — establish whether
                    # this is an operator's existing table honestly before the
                    # disclosed-DDL gate below decides on it.
                    cursor.execute(
                        """
                        SELECT 1 FROM information_schema.tables
                        WHERE table_schema = %s AND table_name = %s
                        LIMIT 1
                        """,
                        (schema, table_name),
                    )
                    pg_table_existed = cursor.fetchone() is not None
                pg_table_managed = False
                if pg_table_existed:
                    # A table a prior run created carries the 'dataflow:managed'
                    # (or, flag on, 'datawrap:managed') comment — index DDL on
                    # it is ours to make; only unmarked (operator) tables gate.
                    with pg_tolerated(cursor, "managed-table probe", engine=engine):
                        cursor.execute(
                            "SELECT obj_description(to_regclass(%s), 'pg_class')",
                            (f'"{schema}"."{table_name}"',),
                        )
                        _row = cursor.fetchone()
                        from services.brand import is_own

                        pg_table_managed = bool(_row and is_own("managed_table_comment", _row[0]))
                if pg_table_existed and not pg_table_managed:
                    # D101: DDL on an operator's existing table is disclosed
                    # and approved at Validate — never created silently.
                    cursor.execute(
                        "SELECT 1 FROM pg_index i "
                        "JOIN pg_class t ON t.oid = i.indrelid "
                        "JOIN pg_namespace n ON n.oid = t.relnamespace "
                        "WHERE i.indisunique AND t.relname = %s "
                        "AND n.nspname = %s "
                        "AND (SELECT array_agg(a.attname ORDER BY a.attname)::text[] "
                        "     FROM pg_attribute a "
                        "     WHERE a.attrelid = t.oid "
                        "       AND a.attnum = ANY(i.indkey)) "
                        "  = (SELECT array_agg(x ORDER BY x) "
                        "     FROM unnest(%s::text[]) x) LIMIT 1",
                        (table_name, schema, list(conflict_cols)),
                    )
                    if cursor.fetchone() is None and not bool(
                        _kwargs.get("upsert_ddl_approved")
                    ):
                        raise ValueError(
                            f"Upsert into existing table "
                            f"'{schema}.{table_name}' needs unique index "
                            f"{index_name} on ({', '.join(conflict_cols)}) — "
                            "destination DDL must be disclosed and approved "
                            "at Validate (ddl_changes_acknowledged); "
                            f"{PRODUCT_NAME} does not silently alter a table it "
                            "did not create. To proceed: re-run Validate and "
                            "acknowledge the planned DDL change, or create "
                            "the index yourself — "
                            f"CREATE UNIQUE INDEX {index_name} "
                            f"ON {schema}.{table_name} "
                            f"({', '.join(conflict_cols)});"
                        )
                cursor.execute(
                    sql.SQL(
                        "CREATE UNIQUE INDEX IF NOT EXISTS {} ON {}.{} ({})"
                    ).format(
                        sql.Identifier(index_name),
                        sql.Identifier(schema),
                        sql.Identifier(table_name),
                        sql.SQL(", ").join(sql.Identifier(c) for c in conflict_cols),
                    )
                )
        # A deferred overwrite already holds TRUNCATE + inserted rows on this
        # connection. Committing setup here would publish that prefix (R4-D06).
        held = _held_overwrite()
        if not (held and held.active):
            conn.commit()

    try:
        if connection is not None:
            conn = connection
            try:
                conn.autocommit = False
            except Exception:
                pass
        else:
            conn = _open_pg(
                host=host,
                port=port,
                database=database,
                username=username,
                password=password,
                connection_string=connection_string,
                ssl=ssl,
            )
        cur = conn.cursor()
        try:
            # Existence before CREATE — create-new may skip overlay require.
            table_existed = False
            try:
                with pg_savepoint(cur, engine=engine, label="table existence probe"):
                    cur.execute(
                        """
                        SELECT 1 FROM information_schema.tables
                        WHERE table_schema = %s AND table_name = %s
                        LIMIT 1
                        """,
                        (schema, table_name),
                    )
                    table_existed = cur.fetchone() is not None
            except Exception:
                table_existed = not create_table

            if table_existed and backfill_new_fields:
                from connectors.writer_common import additive_ddl_would_write_nothing
                from services.batch_progress import mappings_require_dest_widen

                if not mappings_require_dest_widen(mappings):
                    _scan = _pg_scan_finished_bundles(**_pg_finish_kwargs)
                    if additive_ddl_would_write_nothing(
                        rejected_details=list(_scan[0].rejected_details),
                        policy=policy,
                        source_row_count=_scan[1],
                    ):
                        _cleanup_spool()
                        return WriteResult(
                            ok=True,
                            rows_written=0,
                            table_name=table_name,
                            target_schema=schema,
                            checksum="",
                            chunks_completed=0,
                            rejected_rows=_scan[1],
                            rejected_details=list(_scan[0].rejected_details),
                            warnings=list(_scan[0].transform_errors),
                        )

            # Bind before CREATE/setup commits. A new table used to commit the
            # first 20k-row chunk, then the next batch tried to store the
            # overwrite flag on the psycopg2 connection and left that prefix
            # behind (R5-002).
            # pg_overwrite_in_transaction only makes sense for an insert-mode
            # load. If it leaks into an upsert call (e.g. a quarantine replay
            # inheriting the parent's destination extra), honoring it would
            # truncate the table and delete landed rows (P0-R1).
            overwrite_requested = (
                bool(_kwargs.get("pg_overwrite_in_transaction"))
                and port != 5439
                and write_mode == "insert"
            )
            if overwrite_requested:
                from connectors.write_resilience import (
                    PgOverwriteTransaction,
                    bind_overwrite_transaction,
                )

                held = _held_overwrite()
                if held is None:
                    held = PgOverwriteTransaction()
                    bind_overwrite_transaction(conn, held)
                held.begin(job_id=job_id)
                if not table_existed:
                    held.note_truncated(table_name)

            # Create-new: partial Studio must not soft-bind Map VARCHAR.
            if not table_existed and studio_err:
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=table_name,
                    target_schema=schema,
                    checksum="",
                    chunks_completed=0,
                    error=studio_err,
                    rejected_details=rejected_details,
                    warnings=transform_errors,
                )

            setup_attempt = 0
            setup_started = time.monotonic()
            while True:
                try:
                    _run_setup(cur)
                    break
                except Exception as setup_exc:
                    held = _held_overwrite()
                    if held and held.active:
                        raise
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
                    _reconnect()

            if table_existed and not backfill_new_fields and not additive_refuse:
                missing_cols: list[str] = []
                try:
                    with pg_savepoint(cur, engine=engine, label="missing-column probe"):
                        cur.execute(
                            """SELECT column_name FROM information_schema.columns
                               WHERE table_schema = %s AND table_name = %s""",
                            (schema, table_name),
                        )
                        existing_cols = {str(row[0]).lower() for row in cur.fetchall()}
                    missing_cols = [
                        str(col)
                        for col in target_cols
                        if str(col).lower() not in existing_cols
                    ]
                except Exception:  # noqa: BLE001 — probe failure must not hide the write
                    logger.debug(
                        "PostgreSQL missing-column probe skipped", exc_info=True
                    )
                    missing_cols = []
                if missing_cols:
                    shown = ", ".join(missing_cols[:8])
                    additive_refuse = (
                        f"Destination table {schema}.{table_name} is missing "
                        f"column(s) {shown}. Schema policy did not add them, so "
                        "the load stopped before INSERT. Open Validate and approve "
                        "the new column, or set the schema policy to propagate "
                        "columns so Execute can ADD COLUMN."
                    )

            if additive_refuse:
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=table_name,
                    target_schema=schema,
                    checksum="",
                    chunks_completed=0,
                    error=additive_refuse,
                    rejected_details=rejected_details,
                    warnings=transform_errors,
                )

            # Live DDL must win over Map stamps before values are coerced.
            # Rematerialize map/quarantine when physical carriers differ (BQ-class).
            # Do NOT late-import bind_sql_mapped_rows_with_quarantine — UnboundLocal.
            physical = _fetch_pg_column_types(cur, schema, table_name)
            overlay_err = require_physical_types_for_existing_table(
                table_existed=table_existed,
                physical=physical,
                dialect_label="PostgreSQL" if port != 5439 else "Redshift",
                target_cols=target_cols,
            )
            if overlay_err:
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=table_name,
                    target_schema=schema,
                    checksum="",
                    chunks_completed=0,
                    error=overlay_err,
                    rejected_details=rejected_details,
                    warnings=transform_errors,
                )
            if not physical and deferred_map_abort:
                # No physical carriers to overturn the projection (create-new /
                # unreadable DDL): the Map verdict stands exactly as computed.
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=table_name,
                    target_schema=schema,
                    checksum="",
                    chunks_completed=0,
                    error=deferred_map_abort,
                    rejected_rows=rejected_rows,
                    rejected_details=rejected_details,
                    warnings=transform_errors,
                )
            if physical:
                from connectors.writer_common import rematerialize_live_dest_types

                live_dest_types = rematerialize_live_dest_types(
                    physical, list(target_cols or []), product="PostgreSQL"
                )
                if live_dest_types is None:
                    return WriteResult(
                        ok=False,
                        rows_written=0,
                        table_name=table_name,
                        target_schema=schema,
                        checksum="",
                        chunks_completed=0,
                        error=(
                            "PostgreSQL live DDL incomplete for mapped columns — "
                            "refuse Map VARCHAR rematerialize invent. Re-run "
                            "destination schema introspect and retry."
                        ),
                        rejected_details=rejected_details,
                        warnings=transform_errors,
                    )
                carriers_differ = any(
                    str(dest_types.get(c) or "").strip().upper()
                    != str(live_dest_types.get(c) or "").strip().upper()
                    for c in target_cols
                )
                need_remap = carriers_differ or bool(studio_err)
                if need_remap:
                    dest_types = live_dest_types
                    target_types, bind_types = _pg_resolve_carriers(
                        target_cols=target_cols,
                        dest_types=dest_types,
                        logical_types=logical_types,
                        engine=engine,
                        allow_logical_fallback=False,
                    )
                    _pg_finish_kwargs["dest_types"] = dest_types
                    _pg_finish_kwargs["allow_logical_fallback"] = False
                    _pg_finish_kwargs["bind_types"] = None
                else:
                    bind_types = overlay_physical_bind_types(
                        target_cols, bind_types, physical
                    )
                    target_types = list(bind_types)
                    _pg_finish_kwargs["bind_types"] = bind_types
                write_acc.dest_types = dest_types if isinstance(dest_types, dict) else {}
                final_sig = dest_types_signature(
                    dest_types if isinstance(dest_types, dict) else {}, target_cols
                )
                if deferred_map_abort and final_sig == scanned_dest_sig:
                    # Setup left the carriers exactly as scanned: the verdict
                    # computed against them stands.
                    return WriteResult(
                        ok=False,
                        rows_written=0,
                        table_name=table_name,
                        target_schema=schema,
                        checksum="",
                        chunks_completed=0,
                        error=deferred_map_abort,
                        rejected_rows=rejected_rows,
                        rejected_details=rejected_details,
                        warnings=transform_errors,
                    )
                deferred_map_abort = None
                if policy == "fail" and final_sig != scanned_dest_sig:
                    scan_acc, source_row_count, scanned_types, scanned_bind = (
                        _pg_scan_finished_bundles(**_pg_finish_kwargs)
                    )
                    target_types = scanned_types or target_types
                    bind_types = scanned_bind or bind_types
                    rejected_details = list(scan_acc.rejected_details)
                    transform_errors = list(scan_acc.transform_errors)
                    rejected_rows = _rejected_row_count(
                        data_rows,
                        [],
                        rejected_details,
                        policy,
                        source_row_count=source_row_count or None,
                    )
                    coerced_null_rows = _coerced_null_row_count(
                        rejected_details, policy
                    )
                    _phys_abort = scan_acc.abort_error(policy)
                    if _phys_abort:
                        return WriteResult(
                            ok=False,
                            rows_written=0,
                            table_name=table_name,
                            target_schema=schema,
                            checksum="",
                            chunks_completed=0,
                            error=_phys_abort,
                            rejected_details=rejected_details,
                            warnings=transform_errors,
                        )

            # Overwrite replaces the key set. The append probe opens its own
            # connection and still sees the pre-truncate rows, so it would
            # refuse a correct full refresh (R5-002).
            if (
                write_mode == "insert"
                and table_existed
                and data_rows
                and not overwrite_requested
            ):
                from services.destination_key_collision_probe import (
                    refuse_enforced_append_before_write,
                )

                refusal = refuse_enforced_append_before_write(
                    destination_config={
                        "type": "postgresql",
                        "host": host,
                        "port": port,
                        "database": database,
                        "username": username,
                        "password": password,
                        "schema": schema,
                        "connection_string": connection_string,
                        "ssl": ssl,
                    },
                    destination_db_type="postgresql",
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
                        target_schema=schema,
                        checksum="",
                        chunks_completed=0,
                        error=refusal,
                        rejected_details=rejected_details,
                        warnings=transform_errors,
                    )

            held_before = _held_overwrite()
            if (
                bool(_kwargs.get("pg_overwrite_in_transaction"))
                and table_existed
                and port != 5439
                and not (held_before and held_before.was_truncated(table_name))
            ):
                from connectors.sql_identifiers import quote_table_ref
                from connectors.table_manager import overwrite_empty_statements

                quoted = quote_table_ref(table_name, schema, dialect="postgresql")
                truncate_sql, delete_sql = overwrite_empty_statements("postgresql", quoted)
                try:
                    # A foreign key can refuse TRUNCATE. Roll back that statement
                    # only (savepoint), then delete in place.
                    with pg_savepoint(cur, engine=engine, label="overwrite TRUNCATE"):
                        cur.execute(truncate_sql or delete_sql)
                except Exception as trunc_exc:
                    missing = str(trunc_exc).lower()
                    if any(
                        token in missing
                        for token in ("does not exist", "undefined table", "unknown table", "no such table")
                    ):
                        pass
                    else:
                        logger.info(
                            "Overwrite TRUNCATE refused for %s (%s); deleting rows in place",
                            quoted,
                            trunc_exc,
                        )
                        cur.execute(delete_sql)
                from connectors.write_resilience import (
                    PgOverwriteTransaction,
                    bind_overwrite_transaction,
                )

                held = _held_overwrite()
                if held is None:
                    held = PgOverwriteTransaction()
                    bind_overwrite_transaction(conn, held)
                held.note_truncated(table_name)

            use_copy = (
                write_mode == "insert"
                and not conflict_columns
                and not any(t == "BYTEA" for t in target_types)
                and port != 5439
            )
            load_method = (
                "s3_copy" if use_redshift_s3_copy else ("copy" if use_copy else "insert")
            )

            rows_skipped = 0
            skipped_identity_keys: list[str] = []
            insert = None if use_copy else _build_insert()
            redshift_upsert_cols = (
                [c for c in (conflict_columns or []) if c in target_cols]
                if (
                    write_mode == "upsert"
                    and conflict_columns
                    and not uses_pg_on_conflict_upsert(engine)
                )
                else []
            )

            def _land_dense_chunk(batch, chunk_idx, row_numbers):
                nonlocal written, rows_skipped, insert, rejected_details, transform_errors
                if not batch:
                    return 0
                # D102: stop the NEXT chunk when the job was cancelled — the
                # post-commit on_checkpoint alone lets one in-flight batch land.
                from services.cancel_check import cancel_checkpoint

                cancel_checkpoint(written)
                start = int(row_numbers[0]) if row_numbers else 1
                attempt = 0
                chunk_started = time.monotonic()
                chunk_written = 0
                while True:
                    try:
                        if _held_overwrite() and _held_overwrite().active:
                            # A failed chunk must not roll back the truncate and
                            # the rows already accepted in this overwrite.
                            cur.execute("SAVEPOINT df_ow_chunk")
                        if use_ledger:
                            already = raw_chunk_rows_written(
                                cur,
                                dialect="postgresql",
                                schema=schema,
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
                        batch_stage = (
                            _redshift_batch_stage(batch, redshift_stage_format)
                            if use_redshift_s3_copy else ""
                        )
                        if batch_stage:
                            from connectors.redshift_copy import copy_redshift_rows_from_s3

                            copy_redshift_rows_from_s3(
                                cur,
                                schema=schema,
                                table=table_name,
                                columns=target_cols,
                                rows=batch,
                                config=redshift_copy_cfg,
                                s3_client=_kwargs.get("s3_client"),
                                job_id=job_id,
                                chunk_idx=chunk_idx,
                                dest_types=dest_types if isinstance(dest_types, dict) else None,
                                stage_format=batch_stage,
                            )
                        elif use_copy:
                            _copy_rows(cur, schema, table_name, target_cols, batch)
                        else:
                            write_batch = batch
                            if redshift_upsert_cols:
                                write_batch = _redshift_delete_by_keys(
                                    cur,
                                    sql,
                                    schema=schema,
                                    table_name=table_name,
                                    target_cols=target_cols,
                                    conflict_cols=redshift_upsert_cols,
                                    batch=batch,
                                    rejected_details=rejected_details,
                                    policy=policy,
                                    copy_config=redshift_copy_cfg,
                                    s3_client=_kwargs.get("s3_client"),
                                    job_id=job_id,
                                    dest_types=dest_types if isinstance(dest_types, dict) else None,
                                    stage_format=redshift_stage_format,
                                )
                                rows_skipped += max(0, len(batch) - len(write_batch))
                            elif (
                                write_mode == "upsert"
                                and conflict_columns
                                and DF_LSN_COL in target_cols
                                and uses_pg_on_conflict_upsert(engine)
                            ):
                                conflict_cols = [c for c in conflict_columns if c in target_cols]
                                write_batch, skipped = filter_stale_lsn_rows(
                                    cur,
                                    table_name,
                                    schema,
                                    conflict_cols,
                                    write_batch,
                                    target_cols,
                                    quote='"',
                                    placeholder="%s",
                                    allow_equal_lsn=bool(_kwargs.get("allow_equal_lsn")),
                                )
                                rows_skipped += skipped
                            if write_batch:
                                conflict_for_copy = [
                                    c for c in (conflict_columns or []) if c in target_cols
                                ]
                                if (
                                    write_mode == "upsert"
                                    and conflict_for_copy
                                    and uses_pg_on_conflict_upsert(engine)
                                    and DF_LSN_COL not in target_cols
                                ):
                                    _copy_upsert_batch(
                                        cur,
                                        sql,
                                        schema=schema,
                                        table_name=table_name,
                                        target_cols=target_cols,
                                        conflict_cols=conflict_for_copy,
                                        batch=write_batch,
                                        insert_sql=insert,
                                    )
                                else:
                                    _execute_values_insert(
                                        cur, insert, [tuple(r) for r in write_batch]
                                    )
                        landed = len(batch if (use_copy or use_redshift_s3_copy) else write_batch)
                        if use_ledger:
                            mark_raw_chunk_committed(
                                cur,
                                dialect="postgresql",
                                schema=schema,
                                job_id=job_id,
                                batch_key=write_batch_key,
                                chunk_idx=chunk_idx,
                                rows_written=landed,
                                row_start=start,
                                row_end=start + max(landed - 1, 0),
                                attempt=1,
                            )
                        held = _held_overwrite()
                        if not (held and held.active):
                            conn.commit()
                        chunk_written = landed
                        break
                    except Exception as chunk_exc:
                        held_chunk = _held_overwrite()
                        if held_chunk and held_chunk.active:
                            try:
                                cur.execute("ROLLBACK TO SAVEPOINT df_ow_chunk")
                            except Exception as exc:
                                logger.warning(
                                    "Overwrite chunk savepoint rollback failed: %s",
                                    exc,
                                    exc_info=exc,
                                )
                                raise
                        else:
                            try:
                                conn.rollback()
                            except Exception as exc:
                                logger.warning("Exception suppressed: %s", exc, exc_info=exc)
                        if is_sql_data_error(chunk_exc) and salvage_policy(
                            policy, mappings
                        ) in SALVAGE_POLICIES:
                            if insert is None:
                                insert = _build_insert()
                            # SAVEPOINT per row + single commit — avoids one RTT/commit
                            # per rejected cell (was the CDC/quarantine throughput cliff).
                            # D299: a cancel during the salvage discards the chunk.
                            salvage_cancel = SalvageCancelGuard(conn, cur)

                            def _salvage_one(row_i: int) -> None:
                                nonlocal chunk_written
                                row = batch[row_i]
                                held_now = _held_overwrite()
                                salvage_cancel.check(
                                    written, held_overwrite=bool(held_now and held_now.active)
                                )
                                try:
                                    cur.execute("SAVEPOINT df_row_sp")
                                    write_rows = [row]
                                    if redshift_upsert_cols:
                                        write_rows = _redshift_delete_by_keys(
                                            cur,
                                            sql,
                                            schema=schema,
                                            table_name=table_name,
                                            target_cols=target_cols,
                                            conflict_cols=redshift_upsert_cols,
                                            batch=[row],
                                            rejected_details=rejected_details,
                                            policy=policy,
                                        )
                                    if write_rows:
                                        cur.execute(insert, write_rows[0])
                                    cur.execute("RELEASE SAVEPOINT df_row_sp")
                                    chunk_written += 1
                                except Exception as row_exc:
                                    try:
                                        cur.execute("ROLLBACK TO SAVEPOINT df_row_sp")
                                    except Exception as exc:
                                        logger.warning("Exception suppressed: %s", exc, exc_info=exc)
                                        if _held_overwrite() and _held_overwrite().active:
                                            raise
                                        try:
                                            conn.rollback()
                                        except Exception as exc2:
                                            logger.warning(
                                                "Exception suppressed: %s", exc2, exc_info=exc2
                                            )
                                        # The rollback discarded the rows this chunk had
                                        # already released: stop, never count them (R11).
                                        raise RuntimeError(
                                            "PostgreSQL lost the salvage savepoint "
                                            f"({exc}); the {chunk_written} row(s) salvaged in "
                                            "this chunk were rolled back and are not counted. "
                                            f"First row error: {row_exc}"
                                        ) from row_exc
                                    if is_connection_lost(row_exc):
                                        raise
                                    col_name = extract_column_from_sql_error(row_exc) or "*"
                                    sample_val = ""
                                    if col_name != "*" and col_name in target_cols:
                                        try:
                                            sample_val = str(row[target_cols.index(col_name)])[:120]
                                        except (ValueError, IndexError, TypeError):
                                            sample_val = ""
                                    from connectors.writer_common import (
                                        append_write_quarantine_detail,
                                    )

                                    append_write_quarantine_detail(
                                        rejected_details,
                                        {
                                            "row": (
                                                int(row_numbers[row_i])
                                                if row_numbers and row_i < len(row_numbers)
                                                else start + row_i
                                            ),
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
                                """Rows ``lo..hi-1`` as one batch under a savepoint."""
                                nonlocal chunk_written
                                held_now = _held_overwrite()
                                salvage_cancel.check(
                                    written, held_overwrite=bool(held_now and held_now.active)
                                )
                                cur.execute("SAVEPOINT df_rows_sp")
                                try:
                                    _execute_values_insert(
                                        cur, insert, [tuple(r) for r in batch[lo:hi]]
                                    )
                                except Exception as range_exc:
                                    try:
                                        cur.execute("ROLLBACK TO SAVEPOINT df_rows_sp")
                                    except Exception as exc:  # noqa: BLE001 - a lost savepoint stops the salvage below
                                        if not (_held_overwrite() and _held_overwrite().active):
                                            try:
                                                conn.rollback()
                                            except Exception as exc2:
                                                logger.warning(
                                                    "Exception suppressed: %s", exc2, exc_info=exc2
                                                )
                                        raise RuntimeError(
                                            "PostgreSQL lost the salvage savepoint "
                                            f"({exc}); the {chunk_written} row(s) salvaged in "
                                            "this chunk were rolled back and are not counted. "
                                            f"Batch error: {range_exc}"
                                        ) from range_exc
                                    if is_connection_lost(range_exc):
                                        raise
                                    return False
                                cur.execute("RELEASE SAVEPOINT df_rows_sp")
                                chunk_written += hi - lo
                                return True

                            if redshift_upsert_cols:
                                # Redshift deletes by key row by row before each insert.
                                for row_i in range(len(batch)):
                                    _salvage_one(row_i)
                            else:
                                # Split the failed chunk until the bad rows stand
                                # alone (connectors.batch_salvage); good halves land
                                # as batches, bad rows take the per-row path above.
                                salvage_in_order(
                                    len(batch),
                                    attempt_range=_salvage_range,
                                    salvage_row=_salvage_one,
                                )
                            try:
                                if use_ledger and chunk_written:
                                    mark_raw_chunk_committed(
                                        cur,
                                        dialect="postgresql",
                                        schema=schema,
                                        job_id=job_id,
                                        batch_key=write_batch_key,
                                        chunk_idx=chunk_idx,
                                        rows_written=chunk_written,
                                        row_start=start,
                                        row_end=start + max(chunk_written - 1, 0),
                                        attempt=1,
                                    )
                                held = _held_overwrite()
                                if not (held and held.active):
                                    conn.commit()
                            except Exception as exc:
                                # Uncommitted salvage is not written (R11).
                                raise RuntimeError(
                                    f"PostgreSQL salvage commit failed ({exc}); "
                                    f"{chunk_written} salvaged row(s) are not written."
                                ) from exc
                            break
                        attempt += 1
                        held = _held_overwrite()
                        if held and held.active:
                            # Reconnecting would append onto the pre-truncate
                            # table. The open transaction rolls back with the
                            # connection, so the previous rows stay.
                            raise
                        if not is_connection_lost(chunk_exc) or not should_retry_connection_lost(
                            attempt=attempt, started_at=chunk_started, proxy=proxy_dest
                        ):
                            raise
                        time.sleep(reconnect_backoff_seconds(attempt))
                        _reconnect()
                        if not use_copy:
                            insert = _build_insert()

                written += chunk_written
                chunks_completed = chunk_idx + 1
                held_mark = _held_overwrite()
                if written > 0 and job_id and not (held_mark and held_mark.active):
                    try:
                        from services.auto_create_lifecycle import mark_auto_create_committed

                        mark_auto_create_committed(job_id)
                    except Exception:
                        logger.debug("auto_create commit mark skipped", exc_info=True)
                if on_checkpoint:
                    on_checkpoint(chunks_completed, max(chunks, chunk_idx + 1), written)
                return chunk_written

            chunk_idx = 0
            writing = True
            # Fail already scanned this dest_types image — do not duplicate
            # map/quarantine details. Quarantine collects them on this pass.
            collect_map_details = policy != "fail"
            if write_mode == "upsert" and conflict_columns:
                write_acc.conflict_columns = [
                    c for c in conflict_columns if c in target_cols
                ]
            for finished in iter_pg_finished_bundles(**_pg_finish_kwargs):
                if collect_map_details:
                    rejected_details.extend(finished.rejected_details)
                    transform_errors.extend(finished.transform_errors)
                if writing and reject_on_strict_policy(
                    policy, rejected_details, "PostgreSQL", transform_errors
                ):
                    writing = False
                    write_acc.stop_writing()
                if writing:
                    if finished.sparse_rows and write_mode == "upsert" and conflict_columns:
                        from psycopg2 import sql as _psql

                        written_sparse, sparse_skipped, sparse_checksum = (
                            _pg_apply_sparse_upsert(
                                cur,
                                _psql,
                                schema=schema,
                                table_name=table_name,
                                target_cols=target_cols,
                                conflict_columns=conflict_columns,
                                sparse_rows=finished.sparse_rows,
                                rejected_details=rejected_details,
                                policy=policy,
                            )
                        )
                        held = _held_overwrite()
                        if not (held and held.active):
                            conn.commit()
                        written += written_sparse
                        rows_skipped += sparse_skipped
                        write_acc.add_accepted(list(sparse_checksum))
                    dense = list(finished.dense_rows)
                    dense_nums = list(finished.dense_row_numbers or [])
                    if (
                        write_mode == "upsert"
                        and conflict_columns
                        and uses_pg_on_conflict_upsert(engine)
                        and not redshift_upsert_cols
                    ):
                        from connectors.writer_common import (
                            assert_dense_upsert_keys_present,
                            partition_dense_upsert_rows,
                        )

                        conflict_for_part = [
                            c for c in conflict_columns if c in target_cols
                        ]
                        if conflict_for_part:
                            dense = partition_dense_upsert_rows(
                                dense,
                                conflict_for_part,
                                target_cols=target_cols,
                                rejected_details=rejected_details,
                                policy=policy,
                                source_row_numbers=dense_nums or None,
                            )
                            # Null keys are already in rejected_details. Counting
                            # them as skipped as well makes 97+3+1 against 100 read.
                            dense, dense_nums, skipped_keys = _drop_skip_existing_keys(
                                cur,
                                schema=schema,
                                table_name=table_name,
                                dense=dense,
                                dense_nums=dense_nums,
                                target_cols=target_cols,
                                conflict_columns=conflict_for_part,
                                engine=engine,
                            )
                            rows_skipped += len(skipped_keys)
                            skipped_identity_keys.extend(skipped_keys)
                            if dense_nums and len(dense) != len(dense_nums):
                                kept_nums: list[int] = []
                                for i, row in enumerate(finished.dense_rows):
                                    try:
                                        assert_dense_upsert_keys_present(
                                            [row],
                                            conflict_for_part,
                                            target_cols=target_cols,
                                        )
                                        kept_nums.append(finished.dense_row_numbers[i])
                                    except ValueError:
                                        continue
                                dense_nums = kept_nums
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

            child_flush = flush_normalized_child_batches(
                headers=headers,
                data_rows=data_rows,
                mappings=mappings,
                dest_db="postgresql",
                create_table=create_table,
                cursor=cur,
                quote='"',
                placeholder="%s",
                schema=schema or "public",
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
                    held = _held_overwrite()
                    if not (held and held.active):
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

        overwrite_failed = bool(child_flush_error)
        held = _held_overwrite()
        if held and held.active and not overwrite_failed:
            overwrite_failed = bool(
                reject_on_strict_policy(policy, rejected_details, "PostgreSQL")
            )
        if held and held.active and close_connection and not written and rejected_details:
            # Every row of this overwrite was held out to quarantine: committing
            # would publish the TRUNCATE with nothing in its place. Roll back;
            # the caller refuses the run with the table as it was.
            overwrite_failed = True
        if held and held.active and (overwrite_failed or close_connection):
            from connectors.write_resilience import finish_held_overwrite

            # This call owns the socket, or the load already failed. The stream
            # path leaves a successful transaction open until the last batch.
            finish_held_overwrite(conn, success=bool(close_connection) and not overwrite_failed)

        # Quarantine does not set the abort flag. A widen with nothing
        # committed is restored on every policy, before close (D368).
        _final_abort = reject_on_strict_policy(policy, rejected_details, "PostgreSQL")
        restore_empty_widen = int(written or 0) == 0 and widen_restore_pending()
        if close_connection or child_flush_error or restore_empty_widen:
            settle_widen_restore(
                conn,
                rows_written=written,
                failed=bool(child_flush_error) or restore_empty_widen,
            )
        if close_connection:
            close_quietly(conn)
        if child_flush_error:
            return WriteResult(
                ok=False,
                rows_written=written,
                table_name=table_name,
                target_schema=schema,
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
                target_schema=schema,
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
        meta_out = write_acc.gate8_meta(conflict_columns=conflict_columns or None)
        # STRUCT explode: the spool holds the expanded matrix and records the
        # pre-expand input count itself (data_rows may already be materialized
        # upstream). Gate-8 expected = source - filtered + expanded — without
        # this stamp every exploded row reads as extra.
        try:
            _unexpanded = int(
                getattr(spool, "unexpanded_row_count", 0) or len(data_rows)
            )
        except TypeError:
            _unexpanded = int(source_row_count or 0)
        _expanded = int(source_row_count or 0) - _unexpanded
        if _expanded > 0:
            meta_out = dict(meta_out or {})
            meta_out["rows_expanded"] = _expanded
        if skipped_identity_keys:
            meta_out = dict(meta_out or {})
            meta_out["skipped_identity_keys"] = list(skipped_identity_keys)
        fid_report = _kwargs.get("_schema_fidelity_report")
        if isinstance(fid_report, dict):
            meta_out = dict(meta_out or {})
            meta_out["schema_fidelity"] = fid_report
        settle_widen_restore(conn, rows_written=written, failed=False)
        return WriteResult(
            ok=True,
            rows_written=written,
            table_name=table_name,
            target_schema=schema,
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
            meta=meta_out,
        )
    except TransferCancelled:
        # D102: cancel is control flow, not a write failure.
        raise
    except Exception as exc:
        if _held_overwrite() and _held_overwrite().active:
            from connectors.write_resilience import finish_held_overwrite

            finish_held_overwrite(conn, success=False)
        settle_widen_restore(
            conn, rows_written=written, failed=True, original=exc
        )
        if close_connection:
            close_quietly(conn)
        return WriteResult(
            ok=False,
            rows_written=written,
            table_name=table_name,
            target_schema=schema or "public",
            checksum=write_acc.digest() if written else "",
            chunks_completed=chunks_completed,
            error=pg_explain_aborted(exc, locals().get("conn")),
            rejected_rows=rejected_rows,
            rejected_details=rejected_details,
            coerced_null_rows=coerced_null_rows,
            rows_skipped=rows_skipped if 'rows_skipped' in locals() else 0,
            warnings=transform_errors,
        )
    finally:
        _cleanup_spool()


def _identity_marker(values: tuple) -> str:
    if len(values) == 1:
        return "" if values[0] is None else str(values[0]).strip()
    return "\x1f".join("" if value is None else str(value).strip() for value in values)


def _drop_skip_existing_keys(
    cur,
    *,
    schema: str,
    table_name: str,
    dense: list,
    dense_nums: list,
    target_cols: list[str],
    conflict_columns: list[str],
    engine: str = "",
) -> tuple[list, list, list[str]]:
    """Drop keys already stored when the policy is skip-duplicates.

    ON CONFLICT DO NOTHING would leave the old cells in place. Counting those
    rows as written makes read-back compare the file to values the policy
    refused to change. New keys still insert.
    """
    from services.duplicate_policy import current_match_action

    if current_match_action() != "skip" or not dense or not conflict_columns:
        return dense, dense_nums, []
    names = [col for col in conflict_columns if col in target_cols]
    if len(names) != len(list(conflict_columns)):
        return dense, dense_nums, []
    indexes = [target_cols.index(col) for col in names]
    from psycopg2 import sql as psql

    existing: set[tuple] = set()
    table_sql = psql.SQL("{}.{}").format(
        psql.Identifier(schema or "public"),
        psql.Identifier(table_name),
    )
    cols_sql = psql.SQL(", ").join(psql.Identifier(col) for col in names)
    try:
        # A failed probe falls back to "drop nothing"; the savepoint keeps the
        # write transaction usable for the INSERT that follows (R11).
        with pg_savepoint(cur, engine=engine, label="skip-existing key probe"):
            for start in range(0, len(dense), 200):
                chunk = dense[start : start + 200]
                placeholders = psql.SQL(", ").join(
                    psql.SQL("({})").format(
                        psql.SQL(", ").join(psql.Placeholder() for _ in names)
                    )
                    for _ in chunk
                )
                params = [row[index] for row in chunk for index in indexes]
                cur.execute(
                    psql.SQL("SELECT {} FROM {} WHERE ({}) IN (VALUES {})").format(
                        cols_sql, table_sql, cols_sql, placeholders
                    ),
                    params,
                )
                for found in cur.fetchall():
                    existing.add(tuple(
                        None if value is None else str(value).strip() for value in found
                    ))
    except Exception:
        return dense, dense_nums, []
    kept = []
    kept_nums = []
    skipped: list[str] = []
    for index, row in enumerate(dense):
        key = tuple(
            None if row[col] is None else str(row[col]).strip() for col in indexes
        )
        if key in existing:
            skipped.append(_identity_marker(key))
            continue
        kept.append(row)
        if dense_nums and index < len(dense_nums):
            kept_nums.append(dense_nums[index])
    if not dense_nums:
        kept_nums = dense_nums
    return kept, kept_nums, skipped
