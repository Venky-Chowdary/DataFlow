"""SQLite bulk writer — file-based SQL database with typed columns."""

from __future__ import annotations

import base64
import logging
import sqlite3
from dataclasses import dataclass
from datetime import date, datetime, time, timezone
from decimal import Decimal
from typing import Any, Callable

from services.error_handling import TransferCancelled  # noqa: E402
from services.decision_kernel import materialize_dest_ddl
from services.reversibility_enforce import scan_pass
from services.type_stamp_grammar import require_safe_type_stamp, require_safe_type_stamps

from connectors.sqlite_common import sqlite_file_path, tune_sqlite_connection
from connectors.write_resilience import (
    ensure_raw_write_ledger,
    mark_raw_chunk_committed,
    raw_chunk_rows_written,
)
from connectors.writer_common import (
    reject_on_strict_policy,
    CHUNK_SIZE,
    _coerced_null_row_count,
    _rejected_row_count,
    bind_sql_mapped_rows_with_quarantine,
    filter_stale_lsn_rows,
    quote_sql_identifier,
    resolve_conflict_targets,
    resolve_target_columns,
    sanitize_identifier,
    transform_error_policy,
)
from connectors.writer_common import (
    WriteResult as _WriteResult,
)

logger = logging.getLogger(__name__)


@dataclass
class WriteResult(_WriteResult):
    driver: str = "sqlite3"


@dataclass
class _SqliteMaterializedBatch:
    """Retain-contract concat of finished bundles. Write loop must not use this."""

    mapped_rows: list[tuple]
    sparse_rows: list[tuple]
    transform_errors: list[str]
    rejected_details: list
    target_types: list[str]
    dest_types: dict[str, str]
    rows_for_checksum: list[tuple]
    source_row_count: int = 0


def sqlite_type(inferred: str) -> str:
    """CREATE DDL for SQLite — rematerializes DECIMAL/MONEY to TEXT (no affinity invent)."""
    return materialize_dest_ddl("sqlite", inferred)


def _sqlite_bind_carrier(map_carrier: str, physical_or_ddl: str = "") -> str:
    """Bind/quarantine carrier — never collapse Map DATETIME→TEXT affinity.

    SQLite stores DATETIME as TEXT/NUMERIC affinity (``sqlite_type`` / PRAGMA).
    Quarantine and temporal refuse (audit §2.7 TZ→NTZ) must see the Map/Studio
    temporal stamp; CREATE DDL still uses ``sqlite_type``.
    """
    from services.decision_kernel import normalize_logical_type

    map_c = (map_carrier or "").strip()
    phys = (physical_or_ddl or "").strip()
    map_logical = normalize_logical_type(map_c) if map_c else ""
    if map_logical in {"datetime", "date", "time"}:
        phys_u = phys.upper()
        # Vague SQLite affinities must not erase NTZ/TZ polarity for quarantine.
        if not phys or phys_u in {
            "TEXT",
            "NUMERIC",
            "INTEGER",
            "REAL",
            "BLOB",
            "ANY",
            "",
        }:
            return map_c
        phys_logical = normalize_logical_type(phys)
        if phys_logical in {"datetime", "date", "time"}:
            return phys
        return map_c
    return phys or map_c


def _to_sqlite_value(value: Any, source_type: str) -> Any:
    from services.value_serializer import absent_sql_bind, is_missing_sentinel, unescape_wire_text

    # Sparse CDC: never coerce DF_MISSING → NULL (would wipe present destination cols).
    if is_missing_sentinel(value):
        return value
    handled, bound = absent_sql_bind(value)
    if handled:
        return bound
    # SQLite has no Decimal affinity — dest-canonical text (shared adapter).
    if isinstance(value, Decimal):
        from connectors.sqlite_common import sqlite_decimal_bind_text

        return sqlite_decimal_bind_text(value)
    upper = source_type.upper()
    if upper in {
        "DECIMAL",
        "NUMERIC",
        "NUMBER",
        "MONEY",
        "SMALLMONEY",
        "BIGNUMERIC",
        "BIGDECIMAL",
        "CURRENCY",
        "DOUBLE",
        "REAL",
        "FLOAT",
    } or upper.startswith(("DECIMAL(", "NUMERIC(", "NUMBER(", "BIGNUMERIC(")):
        return value
    if upper in {"JSON", "OBJECT", "ARRAY", "VARIANT"}:
        if isinstance(value, (dict, list)):
            # Document leaves stay numbers — a Decimal leaf must not write as
            # a JSON string (``{"pi": 3.14}`` not ``{"pi": "3.14"}``, D74).
            from services.value_serializer import json_document_text

            return json_document_text(value)
        return value
    if upper in {"BINARY", "BLOB", "BYTEA", "VARBINARY"} or upper.startswith(
        ("BINARY(", "VARBINARY(", "BLOB(")
    ):
        if isinstance(value, bytes):
            return value
        if isinstance(value, str):
            try:
                return base64.b64decode(value, validate=True)
            except Exception as exc:
                # Same honesty as quarantine_unfit_binaries — never invent UTF-8
                # bytes from invalid base64 (silent payload mutation).
                raise ValueError(
                    "binary wire is not valid base64 — refuse silent UTF-8 encode"
                ) from exc
        return value
    if upper in {
        "DATETIME",
        "TIMESTAMP",
        "TIMESTAMP_TZ",
        "TIMESTAMPTZ",
        "TIMESTAMP_LTZ",
        "TIMESTAMP_NTZ",
        "DATE",
        "TIME",
    }:
        from connectors.sql_temporal import (
            coerce_sql_temporal,
            format_wire_value,
            input_has_timezone,
        )

        # NTZ carriers refuse Z/offset — never silent strip (audit §2.7).
        ntz = upper in {"DATETIME", "TIMESTAMP", "TIMESTAMP_NTZ"}
        if ntz and input_has_timezone(value):
            raise ValueError(
                f"SQLite {upper} refuses timezone-aware wire (would strip offset). "
                "Map to TIMESTAMPTZ or provide a naive wall-clock value."
            )
        tz_carrier = upper in {"TIMESTAMP_TZ", "TIMESTAMPTZ", "TIMESTAMP_LTZ"}

        try:
            coerced = coerce_sql_temporal(
                value, upper if upper != "TIMESTAMP_NTZ" else "TIMESTAMP"
            )
            wire = format_wire_value(
                value, upper if upper != "TIMESTAMP_NTZ" else "TIMESTAMP"
            )
        except ValueError:
            # Fail-closed at row bind — never invent NULL from empty temporal.
            raise
        # A TZ carrier stores RFC 3339 UTC with an explicit "+00:00". The
        # declared TIMESTAMPTZ token is not read back by any reader, so a bare
        # UTC clock re-read as naive and our own table failed to load into a
        # PostgreSQL TIMESTAMPTZ (MXD07). SQLite's date functions accept the
        # offset; the naive COPY reader declines it to the row path.
        if (
            tz_carrier
            and isinstance(coerced, datetime)
            and coerced.tzinfo is not None
            and coerced.utcoffset() is not None
        ):
            return coerced.astimezone(timezone.utc).isoformat()
        if wire is not None:
            return wire
        if coerced is None:
            return None
        if isinstance(coerced, datetime):
            return coerced.isoformat(sep=" ")
        if isinstance(coerced, date) and not isinstance(coerced, datetime):
            return coerced.isoformat()
        if isinstance(coerced, time):
            return coerced.isoformat()
        return unescape_wire_text(value)
    if upper == "BOOLEAN":
        from connectors.sql_bind import coerce_boolean_wire

        coerced = coerce_boolean_wire(value, as_int=True)
        if coerced is not None and coerced not in (0, 1):
            raise ValueError(
                f"SQLite BOOLEAN refused unrecognized value {value!r} "
                "(would invent non-canonical boolean integer)"
            )
        return coerced
    return unescape_wire_text(value)


def _drop_leading_zero_numeric_rows(
    rows: list[tuple],
    row_numbers: list[int] | None,
    tgt_types: list[str],
    target_cols: list[str],
    rejected_details: list,
) -> tuple[list[tuple], list[int] | None]:
    """Hold out ``007`` before SQLite's integer affinity stores 7 (D467)."""
    if not rows:
        return rows, row_numbers
    from connectors.writer_common import append_write_quarantine_detail
    from services.schema_inference import leading_zero_identifier
    from services.type_system import normalize_logical_type

    kept: list[tuple] = []
    kept_numbers: list[int] | None = [] if row_numbers is not None else None
    for index, row in enumerate(rows):
        bad: tuple[int, str, str] | None = None
        for col_index, value in enumerate(row):
            if not isinstance(value, str):
                continue
            ddl = tgt_types[col_index] if col_index < len(tgt_types) else ""
            if not ddl:
                continue
            logical = normalize_logical_type(ddl)
            token = value.strip()
            if logical in {"integer", "decimal"} and leading_zero_identifier(token):
                kind = "integer" if logical == "integer" else "decimal"
                bad = (col_index, token, kind)
                break
        if bad is None:
            kept.append(row)
            if kept_numbers is not None and row_numbers is not None and index < len(row_numbers):
                kept_numbers.append(row_numbers[index])
            continue
        col_index, token, kind = bad
        column = target_cols[col_index] if col_index < len(target_cols) else f"col_{col_index}"
        row_number = (
            row_numbers[index]
            if row_numbers is not None and index < len(row_numbers)
            else index + 1
        )
        append_write_quarantine_detail(
            rejected_details,
            {
                "row": row_number,
                "column": column,
                "target": column,
                "value": token,
                "reason": (
                    f"Invalid {kind}: {token!r} keeps a leading zero; "
                    f"a {kind} column would drop it"
                ),
                "policy": "write_quarantine",
                "chars": [],
            },
            mapped_row=list(row),
            target_cols=target_cols,
        )
    return kept, kept_numbers


def _sqlite_polish_bound_rows(
    rows: list[tuple],
    tgt_types: list[str],
) -> list[tuple]:
    """Typed wire polish after shared bind. Peak RAM is this bundle."""
    if not rows:
        return rows
    return [
        tuple(
            _to_sqlite_value(v, tgt_types[i] if i < len(tgt_types) else "")
            for i, v in enumerate(row)
        )
        for row in rows
    ]


def _sqlite_map_kwargs(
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
        "dest_kind": "sqlite",
        "destination_pk_columns": list(destination_pk_columns or []) or None,
        "destination_column_nullability": destination_column_nullability,
        "empty_cells_as_null": bool(empty_cells_as_null),
        "records": records,
        "source_spool": source_spool,
        "extra": extra,
        "batch_size": materialize_batch,
    }


def _sqlite_finish_mapped_bundle(
    bundle: Any,
    *,
    target_cols: list[str],
    dest_types: dict[str, str],
    tgt_types: list[str],
    policy: Any,
    conflict_columns: list[str] | None,
    write_mode: str,
    mappings: list,
) -> Any:
    """Quarantine + in-bundle dedupe + bind + SQLite wire polish. One bundle."""
    from connectors.sql_write_materialize import finish_sql_mapped_bundle
    from connectors.writer_common import (
        combined_mapped_rows_for_checksum,
        materialize_missing_as_null_for_dense_write,
    )

    finished = finish_sql_mapped_bundle(
        bundle,
        target_cols=target_cols,
        target_types=tgt_types,
        policy=policy,
        dialect_label="SQLite",
        dest_db="sqlite",
        mappings=list(mappings or []) or None,
        write_mode=write_mode,
        conflict_columns=conflict_columns,
    )
    finished.dense_rows = bind_sql_mapped_rows_with_quarantine(
        finished.dense_rows,
        target_cols,
        tgt_types,
        finished.rejected_details,
        policy,
        engine="sqlite",
        dialect_label="SQLite",
        mappings=list(mappings or []) or None,
        row_numbers=finished.dense_row_numbers or None,
    )
    finished.sparse_rows = bind_sql_mapped_rows_with_quarantine(
        finished.sparse_rows,
        target_cols,
        tgt_types,
        finished.rejected_details,
        policy,
        engine="sqlite",
        dialect_label="SQLite",
        mappings=list(mappings or []) or None,
        row_numbers=finished.sparse_row_numbers or None,
    )
    finished.dense_rows, finished.dense_row_numbers = _drop_leading_zero_numeric_rows(
        finished.dense_rows, finished.dense_row_numbers, tgt_types, target_cols,
        finished.rejected_details,
    )
    finished.sparse_rows, finished.sparse_row_numbers = _drop_leading_zero_numeric_rows(
        finished.sparse_rows, finished.sparse_row_numbers, tgt_types, target_cols,
        finished.rejected_details,
    )
    finished.dense_rows = _sqlite_polish_bound_rows(finished.dense_rows, tgt_types)
    finished.sparse_rows = _sqlite_polish_bound_rows(finished.sparse_rows, tgt_types)
    if not (write_mode == "upsert" and conflict_columns):
        finished.dense_rows = materialize_missing_as_null_for_dense_write(
            finished.dense_rows
        )
    finished.checksum_rows = combined_mapped_rows_for_checksum(
        finished.dense_rows, finished.sparse_rows
    )
    finished.target_types = list(tgt_types)
    finished.bind_types = list(tgt_types)
    return finished


def iter_sqlite_finished_bundles(
    *,
    headers: list[str],
    data_rows: list,
    mappings: list,
    target_cols: list[str],
    column_types: dict[str, str] | None,
    dest_types: dict[str, str],
    tgt_types: list[str],
    policy: Any,
    conflict_columns: list[str] | None,
    write_mode: str,
    destination_pk_columns: list[str] | None = None,
    destination_column_nullability: Any = None,
    empty_cells_as_null: bool = False,
    records: list[dict[str, Any]] | None = None,
    source_spool: Any = None,
    extra: dict[str, Any] | None = None,
    materialize_batch: int | None = None,
) -> Any:
    """Yield finished SQLite bundles. Caller writes and drops each one."""
    from connectors.sql_write_materialize import iter_finished_sql_bundles

    def _finish(bundle):
        return _sqlite_finish_mapped_bundle(
            bundle,
            target_cols=target_cols,
            dest_types=dest_types,
            tgt_types=tgt_types,
            policy=policy,
            conflict_columns=conflict_columns,
            write_mode=write_mode,
            mappings=mappings,
        )

    yield from iter_finished_sql_bundles(
        finish=_finish,
        **_sqlite_map_kwargs(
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
def _sqlite_scan_finished_bundles(**kwargs: Any) -> Any:
    """Map + finish every bundle, keep rejects, discard accepted tuples."""
    from connectors.sql_write_materialize import SqlWriteAccumulator

    acc = SqlWriteAccumulator(
        target_cols=kwargs["target_cols"],
        dest_db_type="sqlite",
        dest_types=kwargs.get("dest_types") if isinstance(kwargs.get("dest_types"), dict) else {},
        dialect_label="SQLite",
    )
    source_row_count = 0
    tgt_types: list[str] = list(kwargs.get("tgt_types") or [])
    for finished in iter_sqlite_finished_bundles(**kwargs):
        acc.note_rejects(finished.rejected_details, finished.transform_errors)
        source_row_count = finished.source_row_count
        tgt_types = finished.target_types or tgt_types
        del finished
    acc.stop_writing()
    return acc, source_row_count, tgt_types


def _sqlite_materialize_mapped_batch(
    *,
    headers: list[str],
    data_rows: list,
    mappings: list,
    target_cols: list[str],
    column_types: dict[str, str] | None,
    dest_types: dict[str, str],
    tgt_types: list[str],
    policy: Any,
    conflict_columns: list[str] | None,
    write_mode: str,
    destination_pk_columns: list[str] | None = None,
    destination_column_nullability: Any = None,
    empty_cells_as_null: bool = False,
    records: list[dict[str, Any]] | None = None,
    source_spool: Any = None,
    extra: dict[str, Any] | None = None,
    materialize_batch: int | None = None,
) -> _SqliteMaterializedBatch:
    """Concat finished bundles for the retain contract. Write loop must not call this."""
    mapped_rows: list[tuple] = []
    sparse_rows: list[tuple] = []
    transform_errors: list[str] = []
    rejected_details: list = []
    rows_for_checksum: list[tuple] = []
    source_row_count = 0
    for finished in iter_sqlite_finished_bundles(
        headers=headers,
        data_rows=data_rows,
        mappings=mappings,
        target_cols=target_cols,
        column_types=column_types,
        dest_types=dest_types,
        tgt_types=tgt_types,
        policy=policy,
        conflict_columns=conflict_columns,
        write_mode=write_mode,
        destination_pk_columns=destination_pk_columns,
        destination_column_nullability=destination_column_nullability,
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
        del finished
    return _SqliteMaterializedBatch(
        mapped_rows=mapped_rows,
        sparse_rows=sparse_rows,
        transform_errors=transform_errors,
        rejected_details=rejected_details,
        target_types=list(tgt_types),
        dest_types=dict(dest_types or {}),
        rows_for_checksum=rows_for_checksum,
        source_row_count=source_row_count,
    )


def _sqlite_apply_sparse_upsert(
    cur: Any,
    table_name: str,
    target_cols: list[str],
    conflict_columns: list[str],
    sparse_rows: list[tuple],
) -> tuple[int, int, list[tuple]]:
    """Per-row upsert omitting DF_MISSING — never SET col=NULL for absent CDC fields.

    Returns ``(rows_written, rows_skipped, checksum_rows)`` where checksum_rows are
    post-apply images (destination values preserved for omitted columns).
    """
    from connectors.writer_common import (
        DF_LSN_COL,
        assert_sparse_upsert_has_pk,
        materialize_sparse_row_for_checksum,
        resolve_conflict_targets,
        sparse_present_bindings,
    )
    from services.cdc_effectively_once import should_apply_pk_row

    conflict = resolve_conflict_targets(conflict_columns, target_cols, strict=True)
    if not conflict:
        raise ValueError("sparse SQLite upsert requires conflict_columns")
    table_q = quote_sql_identifier(table_name)
    written = 0
    skipped = 0
    checksum_rows: list[tuple] = []
    select_sql = ", ".join(quote_sql_identifier(c) for c in target_cols)
    for row in sparse_rows:
        present = sparse_present_bindings(row, target_cols)
        assert_sparse_upsert_has_pk(present, conflict)
        non_pk = {k: v for k, v in present.items() if k not in conflict}
        pk_vals = [present[c] for c in conflict]
        where_sql = " AND ".join(
            f"{quote_sql_identifier(c)}=?" for c in conflict
        )
        cur.execute(
            f"SELECT {select_sql} FROM {table_q} WHERE {where_sql}",  # nosec B608
            pk_vals,
        )
        existing_tuple = cur.fetchone()
        existing = (
            dict(zip(target_cols, existing_tuple)) if existing_tuple is not None else None
        )
        if (
            existing is not None
            and DF_LSN_COL in present
            and DF_LSN_COL in target_cols
        ):
            if not should_apply_pk_row(
                existing_lsn=existing.get(DF_LSN_COL),
                incoming_lsn=present[DF_LSN_COL],
            ).applied:
                skipped += 1
                continue
        if non_pk:
            set_cols = list(non_pk.keys())
            set_sql = ", ".join(
                f"{quote_sql_identifier(c)}=?" for c in set_cols
            )
            cur.execute(
                f"UPDATE {table_q} SET {set_sql} WHERE {where_sql}",  # nosec B608
                [non_pk[c] for c in set_cols] + pk_vals,
            )
            if cur.rowcount and cur.rowcount > 0:
                written += 1
                checksum_rows.append(
                    materialize_sparse_row_for_checksum(present, existing, target_cols)
                )
                continue
        cols = list(present.keys())
        col_sql = ", ".join(quote_sql_identifier(c) for c in cols)
        ph = ", ".join("?" for _ in cols)
        try:
            cur.execute(
                f"INSERT INTO {table_q} ({col_sql}) VALUES ({ph})",  # nosec B608
                [present[c] for c in cols],
            )
            written += 1
            checksum_rows.append(
                materialize_sparse_row_for_checksum(present, existing, target_cols)
            )
        except Exception:
            if not non_pk:
                raise
            set_cols = list(non_pk.keys())
            set_sql = ", ".join(
                f"{quote_sql_identifier(c)}=?" for c in set_cols
            )
            cur.execute(
                f"UPDATE {table_q} SET {set_sql} WHERE {where_sql}",  # nosec B608
                [non_pk[c] for c in set_cols] + pk_vals,
            )
            written += 1
            # Re-read after race: prefer merged image from pre-insert existing.
            checksum_rows.append(
                materialize_sparse_row_for_checksum(present, existing, target_cols)
            )
    return written, skipped, checksum_rows


def _sqlite_upsert_batch(
    cur: Any,
    table_name: str,
    target_cols: list[str],
    batch: list[tuple],
    conflict_cols: list[str],
    schema: str | None = None,
    rejected_details: list[dict[str, Any]] | None = None,
    policy: str = "quarantine",
    row_offset: int = 0,
    allow_equal_lsn: bool = False,
    kept_markers: list[str] | None = None,
) -> tuple[int, int]:
    """Upsert with optional ``_df_lsn`` monotonic guard (at-least-once CDC).

    ``kept_markers`` collects the Gate-8 markers of keys skip_duplicates kept
    in the fallback (a key equal to a stored one only under its collation).

    Prefetch existing LSNs for the batch, drop stale rows, then
    ``INSERT … ON CONFLICT DO UPDATE`` (UPDATE-then-INSERT when the key has
    no unique index; never DELETE). Returns
    (rows_written, rows_skipped) for accurate reconciliation accounting.
    """
    from connectors.writer_common import (
        DF_LSN_COL,
        dedupe_rows_by_pk_and_lsn,
        partition_dense_upsert_rows,
        sqlite_lsn_update_guard_sql,
    )

    try:
        from services.duplicate_policy import current_match_action

        skip_existing = current_match_action() == "skip"
    except Exception:
        skip_existing = False
    # Last-wins collapse would replace the row skip_duplicates must keep.
    rows = (
        list(batch)
        if skip_existing
        else dedupe_rows_by_pk_and_lsn(batch, conflict_cols, target_cols)
    )
    if not rows:
        return 0, 0

    before_pk = len(rows)
    rows = partition_dense_upsert_rows(
        rows,
        conflict_cols,
        target_cols=target_cols,
        rejected_details=rejected_details,
        policy=policy,
        row_offset=row_offset,
    )
    # partition appends null keys to rejected_details. Returning them as
    # rows_skipped counted the same row in both buckets.
    empty_pk_skipped = 0 if rejected_details is not None else before_pk - len(rows)
    if not rows:
        return 0, empty_pk_skipped

    lsn_guarded = DF_LSN_COL in target_cols and conflict_cols
    if lsn_guarded:
        rows, skipped = filter_stale_lsn_rows(
            cur,
            table_name,
            schema,
            conflict_cols,
            rows,
            target_cols,
            quote='"',
            placeholder="?",
            allow_equal_lsn=allow_equal_lsn,
        )
    else:
        skipped = 0

    if not rows:
        return 0, empty_pk_skipped + skipped

    table_quoted = quote_sql_identifier(table_name)
    lattice = _sqlite_physical_lattice(cur, table_name)
    from services.mirror_engine import upsert_insert_columns, upsert_set_columns

    update_cols = upsert_set_columns(target_cols, conflict_cols, lattice)
    insert_cols = upsert_insert_columns(target_cols, lattice)
    cols_sql = ", ".join(quote_sql_identifier(c) for c in insert_cols)
    placeholders = ", ".join("?" for _ in insert_cols)
    conflict_sql = ", ".join(quote_sql_identifier(c) for c in conflict_cols)

    # Skip-duplicates keeps the first row. The delete+insert fallback below
    # is last-wins and would replace a key the policy said to leave alone.
    if not update_cols:
        try:
            from services.duplicate_policy import current_match_action

            skip_existing = current_match_action() == "skip"
        except Exception:
            skip_existing = False
        if skip_existing:
            written = _sqlite_update_insert_upsert(
                cur,
                table_quoted,
                target_cols,
                conflict_cols,
                [],
                insert_cols,
                rows,
                kept_markers=kept_markers,
            )
            return written, empty_pk_skipped + skipped + max(0, len(rows) - written)

    # Every upsert is INSERT … ON CONFLICT DO UPDATE SET <mapped non-key
    # columns>: the matched row keeps every column the mapping does not
    # write (G15), its rowid, and its ON DELETE CASCADE children. The old
    # delete+insert fallback reset unmapped columns and cascaded deletes.
    set_sql = ", ".join(
        f"{quote_sql_identifier(c)}=excluded.{quote_sql_identifier(c)}"
        for c in update_cols
    )
    where_sql = (
        " WHERE " + sqlite_lsn_update_guard_sql(table_name, allow_equal_lsn=allow_equal_lsn)
        if lsn_guarded and update_cols
        else ""
    )
    action_sql = f"DO UPDATE SET {set_sql}{where_sql}" if update_cols else "DO NOTHING"
    insert_sql = (
        f"INSERT INTO {table_quoted} ({cols_sql}) VALUES ({placeholders}) "  # nosec B608
        f"ON CONFLICT ({conflict_sql}) {action_sql}"
    )
    try:
        cur.executemany(insert_sql, [_project_row(r, target_cols, insert_cols) for r in rows])
        return len(rows), empty_pk_skipped + skipped
    except sqlite3.OperationalError as exc:
        # No PRIMARY KEY / UNIQUE index on the key (an operator's table —
        # never silently altered): UPDATE-then-INSERT below, never DELETE.
        logger.info("sqlite ON CONFLICT unavailable on %s: %s", table_name, exc)

    if lsn_guarded:
        # The prefilter matched stored LSNs by exact key; SQLite decides key
        # equality (a NOCASE / RTRIM key matches another spelling). Row by row,
        # so a later spelling in this batch is judged against what an earlier
        # one just wrote: the newest image wins, an older one is skipped.
        # An image that replaces one this batch already wrote supersedes it: the
        # earlier image counts as skipped, so written + skipped = rows and the
        # destination holds one row per database-equal key.
        written = 0
        touched: set[int] = set()
        for row in rows:
            stale, stored_rowids = _sqlite_stale_by_db_key(
                cur, table_quoted, target_cols, conflict_cols, row, allow_equal_lsn
            )
            if stale:
                skipped += 1
                continue
            applied = _sqlite_update_insert_upsert(
                cur, table_quoted, target_cols, conflict_cols, update_cols, insert_cols, [row],
                kept_markers=kept_markers,
            )
            if not applied or stored_rowids & touched:
                skipped += 1
            else:
                written += 1
            touched |= _sqlite_rowids_by_db_key(cur, table_quoted, target_cols, conflict_cols, row)
        return written, empty_pk_skipped + skipped
    written = _sqlite_update_insert_upsert(
        cur,
        table_quoted,
        target_cols,
        conflict_cols,
        update_cols,
        insert_cols,
        rows,
    )
    return written, empty_pk_skipped + skipped


def _sqlite_physical_lattice(cur: Any, table_name: str) -> tuple[str, ...]:
    from services.mirror_engine import lattice_column_names

    cur.execute(f"PRAGMA table_info({quote_sql_identifier(table_name)})")  # nosec B608
    return lattice_column_names([row[1] for row in cur.fetchall()])


def _project_row(row: Any, target_cols: list[str], cols: list[str]) -> tuple[Any, ...]:
    if isinstance(row, dict):
        return tuple(row.get(c) for c in cols)
    return tuple(row[target_cols.index(c)] for c in cols)


def _sqlite_stale_by_db_key(
    cur: Any,
    table_quoted: str,
    target_cols: list[str],
    conflict_cols: list[str],
    row: Any,
    allow_equal_lsn: bool,
) -> tuple[bool, set[int]]:
    """``(stale, stored rowids)``: stale when ``row``'s ``_df_lsn`` is not newer
    than every LSN SQLite stores under the same key, as SQLite itself matches
    keys. Same rule as ``filter_stale_lsn_rows`` (``lsn_is_newer``; equal only
    when allowed)."""
    from connectors.writer_common import DF_LSN_COL, lsn_is_newer

    where_sql = " AND ".join(f"{quote_sql_identifier(c)}=?" for c in conflict_cols)
    incoming = _project_row(row, target_cols, [DF_LSN_COL])[0]
    cur.execute(
        f"SELECT rowid, {quote_sql_identifier(DF_LSN_COL)} FROM {table_quoted} "  # nosec B608
        f"WHERE {where_sql}",
        _project_row(row, target_cols, conflict_cols),
    )
    found = cur.fetchall()

    def _ok(prior: Any) -> bool:
        if (
            allow_equal_lsn
            and incoming not in (None, "")
            and prior not in (None, "")
            and str(incoming).strip() == str(prior).strip()
        ):
            return True
        return lsn_is_newer(incoming, prior)

    return not all(_ok(hit[1]) for hit in found), {int(hit[0]) for hit in found}


def _sqlite_rowids_by_db_key(
    cur: Any, table_quoted: str, target_cols: list[str], conflict_cols: list[str], row: Any
) -> set[int]:
    where_sql = " AND ".join(f"{quote_sql_identifier(c)}=?" for c in conflict_cols)
    cur.execute(
        f"SELECT rowid FROM {table_quoted} WHERE {where_sql}",  # nosec B608
        _project_row(row, target_cols, conflict_cols),
    )
    return {int(hit[0]) for hit in cur.fetchall()}


def _sqlite_update_insert_upsert(
    cur: Any,
    table_quoted: str,
    target_cols: list[str],
    conflict_cols: list[str],
    update_cols: list[str],
    insert_cols: list[str],
    rows: list[Any],
    *,
    kept_markers: list[str] | None = None,
) -> int:
    """sqlite3 spelling of ``merge_dialects.update_insert_upsert``. Never DELETE.

    SQLite decides key equality (``COLLATE NOCASE`` / ``RTRIM`` keys match
    across spellings): UPDATE by key, then INSERT … SELECT … WHERE NOT EXISTS.
    With no SET columns (skip_duplicates) only absent keys insert, and the
    count returned is the rows inserted, so kept keys are not counted written.
    """
    where_sql = " AND ".join(f"{quote_sql_identifier(c)}=?" for c in conflict_cols)
    keys = [_project_row(row, target_cols, conflict_cols) for row in rows]
    if update_cols:
        set_sql = ", ".join(f"{quote_sql_identifier(c)}=?" for c in update_cols)
        cur.executemany(
            f"UPDATE {table_quoted} SET {set_sql} WHERE {where_sql}",  # nosec B608
            [_project_row(row, target_cols, update_cols) + key for row, key in zip(rows, keys)],
        )
    cols_sql = ", ".join(quote_sql_identifier(c) for c in insert_cols)
    ph = ", ".join("?" for _ in insert_cols)
    insert_sql = (
        f"INSERT INTO {table_quoted} ({cols_sql}) SELECT {ph} "  # nosec B608
        f"WHERE NOT EXISTS (SELECT 1 FROM {table_quoted} WHERE {where_sql})"
    )
    values = [_project_row(row, target_cols, insert_cols) + key for row, key in zip(rows, keys)]
    if update_cols:
        cur.executemany(insert_sql, values)
        return len(rows)
    # skip_duplicates: row by row, so each kept key is known and marked for
    # Gate-8 under both spellings (the source key and the stored key SQLite
    # matched, which differ under NOCASE / RTRIM).
    from connectors.writer_common import identity_marker

    pk_sql = ", ".join(quote_sql_identifier(c) for c in conflict_cols)
    inserted = 0
    for key, one in zip(keys, values):
        cur.execute(insert_sql, one)
        if cur.rowcount == 1:
            inserted += 1
            continue
        if kept_markers is None:
            continue
        cur.execute(
            f"SELECT {pk_sql} FROM {table_quoted} WHERE {where_sql} LIMIT 1",  # nosec B608
            key,
        )
        stored = cur.fetchone()
        for marker in dict.fromkeys(
            identity_marker(tuple(k)) for k in (key, tuple(stored) if stored else key)
        ):
            kept_markers.append(marker)
    return inserted


def _sqlite_duplicate_key_message(
    exc: BaseException,
    conflict_cols: list[str],
    target_cols: list[str],
    batch: list[Any],
) -> str:
    """Name the key columns and the first row's key values (QA R2-071)."""
    names = [c for c in conflict_cols if c in target_cols]
    sample = ""
    if names and batch:
        row = batch[0]
        parts = []
        for name in names:
            idx = target_cols.index(name)
            value = row[idx] if isinstance(row, (list, tuple)) and idx < len(row) else "?"
            parts.append(f"{name}={value!r}")
        sample = ", ".join(parts)
    key = ", ".join(names) or "PRIMARY KEY"
    detail = f" — first row {sample}" if sample else ""
    return f"duplicate key ({key}){detail}: {exc}"


def _sqlite_table_exists(path: str, table: str) -> bool:
    """True when ``table`` is already in this file. Never creates the file."""
    from pathlib import Path

    from connectors.sqlite_common import sqlite_readonly_uri

    if not path or path == ":memory:" or not Path(path).is_file():
        return False
    conn = sqlite3.connect(sqlite_readonly_uri(path), uri=True, timeout=8)
    try:
        row = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=? LIMIT 1",
            (table,),
        ).fetchone()
        return row is not None
    finally:
        conn.close()


def _sqlite_live_columns(path: str, table: str) -> dict[str, str]:
    """``{column: declared type}`` of an existing table; ``{}`` when it is absent."""
    if not _sqlite_table_exists(path, table):
        return {}
    from connectors.sqlite_common import sqlite_readonly_uri

    conn = sqlite3.connect(sqlite_readonly_uri(path), uri=True, timeout=8)
    try:
        rows = conn.execute("SELECT name, type FROM pragma_table_info(?)", (table,)).fetchall()
        return {str(row[0]): str(row[1] or "") for row in rows if row[0]}
    finally:
        conn.close()


def _stage_is_empty(conn: Any, stage_quoted: str) -> bool:
    """True when the overwrite stage holds no row (a missing stage counts)."""
    try:
        return conn.execute(f"SELECT 1 FROM {stage_quoted} LIMIT 1").fetchone() is None  # nosec B608
    except sqlite3.Error:
        return True


def _publish_sqlite_stage(
    conn: Any,
    *,
    stage_quoted: str,
    stage_name: str,
    live_name: str,
    columns: list[str],
    add_missing_columns: bool = False,
) -> None:
    """Swap the staged load onto the live name in one transaction.

    A reader sees the previous snapshot until this commits, then the full new
    snapshot. A failure leaves the live table untouched.

    The live table is kept (its constraints and identity), so a column the
    stage holds and the live table lacks is added to it first when the run's
    schema evolution was approved (``add_missing_columns``), with the stage's
    declared type, inside the same savepoint: a failed publish rolls the
    ADD COLUMN back with the rows (R7). Unapproved, the INSERT still fails
    closed on the missing column.
    """
    live_quoted = quote_sql_identifier(live_name)
    try:
        with conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=? LIMIT 1",
                (live_name,),
            )
            live_exists = cur.fetchone() is not None
            if not live_exists:
                cur.execute(f"ALTER TABLE {stage_quoted} RENAME TO {live_quoted}")
                return
            col_sql = ", ".join(quote_sql_identifier(c) for c in columns)
            additions: list[str] = []
            if add_missing_columns:
                live_cols = {
                    str(row[0]).lower()
                    for row in cur.execute("SELECT name FROM pragma_table_info(?)", (live_name,))
                }
                stage_types = {
                    str(row[0]): str(row[1] or "")
                    for row in cur.execute(
                        "SELECT name, type FROM pragma_table_info(?)", (stage_name,)
                    )
                }
                for col in columns:
                    if col and col.lower() not in live_cols and col in stage_types:
                        typ = require_safe_type_stamp(
                            stage_types[col], context="sqlite ALTER TABLE ADD COLUMN"
                        )
                        additions.append(
                            f"ALTER TABLE {live_quoted} ADD COLUMN {quote_sql_identifier(col)} {typ}"
                        )
            try:
                cur.execute("SAVEPOINT df_stage_pub")
                for statement in additions:
                    cur.execute(statement)
                cur.execute(f"DELETE FROM {live_quoted}")
                cur.execute(
                    f"INSERT INTO {live_quoted} ({col_sql}) "
                    f"SELECT {col_sql} FROM {stage_quoted}"
                )
                cur.execute(f"DROP TABLE {stage_quoted}")
                cur.execute("RELEASE df_stage_pub")
            except sqlite3.Error:
                # The savepoint undo restores the rows DELETE already removed.
                # Dropping the live table here replaced a landed snapshot with
                # a partial stage (R11-001).
                cur.execute("ROLLBACK TO df_stage_pub")
                raise
    except sqlite3.Error:
        try:
            conn.execute(f"DROP TABLE IF EXISTS {stage_quoted}")
            conn.commit()
        except sqlite3.Error:
            pass
        raise
    del stage_name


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
    """Write records to a SQLite database file."""
    del port, username, password, ssl
    from connectors.writer_common import resolve_writer_backfill

    backfill_new_fields = resolve_writer_backfill(
        backfill_new_fields=backfill_new_fields,
        mappings=mappings,
        schema_policy=_kwargs.get("schema_policy"),
    )
    # X-31: normalize/hybrid contract gate must block before the parent
    # INSERT — a bad child_table_spec must never half-write on the
    # schedule path (interactive preflight already blocked it).
    from connectors.writer_common import early_array_strategy_gate

    _array_gate = early_array_strategy_gate(headers=headers, mappings=mappings)
    if _array_gate:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table_name,
            target_schema=schema or "main",
            checksum="",
            chunks_completed=0,
            error=_array_gate,
        )
    path = sqlite_file_path(database, connection_string, host)
    if not path:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table_name,
            target_schema=schema or "main",
            checksum="",
            chunks_completed=0,
            error="SQLite path is required (database or connection_string).",
        )

    from connectors.sql_write_materialize import sample_sql_source_values

    batch_samples = sample_sql_source_values(
        headers, data_rows, mappings, records=_kwargs.get("records") if isinstance(_kwargs.get("records"), list) else None
    )
    target_cols, logical_types = resolve_target_columns(
        mappings,
        column_types,
        preserve_case=True,
        sample_values_by_source=batch_samples,
        table_exists=False if create_table else None,
        dest_db="sqlite",
    )
    if not target_cols:
        return WriteResult(
            ok=False,
            rows_written=0,
            table_name=table_name,
            target_schema=schema or "main",
            checksum="",
            chunks_completed=0,
            error="No column mappings",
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
                target_schema=schema or "main",
                checksum="",
                chunks_completed=0,
                error=str(exc),
            )

    table_name = sanitize_identifier(table_name, preserve_case=True)
    live_table_name = table_name
    atomic_overwrite = bool(_kwargs.get("atomic_overwrite"))
    stage_batch_idx = int(_kwargs.get("file_batch_idx") or 0)
    stage_total = max(1, int(_kwargs.get("total_chunks") or 1))
    publish_stage = False
    if atomic_overwrite and stage_batch_idx > 1:
        stage_candidate = sanitize_identifier(
            f"{live_table_name}__df_stage", preserve_case=True
        )
        # Stream and file batches are 1-based: index 1 is the first chunk of
        # this attempt, and the stage is supposed to be absent. Only a later
        # chunk with no stage means the committed prefix is already on the
        # live table. Publishing a tail-only stage would replace that prefix.
        if not _sqlite_table_exists(path, stage_candidate):
            atomic_overwrite = False
    if atomic_overwrite:
        # Readers keep the previous snapshot until the last chunk swaps the
        # stage table in one transaction (QA R2-035).
        table_name = sanitize_identifier(
            f"{live_table_name}__df_stage", preserve_case=True
        )
        # Batches are 1-based (index 0 is the buffered adapter's only write),
        # so the last chunk is index == total. ``idx + 1 >= total`` published
        # the stage one chunk early and the tail wrote straight onto the live
        # table: a failure there left a prefix where the old table had been.
        publish_stage = max(stage_batch_idx, 1) >= stage_total
        # A resumed tail (batch index past the first page) must not publish a
        # stage that only holds this session. If the stage from the first pass
        # is gone, those rows are already on the live table.
        if stage_batch_idx > 1:
            probe = sqlite3.connect(path, timeout=8)
            try:
                stage_exists = probe.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name=? LIMIT 1",
                    (table_name,),
                ).fetchone()
            finally:
                probe.close()
            if stage_exists is None:
                atomic_overwrite = False
                publish_stage = False
                table_name = live_table_name
    table_quoted = quote_sql_identifier(table_name)
    # Prefer Studio-probed live DDL over Map stamps (BOOLEAN→TEXT invent cliff).
    from connectors.writer_common import resolve_studio_or_map_dest_types

    live_dest = _kwargs.get("destination_column_types")
    dest_types, studio_err = resolve_studio_or_map_dest_types(
        target_cols,
        mappings,
        column_types,
        logical_types=logical_types,
        studio_types=live_dest if isinstance(live_dest, dict) else None,
        product="SQLite",
        dest_db="sqlite",
    )
    # ddl_types → CREATE/ALTER affinity; tgt_types → Map carriers for quarantine/bind
    # (DATETIME must not collapse to TEXT before TZ→NTZ refuse — audit §2.7).
    target_types: list[str] = []
    tgt_types: list[str] = []
    for i, c in enumerate(target_cols):
        carrier = str(dest_types.get(c) or "").strip()
        if not carrier and not studio_err:
            carrier = str(logical_types[i] if i < len(logical_types) else "").strip()
        bind_c = _sqlite_bind_carrier(carrier)
        tgt_types.append(bind_c)
        target_types.append(sqlite_type(bind_c) if bind_c else "")
    policy = transform_error_policy(error_policy)

    chunks = 0
    written = 0
    rows_skipped = 0
    skipped_identity_keys: list[str] = []
    transform_errors: list[str] = []
    rejected_details: list[dict] = []
    conflict_cols = [c for c in (conflict_columns or []) if c in target_cols]
    rejected_rows = 0
    coerced_null_rows = 0
    source_row_count = 0
    scanned_dest_sig: tuple[str, ...] | None = None

    try:
        # Probe before Map so create-new refuse / rematerialize win over
        # Map-blank invent under partial Studio (generic_sql / PG parity).
        from connectors.writer_common import (
            overlay_physical_bind_types,
            require_physical_types_for_existing_table,
        )

        table_existed = False
        physical: dict[str, str] = {}
        try:
            probe = sqlite3.connect(path, timeout=8)
            try:
                probe_cur = probe.cursor()
                probe_cur.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name=? LIMIT 1",
                    (table_name,),
                )
                table_existed = probe_cur.fetchone() is not None
                probe_cur.execute(f"PRAGMA table_info({table_quoted})")  # nosec B608
                physical = {
                    str(row[1]): str(row[2] or "")
                    for row in probe_cur.fetchall()
                    if row[1]
                }
            finally:
                probe.close()
        except Exception:
            logger.debug("sqlite physical column introspection failed", exc_info=True)
            table_existed = not create_table
            physical = {}

        # An atomic overwrite writes a new stage table that replaces the live
        # one. With approved evolution (propagate / backfill) a source column
        # the live table lacks is an ADD COLUMN on that table, as on every
        # other engine: judge the stage against the live table's columns, so
        # the column takes the additive lane below (its Map type stamp, or a
        # refusal naming it before any write) and not the create-new refusal.
        if (
            not table_existed
            and studio_err
            and backfill_new_fields
            and atomic_overwrite
            and table_name != live_table_name
        ):
            physical = _sqlite_live_columns(path, live_table_name)
        # Create-new: partial Studio must not soft-bind Map VARCHAR.
        if not table_existed and studio_err and not physical:
            return WriteResult(
                ok=False,
                rows_written=0,
                table_name=table_name,
                target_schema=schema or "main",
                checksum="",
                chunks_completed=0,
                error=studio_err,
                rejected_details=rejected_details,
                warnings=transform_errors,
            )

        overlay_err = require_physical_types_for_existing_table(
            table_existed=table_existed,
            physical=physical,
            dialect_label="SQLite",
            # With backfill, ADD COLUMN runs later — only require carriers for
            # columns already on the table (PG/MySQL fetch physical post-ALTER).
            target_cols=(
                [
                    c
                    for c in target_cols
                    if c
                    and (
                        c in physical
                        or str(c).lower() in {str(k).lower() for k in physical}
                    )
                ]
                if (table_existed and backfill_new_fields)
                else target_cols
            ),
        )
        if overlay_err:
            return WriteResult(
                ok=False,
                rows_written=0,
                table_name=table_name,
                target_schema=schema or "main",
                checksum="",
                chunks_completed=0,
                error=overlay_err,
                rejected_details=rejected_details,
                warnings=transform_errors,
            )

        # Partial Studio + ADD: stamp Map target_type into dest_types BEFORE
        # rematerialize/bind so we never coerce against source logical invent
        # then ALTER ADD a different affinity (PG/MySQL order parity).
        if studio_err and backfill_new_fields:
            from connectors.writer_common import gate_additive_types_under_partial_studio

            existing_probe = {str(k) for k in physical.keys() if k}
            stamped_logical, add_err = gate_additive_types_under_partial_studio(
                target_cols=target_cols,
                target_types=[""] * len(target_cols),
                existing=existing_probe,
                mappings=mappings,
                studio_err=studio_err,
                product="SQLite",
                # Identity — dest_types need Map logicals; sqlite_type applied below.
                materialize_stamp=lambda s: str(s or "").strip(),
                col_in_existing=lambda col, ex: (
                    col in ex
                    or str(col).lower() in {str(k).lower() for k in ex}
                ),
                dest_db="sqlite",
                column_types=column_types,
            )
            if add_err:
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=table_name,
                    target_schema=schema or "main",
                    checksum="",
                    chunks_completed=0,
                    error=add_err,
                    rejected_details=rejected_details,
                    warnings=transform_errors,
                )
            for i, col in enumerate(target_cols):
                stamp = str(stamped_logical[i] if i < len(stamped_logical) else "").strip()
                if col and stamp:
                    dest_types[col] = stamp

        if physical:
            from connectors.writer_common import rematerialize_live_dest_types

            # Overlay live carriers for existing columns; additive Map cols keep
            # Map stamps until ALTER ADD COLUMN (schema-evolution parity).
            covered_cols: list[str] = []
            covered_physical: dict[str, str] = {}
            for c in target_cols or []:
                if not c:
                    continue
                hit = (
                    physical.get(c)
                    or physical.get(str(c).lower())
                    or physical.get(str(c).upper())
                )
                if hit and str(hit).strip():
                    covered_cols.append(c)
                    covered_physical[c] = str(hit).strip()
            live_partial = (
                rematerialize_live_dest_types(
                    covered_physical, covered_cols, product="SQLite"
                )
                if covered_cols
                else None
            )
            if covered_cols and live_partial is None:
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=table_name,
                    target_schema=schema or "main",
                    checksum="",
                    chunks_completed=0,
                    error=(
                        "SQLite live DDL incomplete for existing mapped columns — "
                        "refuse Map VARCHAR rematerialize invent. Re-run "
                        "destination schema introspect and retry."
                    ),
                    rejected_details=rejected_details,
                    warnings=transform_errors,
                )
            live_dest_types = dict(dest_types or {})
            if live_partial:
                live_dest_types.update(live_partial)
            carriers_differ = bool(covered_cols) and any(
                str(dest_types.get(c) or "").strip().upper()
                != str(live_dest_types.get(c) or "").strip().upper()
                for c in covered_cols
            )
            # Settle carriers now; the write loop maps once against this image.
            # Keep Map temporal stamps over TEXT/NUMERIC affinity for bind
            # fidelity (PRAGMA cannot express DATETIME vs TIMESTAMPTZ).
            need_remap = carriers_differ or bool(studio_err)
            if need_remap:
                map_dest_before = dict(dest_types or {})
                dest_types = live_dest_types
                target_types = []
                tgt_types = []
                for i, c in enumerate(target_cols):
                    live_c = str(dest_types.get(c) or "").strip()
                    map_c = str(map_dest_before.get(c) or "").strip()
                    if not map_c and not studio_err:
                        map_c = str(
                            logical_types[i] if i < len(logical_types) else ""
                        ).strip()
                    carrier = _sqlite_bind_carrier(map_c, live_c)
                    if not carrier and studio_err:
                        return WriteResult(
                            ok=False,
                            rows_written=0,
                            table_name=table_name,
                            target_schema=schema or "main",
                            checksum="",
                            chunks_completed=0,
                            error=(
                                f"SQLite mapped field {c!r} lacks live/Map carrier "
                                "under partial Studio — refuse logical bind invent."
                            ),
                            rejected_details=rejected_details,
                            warnings=transform_errors,
                        )
                    if carrier:
                        dest_types[c] = carrier
                    tgt_types.append(carrier)
                    target_types.append(sqlite_type(carrier) if carrier else "")
            else:
                tgt_types = overlay_physical_bind_types(
                    target_cols, tgt_types, physical
                )

        from connectors.sql_write_materialize import (
            SqlWriteAccumulator,
            dest_types_signature,
            ensure_sql_source_spool,
            sql_source_from_writer,
        )

        extra = (
            _kwargs.get("dest_extra")
            if isinstance(_kwargs.get("dest_extra"), dict)
            else {}
        )
        _sql_src = sql_source_from_writer(_kwargs, extra)
        spool, close_spool = ensure_sql_source_spool(
            headers=headers,
            data_rows=data_rows,
            records=_sql_src["records"],
            mappings=mappings,
            extra=extra,
            source_spool=_sql_src.get("source_spool"),
            spill_max=_sql_src.get("source_spill_max"),
        )
        source_row_count = int(getattr(spool, "row_count", 0) or 0)

        def _cleanup_spool() -> None:
            nonlocal close_spool
            if not close_spool:
                return
            close_spool = False
            try:
                spool.close()
            except Exception:
                logger.debug("sqlite source spool close skipped", exc_info=True)

        write_acc = SqlWriteAccumulator(
            target_cols=target_cols,
            dest_db_type="sqlite",
            dest_types=dest_types if isinstance(dest_types, dict) else {},
            dialect_label="SQLite",
        )
        _sqlite_finish_kwargs = dict(
            headers=headers,
            data_rows=data_rows,
            mappings=mappings,
            target_cols=target_cols,
            column_types=column_types,
            dest_types=dest_types,
            tgt_types=tgt_types,
            policy=policy,
            conflict_columns=conflict_cols or None,
            write_mode=write_mode,
            destination_pk_columns=list(conflict_columns or []) or None,
            destination_column_nullability=_kwargs.get(
                "destination_column_nullability"
            ),
            empty_cells_as_null=bool(_kwargs.get("empty_cells_as_null")),
            records=None,
            source_spool=spool,
            extra=extra,
            materialize_batch=_sql_src["materialize_batch"],
        )
        if policy == "fail":
            scan_acc, source_row_count, scanned_tgt = _sqlite_scan_finished_bundles(
                **_sqlite_finish_kwargs
            )
            if scanned_tgt:
                tgt_types = scanned_tgt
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
            if _map_abort:
                _cleanup_spool()
                return WriteResult(
                    ok=False,
                    rows_written=0,
                    table_name=table_name,
                    target_schema=schema or "main",
                    checksum="",
                    chunks_completed=0,
                    error=_map_abort
                    or f"Transform errors: {'; '.join(transform_errors[:3])}",
                    rejected_rows=rejected_rows,
                    rejected_details=rejected_details,
                    warnings=transform_errors,
                )
        del scanned_dest_sig

        chunks = max(1, (source_row_count + CHUNK_SIZE - 1) // CHUNK_SIZE) if source_row_count else 0
        placeholders = ", ".join("?" for _ in target_cols)
        insert = f"INSERT INTO {table_quoted} ({', '.join(quote_sql_identifier(c) for c in target_cols)}) VALUES ({placeholders})"  # nosec B608

        # Insert-mode writes are the only ones a retry can duplicate; upserts
        # converge on their conflict key. The ledger needs a job id to tell an
        # interrupted attempt apart from a fresh one.
        ledger_job_id = str(_kwargs.get("job_id") or "")
        ledger_batch_key = str(_kwargs.get("write_batch_key") or "")
        use_ledger = bool(
            ledger_job_id
            and ledger_batch_key
            and not (write_mode == "upsert" and conflict_cols)
        )
        ledger_chunks_skipped = 0

        conn = sqlite3.connect(path, timeout=8)
        tune_sqlite_connection(conn)
        try:
            # Schema setup in its own transaction.
            with conn:
                cur = conn.cursor()
                if use_ledger:
                    try:
                        ensure_raw_write_ledger(cur, dialect="sqlite")
                    except sqlite3.Error as exc:
                        logger.warning(
                            "SQLite write ledger unavailable, retries of this "
                            "insert cannot be de-duplicated: %s",
                            exc,
                        )
                        use_ledger = False
                if create_table:
                    from services.schema_fidelity import (
                        create_key_inputs,
                        empty_unsupported_report,
                        render_create_column_defs,
                        resolve_create_fidelity_plan,
                    )

                    try:
                        # Index 0 (buffered adapter) and index 1 (first stream
                        # chunk) both start the stage. A later chunk appends.
                        recreate_stage = atomic_overwrite and stage_batch_idx <= 1
                        if recreate_stage:
                            cur.execute(f"DROP TABLE IF EXISTS {table_quoted}")
                        fidelity_plan = resolve_create_fidelity_plan(
                            source_schema_catalog=_kwargs.get("source_schema_catalog"),
                            mappings=mappings,
                            target_columns=target_cols,
                            target_types=target_types,
                            dest_dialect="sqlite",
                            table_already_exists=bool(table_existed) and not recreate_stage,
                            dest_table=live_table_name,
                            **create_key_inputs(write_mode=write_mode, conflict_columns=list(conflict_cols), carry_source_keys=bool(_kwargs.get("carry_source_keys"))),
                        )
                    except Exception as exc:
                        logger.warning(
                            "SQLite schema fidelity plan failed (types-only CREATE): %s",
                            exc,
                        )
                        fidelity_plan = None
                        _kwargs["_schema_fidelity_report"] = empty_unsupported_report(
                            source_dialect="",
                            dest_dialect="sqlite",
                            reason=(
                                f"Schema fidelity planner raised ({type(exc).__name__}); "
                                "create-new emitted column types only."
                            ),
                        ).to_dict()
                    if fidelity_plan is not None:
                        if fidelity_plan.column_renames and fidelity_plan.dest_columns:
                            target_cols = list(fidelity_plan.dest_columns)
                            # INSERT was built before CREATE; rebuild after collision remaps.
                            placeholders = ", ".join("?" for _ in target_cols)
                            insert = (
                                f"INSERT INTO {table_quoted} ("
                                f"{', '.join(quote_sql_identifier(c) for c in target_cols)}"
                                f") VALUES ({placeholders})"
                            )
                        col_defs = render_create_column_defs(
                            columns=target_cols,
                            types=target_types,
                            plan=(None if table_existed else fidelity_plan),
                            dialect="sqlite",
                        )
                        cur.execute(
                            f"CREATE TABLE IF NOT EXISTS {table_quoted} ({col_defs})"
                        )
                        from services.schema_fidelity import apply_post_create_sql

                        # A refused CREATE INDEX downgrades that index in the
                        # certificate instead of failing the load.
                        apply_post_create_sql(fidelity_plan, cur.execute)
                        # Re-read the destination catalog and settle PK / NOT NULL
                        # / DEFAULT / UNIQUE from what SQLite actually took — an
                        # emitted clause is a claim, not proof. Only for create-new
                        # (we did not touch an existing table's structure).
                        if not table_existed:
                            from services.schema_fidelity import (
                                certify_structure_on_destination,
                            )

                            certify_structure_on_destination(
                                fidelity_plan,
                                dialect="sqlite",
                                schema="",
                                table=table_name,
                                fetchall=lambda sql, params: list(
                                    cur.execute(sql, params).fetchall()
                                ),
                            )
                        _kwargs["_schema_fidelity_report"] = fidelity_plan.report.to_dict()
                    else:
                        require_safe_type_stamps(
                            target_types, context="sqlite CREATE TABLE column"
                        )
                        col_defs = ", ".join(
                            f"{quote_sql_identifier(c)} {t}"
                            for c, t in zip(target_cols, target_types)
                        )
                        cur.execute(
                            f"CREATE TABLE IF NOT EXISTS {table_quoted} ({col_defs})"
                        )
                        _kwargs.setdefault(
                            "_schema_fidelity_report",
                            empty_unsupported_report(
                                source_dialect="",
                                dest_dialect="sqlite",
                                reason=(
                                    "Schema fidelity plan unavailable; "
                                    "create-new emitted column types only."
                                ),
                            ).to_dict(),
                        )

                if backfill_new_fields:
                    existing = {
                        row[1]
                        for row in cur.execute(f"PRAGMA table_info({table_quoted})")
                    }
                    from connectors.writer_common import (
                        gate_additive_types_under_partial_studio,
                    )

                    target_types, add_err = gate_additive_types_under_partial_studio(
                        target_cols=target_cols,
                        target_types=target_types,
                        existing=existing,
                        mappings=mappings,
                        studio_err=studio_err,
                        product="SQLite",
                        materialize_stamp=sqlite_type,
                        dest_db="sqlite",
                        column_types=column_types,
                    )
                    if add_err:
                        _cleanup_spool()
                        return WriteResult(
                            ok=False,
                            rows_written=0,
                            table_name=table_name,
                            target_schema=schema or "main",
                            checksum="",
                            chunks_completed=0,
                            error=add_err,
                            rejected_details=rejected_details,
                            warnings=transform_errors,
                        )
                    for col, typ in zip(target_cols, target_types):
                        if col not in existing:
                            typ = require_safe_type_stamp(
                                typ, context="sqlite ALTER TABLE ADD COLUMN"
                            )
                            try:
                                cur.execute(
                                    f"ALTER TABLE {table_quoted} ADD COLUMN {quote_sql_identifier(col)} {typ}"
                                )
                            except sqlite3.OperationalError as exc:
                                # Fail closed — silent skip invents schema drift.
                                _cleanup_spool()
                                return WriteResult(
                                    ok=False,
                                    rows_written=0,
                                    table_name=table_name,
                                    target_schema=schema or "main",
                                    checksum="",
                                    chunks_completed=0,
                                    error=(
                                        f"SQLite ADD COLUMN {col!r} failed: {exc} — "
                                        "refuse silent schema drift."
                                    ),
                                    rejected_details=rejected_details,
                                    warnings=transform_errors,
                                )

            # Fail already scanned this dest_types image — do not duplicate
            # map/quarantine details. Quarantine collects them on this pass.
            collect_map_details = policy != "fail"
            writing = True
            chunk_idx = 0
            wrote_sparse = False
            row_offset = 0
            if write_mode == "upsert" and conflict_cols:
                write_acc.conflict_columns = [
                    c for c in conflict_cols if c in target_cols
                ]
            for finished in iter_sqlite_finished_bundles(**_sqlite_finish_kwargs):
                if collect_map_details:
                    rejected_details.extend(finished.rejected_details)
                    transform_errors.extend(finished.transform_errors)
                if writing and reject_on_strict_policy(
                    policy, rejected_details, "SQLite", transform_errors
                ):
                    writing = False
                    write_acc.stop_writing()
                if writing:
                    if finished.sparse_rows and write_mode == "upsert" and conflict_cols:
                        with conn:
                            cur = conn.cursor()
                            sparse_written, sparse_skipped, sparse_checksum = (
                                _sqlite_apply_sparse_upsert(
                                    cur,
                                    table_name,
                                    target_cols,
                                    conflict_cols,
                                    finished.sparse_rows,
                                )
                            )
                        written += sparse_written
                        rows_skipped += sparse_skipped
                        write_acc.add_accepted(list(sparse_checksum))
                        wrote_sparse = True
                    dense = list(finished.dense_rows)
                    if write_mode == "upsert" and conflict_cols:
                        from connectors.writer_common import partition_dense_upsert_rows

                        # Hold null keys out before the accumulator counts them
                        # as accepted. The upsert helper partitions again; a
                        # row already removed is not counted a second time.
                        dense = partition_dense_upsert_rows(
                            dense,
                            [c for c in conflict_cols if c in target_cols],
                            target_cols=target_cols,
                            rejected_details=rejected_details,
                            policy=policy,
                            source_row_numbers=list(finished.dense_row_numbers or [])
                            or None,
                        )
                        from connectors.writer_common import drop_stored_key_rows

                        dense, kept_keys, _ = drop_stored_key_rows(
                            conn.cursor(),
                            table_name,
                            schema or None,
                            [c for c in conflict_cols if c in target_cols],
                            dense,
                            target_cols,
                            quote='"',
                            placeholder="?",
                        )
                        rows_skipped += len(kept_keys)
                        skipped_identity_keys.extend(kept_keys)
                    for offset in range(0, len(dense), CHUNK_SIZE) if dense else []:
                        batch = _wide_ints_as_text(dense[offset : offset + CHUNK_SIZE])
                        start = row_offset + offset
                        with conn:
                            # D102: stop the NEXT chunk when the job was
                            # cancelled — post-commit on_checkpoint alone lets
                            # one in-flight batch land.
                            from services.cancel_check import cancel_checkpoint

                            cancel_checkpoint(written)
                            cur = conn.cursor()
                            already = (
                                raw_chunk_rows_written(
                                    cur,
                                    dialect="sqlite",
                                    job_id=ledger_job_id,
                                    batch_key=ledger_batch_key,
                                    chunk_idx=chunk_idx,
                                )
                                if use_ledger
                                else None
                            )
                            if already is not None:
                                written += already
                                ledger_chunks_skipped += 1
                            elif write_mode == "upsert" and conflict_cols:
                                chunk_written, chunk_skipped = _sqlite_upsert_batch(
                                    cur,
                                    table_name,
                                    target_cols,
                                    batch,
                                    conflict_cols,
                                    schema=schema or None,
                                    rejected_details=rejected_details,
                                    policy=policy,
                                    row_offset=start,
                                    allow_equal_lsn=bool(_kwargs.get("allow_equal_lsn")),
                                    kept_markers=skipped_identity_keys,
                                )
                                written += chunk_written
                                rows_skipped += chunk_skipped
                            else:
                                from services.null_marker_guard import refuse_unbound_marker

                                refuse_unbound_marker(batch, table=table_name)  # no NULL marker as text
                                try:
                                    cur.executemany(insert, batch)
                                except sqlite3.IntegrityError as exc:
                                    raise sqlite3.IntegrityError(
                                        _sqlite_duplicate_key_message(
                                            exc, conflict_cols, target_cols, batch
                                        )
                                    ) from exc
                                written += len(batch)
                                if use_ledger:
                                    mark_raw_chunk_committed(
                                        cur,
                                        dialect="sqlite",
                                        job_id=ledger_job_id,
                                        batch_key=ledger_batch_key,
                                        chunk_idx=chunk_idx,
                                        rows_written=len(batch),
                                        row_start=start,
                                        row_end=start + len(batch) - 1,
                                        attempt=1,
                                    )
                        if on_checkpoint:
                            on_checkpoint(chunk_idx + 1, max(chunks, chunk_idx + 1), written)
                        chunk_idx += 1
                    write_acc.note_collapsed_duplicates(
                        finished.collapsed_duplicate_rows
                    )
                    write_acc.add_accepted(dense)
                    row_offset += len(dense)
                del finished
            chunks = chunk_idx
            if ledger_chunks_skipped:
                transform_errors.append(
                    f"Skipped {ledger_chunks_skipped} chunk(s) already committed by a "
                    "previous attempt (write ledger prevented duplicate rows)"
                )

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
            _final_abort = reject_on_strict_policy(policy, rejected_details, "SQLite")
            if _final_abort:
                _cleanup_spool()
                return WriteResult(
                    ok=False,
                    rows_written=written,
                    table_name=table_name,
                    target_schema=schema or "main",
                    checksum="",
                    chunks_completed=chunks or (1 if wrote_sparse else 0),
                    error=_final_abort,
                    rejected_rows=accounted_rejected_rows(
                        rejected_rows,
                        source_count=len(data_rows),
                        written=written,
                        rows_skipped=rows_skipped,
                    ),
                    rejected_details=rejected_details,
                    coerced_null_rows=coerced_null_rows,
                    rows_skipped=rows_skipped,
                    warnings=transform_errors,
                )

            if (
                publish_stage
                and not written
                and rejected_rows
                and not skipped_identity_keys
                and _stage_is_empty(conn, table_quoted)
            ):
                # Every row of this overwrite was held out to quarantine:
                # publishing the empty stage would replace the live table with
                # nothing. Keep the live snapshot; the run refuses itself.
                conn.execute(f"DROP TABLE IF EXISTS {table_quoted}")  # nosec B608
                conn.commit()
                publish_stage = False
                table_name = live_table_name
            if publish_stage:
                _publish_sqlite_stage(
                    conn,
                    stage_quoted=table_quoted,
                    stage_name=table_name,
                    live_name=live_table_name,
                    columns=target_cols,
                    add_missing_columns=bool(backfill_new_fields),
                )
                table_name = live_table_name
            meta_out = write_acc.gate8_meta(conflict_columns=conflict_cols or None)
            if skipped_identity_keys:
                meta_out["skipped_identity_keys"] = list(skipped_identity_keys)
            fid_report = _kwargs.get("_schema_fidelity_report")
            if isinstance(fid_report, dict):
                meta_out = dict(meta_out or {})
                meta_out["schema_fidelity"] = fid_report
            _cleanup_spool()
            return WriteResult(
                ok=True,
                rows_written=written,
                table_name=table_name,
                target_schema=schema or "main",
                checksum=write_acc.digest(),
                chunks_completed=chunks or (1 if wrote_sparse else 0),
                rejected_rows=accounted_rejected_rows(
                    rejected_rows,
                    source_count=len(data_rows),
                    written=written,
                    rows_skipped=rows_skipped,
                ),
                rejected_details=rejected_details,
                coerced_null_rows=coerced_null_rows,
                rows_skipped=rows_skipped,
                warnings=transform_errors,
                meta=meta_out,
            )
        finally:
            conn.close()
            _cleanup_spool()
    except TransferCancelled:
        # D102: cancel is control flow, not a write failure — the engine
        # needs the typed exception to mark the job cancelled and report
        # the committed prefix. A generic WriteResult(ok=False) would hide
        # it as a failure.
        raise
    except Exception as exc:
        cleanup = locals().get("_cleanup_spool")
        if callable(cleanup):
            cleanup()
        return WriteResult(
            ok=False,
            rows_written=written,
            table_name=table_name,
            target_schema=schema or "main",
            checksum="",
            chunks_completed=chunks,
            error=str(exc),
            rejected_details=rejected_details if "rejected_details" in locals() else [],
            rows_skipped=rows_skipped if "rows_skipped" in locals() else 0,
        )


_SQLITE_INT_MIN, _SQLITE_INT_MAX = -(2**63), 2**63 - 1


def _wide_ints_as_text(rows: list[Any]) -> list[Any]:
    """Bind an integer outside SQLite's signed 64-bit range as its exact text.

    DATA-17: Validate passed BIGINT UNSIGNED -> SQLite, then the run died with
    the driver's "Python int too large to convert to SQLite INTEGER". Its
    create-new carrier is TEXT, which keeps the digits exactly.
    """
    def _cell(value: Any) -> Any:
        if type(value) is int and not _SQLITE_INT_MIN <= value <= _SQLITE_INT_MAX:
            return str(value)
        return value

    out: list[Any] = []
    for row in rows:
        if isinstance(row, tuple) and any(type(v) is int for v in row):
            out.append(tuple(_cell(v) for v in row))
        elif isinstance(row, list) and any(type(v) is int for v in row):
            out.append([_cell(v) for v in row])
        else:
            out.append(row)
    return out
