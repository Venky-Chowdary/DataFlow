"""Inferred-delete (mirror) support for full-refresh SQL transfers.

A mirror sync keeps the destination table in sync with the source:
- source rows are upserted (business columns only)
- destination rows no longer in the source are soft-deleted (``_deleted``
  set, ``_deleted_at`` stamped, the physical row kept) -- the default; a
  stream contract may declare ``delete_mode="hard"`` to DELETE them instead
- rows that reappear after being deleted are reactivated.

``_deleted`` is dest-owned lattice, not a business column. Fivetran SET
``_fivetran_deleted=false`` on every synced row, so this-run reactivate is
invisible and physical ``COUNT(*)`` never drops (the Fivetran hole). Our
writer never SET / INSERT the lattice: new keys take dest DEFAULT (active);
existing tombstones stay tombstones until this module's inferred-delete
pass transitions them. Dest-after ``currently deleted ∩ snapshot`` then
equals dest-before tombstone ∩ snapshot — the writer cannot un-delete
first. Delete+insert fallback is forbidden while the lattice column exists
(INSERT DEFAULT would materialize active). Native ON CONFLICT / MERGE SET
exclude the lattice; the portable UPDATE+INSERT fallback in
``connectors.merge_dialects`` is the same identity when no unique index
exists.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Iterator
from typing import Any

from services.dialect_profiles import quote_stored_identifier
from services.engine_pool import release_engine
from services.staging_reaper import (
    drop_staging_table,
    reap_orphan_staging,
    staging_age_seconds,
    staging_table_name,
)

SOFT_DELETE_COLUMN = "_deleted"
#: When the inferred-delete pass flagged the row (NULL while active).
SOFT_DELETE_AT_COLUMN = "_deleted_at"
_KEY_SEP = "\x1f"


#: Internal measure-only mode: count what a sweep would remove, change nothing.
COUNT_ONLY = "count"


def resolve_mirror_delete_mode(contract: Any = None, options: Any = None) -> str:
    """The mirror delete behaviour a run applies: ``soft`` unless declared.

    Studio, the schedule form, help docs and docs/use/sync-modes.md all
    promise a soft delete (``_deleted``; physical COUNT(*) stays). An
    undeclared contract defaulted to a hard DELETE, so QA's mirror dropped
    552 -> 540 rows with no ``_deleted`` column (QA demo 1030). ``hard`` is an
    explicit opt-in on the stream contract (``delete_mode``). The vocabulary
    is ``transfer_policy_values`` (``delete_mode_for``): an unknown spelling,
    or ``off`` (which a mirror does not offer), is refused with the list.
    """
    from services.transfer_policy_values import DELETE_MODE_DEFAULTS, delete_mode_for

    declared = (
        (getattr(contract, "delete_mode", "") if contract is not None else "")
        or (options or {}).get("delete_mode")
        or ""
    )
    return delete_mode_for(declared, "mirror") or DELETE_MODE_DEFAULTS["mirror"]


def lattice_column_names(columns: Any) -> tuple[str, ...]:
    """Dest-owned mirror lattice columns present on this table object."""
    folded = {SOFT_DELETE_COLUMN.casefold(), SOFT_DELETE_AT_COLUMN.casefold()}
    found: list[str] = []
    for raw in columns:
        name = str(getattr(raw, "name", raw) or "")
        if name and name.casefold() in folded:
            found.append(name)
    return tuple(found)


def upsert_set_columns(
    target_cols: list[str],
    conflict_cols: list[str] | None = None,
    lattice: tuple[str, ...] | None = None,
) -> list[str]:
    """Columns eligible for ON CONFLICT / ON DUPLICATE / MERGE SET.

    Dest-owned lattice is never SET — that is the Fivetran
    ``_fivetran_deleted=false`` hole. Conflict/PK columns are never SET.
    Pass a physical probe as ``lattice`` when the mapped column list omits
    ``_deleted``; otherwise names present on ``target_cols`` are excluded.

    ``dedupe_skip`` (duplicate policy) returns no SET columns so MERGE /
    ON CONFLICT keeps the existing row and only inserts new keys.
    """
    try:
        from services.duplicate_policy import current_match_action

        if current_match_action() == "skip":
            return []
    except Exception:
        pass
    names = lattice if lattice is not None else lattice_column_names(target_cols)
    owned = {str(n).casefold() for n in names}
    conflict = {str(c) for c in (conflict_cols or [])}
    return [
        c
        for c in target_cols
        if c not in conflict and str(c).casefold() not in owned
    ]


def upsert_insert_columns(
    target_cols: list[str],
    lattice: tuple[str, ...] | None = None,
) -> list[str]:
    """INSERT column list with dest-owned lattice removed.

    New keys take dest DEFAULT (active). Existing keys must not be rewritten
    by INSERT of the lattice column.
    """
    names = lattice if lattice is not None else lattice_column_names(target_cols)
    owned = {str(n).casefold() for n in names}
    return [c for c in target_cols if str(c).casefold() not in owned]


def lattice_columns_on_table(conn: Any, table_obj: Any) -> tuple[str, ...]:
    """Lattice columns on the *physical* dest table, not the mapped write Table.

    ``_build_table_for_write`` builds a Table from Map target columns, so
    ``table_obj.c`` does not include ``_deleted`` added by the inferred-delete
    pass. Trusting that shape would keep delete+insert as the fallback and
    INSERT DEFAULT would un-delete. Probe once per Table (cached on
    ``table_obj.info``).
    """
    info = getattr(table_obj, "info", None)
    if isinstance(info, dict) and "df_mirror_lattice" in info:
        return tuple(info["df_mirror_lattice"])
    found = lattice_column_names(getattr(table_obj, "c", []) or [])
    if not found:
        found = _probe_physical_lattice(conn, table_obj)
    if isinstance(info, dict):
        info["df_mirror_lattice"] = found
    return found


def _dialect_of(conn: Any) -> str:
    return str(getattr(getattr(conn, "dialect", None), "name", "") or "")


def _probe_physical_lattice(conn: Any, table_obj: Any) -> tuple[str, ...]:
    """SELECT 1=0 of the lattice column. Failure must not abort the write txn.

    The column is qualified by a table alias: SQLite reads an unknown *bare*
    double-quoted name as a string literal, so ``SELECT "_deleted" FROM t``
    succeeded on every SQLite table and reported a lattice that is not there.
    """
    import sqlalchemy as sa

    dialect = _dialect_of(conn)
    col_q = quote_stored_identifier(dialect, SOFT_DELETE_COLUMN)
    parts: list[str] = []
    schema = getattr(table_obj, "schema", None)
    if schema:
        parts.append(quote_stored_identifier(dialect, str(schema)))
    name = getattr(table_obj, "name", None)
    if not name:
        return ()
    parts.append(quote_stored_identifier(dialect, str(name)))
    qualified = ".".join(parts)
    nested = None
    try:
        nested = conn.begin_nested()
    except Exception:
        nested = None
    try:
        conn.execute(
            sa.text(f"SELECT df_probe.{col_q} FROM {qualified} df_probe WHERE 1=0")  # nosec B608
        )
        if nested is not None:
            nested.commit()
        return (SOFT_DELETE_COLUMN,)
    except Exception:
        if nested is not None:
            try:
                nested.rollback()
            except Exception as exc:
                logging.getLogger(__name__).debug(
                    "Exception suppressed: %s", exc, exc_info=exc
                )
        return ()


def strip_lattice_from_upsert(
    rows: list[dict[str, Any]],
    update_cols: list[str],
    target_cols: list[str],
    lattice: tuple[str, ...],
) -> tuple[list[dict[str, Any]], list[str], list[str]]:
    """Remove dest-owned lattice columns from upsert SET / INSERT lists.

    Native ON CONFLICT / MERGE SET of ``_deleted`` from the payload (or a
    mapped default 0) is an un-delete the inferred-delete pass never saw.
    INSERT of the lattice column is the same lie: new keys use dest DEFAULT
    (active); existing keys must not be rewritten.
    """
    if not lattice:
        return rows, update_cols, target_cols
    owned = {n.casefold() for n in lattice}

    def keep(name: str) -> bool:
        return str(name).casefold() not in owned

    return (
        [{k: v for k, v in row.items() if keep(k)} for row in rows],
        [c for c in update_cols if keep(c)],
        [c for c in target_cols if keep(c)],
    )


def _qualified_name(table: str, schema: str | None, dialect: str = "") -> str:

    table_quoted = quote_stored_identifier(dialect, table)
    schema_quoted = quote_stored_identifier(dialect, schema) if schema else None
    return f"{schema_quoted}.{table_quoted}" if schema_quoted else table_quoted


def _key_value(record: dict[str, Any], column: str) -> str:
    from connectors.writer_common import conflict_key_wire

    return conflict_key_wire(record.get(column))


def _compose_key(record: dict[str, Any], columns: list[str]) -> str:
    return _KEY_SEP.join(_key_value(record, c) for c in columns)


def _pk_or_clause(
    columns: list[str],
    keys: list[str],
    *,
    prefix: str,
    dialect: str = "",
) -> tuple[str, dict[str, Any]]:
    """Composite-key membership predicate — one owner in ``scd2_engine``."""
    from services.scd2_engine import _pk_or_clause as _owner

    return _owner(columns, keys, prefix=prefix, dialect=dialect)


def _target_columns(
    records_columns: list[str],
    mappings: list[dict[str, Any]] | None,
    source_schema: dict[str, str] | None,
    dest_db: str = "",
) -> list[str]:
    """Return the ordered target column names for checksum comparison."""
    from connectors.writer_common import resolve_target_columns

    if mappings:
        target_cols, _ = resolve_target_columns(
            mappings, source_schema or {}, preserve_case=True, dest_db=dest_db
        )
        return target_cols
    return records_columns


def _stored_mirror_names(
    engine: Any, table: str, schema: str | None, pk_columns: list[str], target_cols: list[str]
) -> dict[str, str]:
    """Stored spelling of the mirror's key and target columns.

    The key columns are the target columns' own key: ``ID`` in the key and
    ``id`` among the targets are one column, never a collision. Each list is
    resolved on its own, so the collision refusal only ever compares distinct
    targets with each other (and distinct key columns with each other).
    """
    from connectors.generic_sql import _resolve_physical_column_idents

    stored = dict(_resolve_physical_column_idents(engine, table, schema, list(pk_columns)))
    if target_cols:
        stored.update(_resolve_physical_column_idents(engine, table, schema, list(target_cols)))
    return stored


def target_fingerprint_types(
    mappings: list[dict[str, Any]] | None,
    source_schema: dict[str, str] | None,
    dest_db: str = "",
) -> dict[str, str]:
    """Target column → logical type, as the write pass fingerprints them."""
    from connectors.writer_common import resolve_target_columns

    if not mappings:
        return {c: str(t) for c, t in (source_schema or {}).items() if t}
    target_cols, logical = resolve_target_columns(
        mappings, source_schema or {}, preserve_case=True, dest_db=dest_db
    )
    return {c: str(t) for c, t in zip(target_cols, logical) if t}


def _ensure_soft_delete_column(
    conn: Any,
    qualified: str,
    soft_delete_column: str,
) -> None:
    import sqlalchemy as sa
    from services.dialect_profiles import (
        sql_bool_false_literal,
        stores_boolean_as_numeric,
        warehouse_sql_quote_dialect,
    )

    dialect_name = _dialect_of(conn)
    col_quoted = quote_stored_identifier(dialect_name, soft_delete_column)
    false_lit = sql_bool_false_literal(dialect_name)
    family = warehouse_sql_quote_dialect(dialect_name)
    if family == "sqlserver" or dialect_name.lower().startswith("mssql"):
        type_sql = "BIT"
    elif family == "oracle":
        type_sql = "NUMBER(1)"
    elif stores_boolean_as_numeric(dialect_name):
        type_sql = "INTEGER"
    else:
        type_sql = "BOOLEAN"
    _add_lattice_column(
        conn, _add_column_ddl(dialect_name, qualified, col_quoted, f"{type_sql} DEFAULT {false_lit}")
    )
    at_quoted = quote_stored_identifier(dialect_name, SOFT_DELETE_AT_COLUMN)
    _add_lattice_column(
        conn, _add_column_ddl(dialect_name, qualified, at_quoted, _timestamp_type(dialect_name))
    )


def _add_column_ddl(dialect: str, qualified: str, col_quoted: str, spec: str) -> str:
    from services.dialect_profiles import warehouse_sql_quote_dialect

    family = warehouse_sql_quote_dialect(dialect)
    if family == "oracle":
        return f"ALTER TABLE {qualified} ADD ({col_quoted} {spec})"
    if family == "sqlserver" or dialect.lower().startswith("mssql"):
        return f"ALTER TABLE {qualified} ADD {col_quoted} {spec}"
    return f"ALTER TABLE {qualified} ADD COLUMN {col_quoted} {spec}"


def _timestamp_type(dialect: str) -> str:
    from services.dialect_profiles import warehouse_sql_quote_dialect

    low = (dialect or "").lower()
    family = warehouse_sql_quote_dialect(dialect)
    if low.startswith("postgres") or low in {"redshift", "duckdb"}:
        return "TIMESTAMPTZ" if low != "redshift" else "TIMESTAMP"
    if low in {"mysql", "mariadb"}:
        return "DATETIME(6)"
    if family == "sqlserver" or low.startswith("mssql"):
        return "DATETIME2"
    if low == "snowflake":
        return "TIMESTAMP_TZ"
    return "TIMESTAMP"


def _add_lattice_column(conn: Any, ddl: str) -> None:
    """ADD the column; an existing column (or a refused ALTER) is not an error."""
    import sqlalchemy as sa

    try:
        conn.execute(sa.text(ddl))
        conn.commit()
    except Exception:
        try:
            conn.rollback()
        except Exception as exc:
            logging.getLogger(__name__).debug("Exception suppressed: %s", exc, exc_info=exc)


def _has_column(conn: Any, qualified: str, column: str) -> bool:
    """SELECT the column WHERE 1=0 inside a savepoint; False when absent.

    Alias-qualified for the same SQLite string-literal reason as
    :func:`_probe_physical_lattice`.
    """
    import sqlalchemy as sa

    col_q = quote_stored_identifier(_dialect_of(conn), column)
    nested = None
    try:
        nested = conn.begin_nested()
    except Exception:
        nested = None
    try:
        conn.execute(
            sa.text(f"SELECT df_probe.{col_q} FROM {qualified} df_probe WHERE 1=0")  # nosec B608
        )
        if nested is not None:
            nested.commit()
        return True
    except Exception:
        if nested is not None:
            try:
                nested.rollback()
            except Exception as exc:
                logging.getLogger(__name__).debug("Exception suppressed: %s", exc, exc_info=exc)
        return False


def _update_deleted_batch(
    conn: Any,
    qualified: str,
    pk_columns: list[str],
    activate_keys: list[str],
    delete_keys: list[str],
    soft_delete_column: str,
) -> tuple[int, int]:
    import sqlalchemy as sa
    from services.dialect_profiles import sql_bool_false_literal, sql_bool_true_literal

    dialect_name = _dialect_of(conn)
    col_quoted = quote_stored_identifier(dialect_name, soft_delete_column)
    true_lit = sql_bool_true_literal(dialect_name)
    false_lit = sql_bool_false_literal(dialect_name)
    activated = 0
    deactivated = 0

    from services.scd2_engine import iter_pk_key_chunks

    try:
        for chunk in iter_pk_key_chunks(activate_keys):
            where_keys, params = _pk_or_clause(
                pk_columns, chunk, prefix="a", dialect=dialect_name
            )
            stmt = f"UPDATE {qualified} SET {col_quoted} = {false_lit} WHERE {where_keys}"  # nosec B608
            activated += conn.execute(sa.text(stmt), params).rowcount or 0
        for chunk in iter_pk_key_chunks(delete_keys):
            where_keys, params = _pk_or_clause(
                pk_columns, chunk, prefix="d", dialect=dialect_name
            )
            stmt = (
                f"UPDATE {qualified} SET {col_quoted} = {true_lit} "  # nosec B608
                f"WHERE {where_keys} "
                f"AND ({col_quoted} IS NULL OR {col_quoted} = {false_lit})"
            )
            deactivated += conn.execute(sa.text(stmt), params).rowcount or 0
        conn.commit()
    except Exception:
        # A swallowed soft-delete would report 0 tombstones as if nothing was
        # deleted; surface it so Gate-8 / the operator see the real failure.
        conn.rollback()
        raise

    return activated, deactivated


def _not_in_keys_pred(
    pk_columns: list[str],
    keys: set[str] | list[str] | None,
    dialect: str,
    key_types: dict[str, Any] | None = None,
) -> tuple[str, dict[str, Any]]:
    """``NOT (key IN …)`` over ``keys`` in predicate-sized chunks; "" when none."""
    from services.scd2_engine import _pk_or_clause as _owner, iter_pk_key_chunks

    if not keys or not pk_columns:
        return "", {}
    clauses: list[str] = []
    params: dict[str, Any] = {}
    for i, chunk in enumerate(iter_pk_key_chunks(sorted(keys))):
        clause, chunk_params = _owner(
            pk_columns, chunk, prefix=f"k{i}", dialect=dialect, column_types=key_types
        )
        clauses.append(f"NOT ({clause})")
        params.update(chunk_params)
    return " AND ".join(clauses), params


def _compute_active_checksum(
    conn: Any,
    qualified: str,
    target_cols: list[str],
    soft_delete_column: str,
    batch_size: int,
    dest_types: dict[str, str] | None = None,
    physical: dict[str, str] | None = None,
    pk_columns: list[str] | None = None,
    exclude_keys: set[str] | None = None,
) -> tuple[int, str]:
    """Active-row digest: one streamed SELECT. Never OFFSET.

    ``exclude_keys`` + ``pk_columns`` (physical key columns) leave out the
    active rows a run kept without writing — keys whose source row was
    quarantined — so the digest is comparable to the rows the run wrote.

    ``physical`` maps a target name to the spelling the catalog stores; the
    digest stays keyed by the target name the write pass fingerprinted.

    ``dest_types`` are the column types the write pass fingerprinted against;
    the read-back must be steered by the same types or a decimal held in a
    text carrier hashes by spelling on one side and by value on the other.
    """
    import sqlalchemy as sa
    from services.dialect_profiles import sql_bool_is_not_true
    from services.reconciliation_api import stream_select_checksum

    dialect_name = _dialect_of(conn)
    stored = physical or {}
    cols_quoted = ",".join(
        quote_stored_identifier(dialect_name, stored.get(c, c)) for c in target_cols
    )
    preds: list[str] = []
    if soft_delete_column:
        col_quoted = quote_stored_identifier(dialect_name, soft_delete_column)
        preds.append(sql_bool_is_not_true(dialect_name, col_quoted))
    # Hard-delete mirror: no lattice column exists — the whole table is the
    # live population.
    keep_pred, params = _not_in_keys_pred(pk_columns or [], exclude_keys, dialect_name)
    if keep_pred:
        preds.append(keep_pred)
    where = f" WHERE {' AND '.join(preds)}" if preds else ""
    sql = f"SELECT {cols_quoted} FROM {qualified}{where}"  # nosec B608
    return stream_select_checksum(
        conn,
        sa.text(sql).bindparams(**params) if params else sa.text(sql),
        target_cols,
        itersize=max(1, int(batch_size)),
        dest_db_type=dialect_name,
        dest_types=dest_types,
    )


def _dest_engine_count(
    conn: Any, sql: str, params: dict[str, Any] | None = None
) -> int | None:
    """Dest-engine COUNT(*). Failure is unmeasured — never 0-from-error.

    The COUNT runs inside a savepoint (``begin_nested``): a COUNT cancelled
    under load used to leave the write transaction aborted, so the soft-delete
    UPDATE that followed failed "current transaction is aborted" (R11, M5b).

    A lock-wait timeout is raised, not unmeasured: another session holds the
    table, so every later COUNT, UPDATE and DELETE of this step queued behind
    the same lock for the whole bound again, one wait per statement, while a
    25-row mirror sat at "Writing batch 1/1" (D360). An unmeasured count is
    also read as 0 by the CDC snapshot sweep ("nothing to remove").
    """
    import sqlalchemy as sa

    from connectors.write_resilience import is_lock_wait_timeout

    nested = None
    try:
        nested = conn.begin_nested()
    except Exception:  # noqa: BLE001 - engines without savepoints count bare
        nested = None
    try:
        row = conn.execute(sa.text(sql), params or {}).fetchone()
        if nested is not None:
            nested.commit()
    except Exception as exc:
        logging.getLogger(__name__).info("mirror transition COUNT failed: %s", exc)
        if nested is not None:
            try:
                nested.rollback()
            except Exception as rb_exc:  # noqa: BLE001 - the COUNT stays unmeasured
                logging.getLogger(__name__).debug("COUNT savepoint rollback failed: %s", rb_exc)
        if is_lock_wait_timeout(exc):
            raise
        return None
    if row is None or row[0] is None:
        return None
    try:
        return int(row[0])
    except (TypeError, ValueError):
        return None


def apply_inferred_deletes_via_staging(
    conn: Any,
    target_qualified: str,
    staging_qualified: str,
    pk_columns: list[str],
    *,
    soft_delete_column: str = SOFT_DELETE_COLUMN,
    dialect: str = "",
    target_table: str = "",
    delete_mode: str = "soft",
    keep_keys: set[str] | None = None,
    key_types: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Set-based inferred deletes: keys in staging stay active; dest \\ staging soft-delete.

    ``keep_keys`` are keys whose source row quarantine held out of staging:
    absent from it, but still in the source, so never deleted (the SCD2-F2
    rule). The ones that were candidates come back as ``kept_current_keys``.

    ``target_table`` is the bare destination table name: the correlated
    predicate refers to the outer row through it (an unaliased table's
    implicit alias on every SQL engine) and to staging through a fixed alias,
    because ``schema.table.column`` inside a subquery is PostgreSQL/MySQL
    leniency that BigQuery (``Unrecognized name: <dataset>``) refuses.

    This-run census is dest-engine COUNT of *transitions* before UPDATE:

    * reactivated = currently deleted AND in staging
    * soft_deleted = currently active AND not in staging

    Because upsert does not own ``_deleted``, currently-deleted ∩ staging
    equals dest-before tombstone ∩ snapshot. Driver ``rowcount`` is not this
    proof (SQLAlchemy may return -1; a reactivate UPDATE that touches
    already-active rows is not a reactivate). ``RETURNING`` / ``OUTPUT`` is
    a future enhancement of this kernel, not a second path. Physical
    ``COUNT(*)`` (including ``_deleted`` rows) is dest-engine, never a
    Python dest scan and never stuffed active COUNT. Does not close
    Gate-8. Unmeasured COUNT stays ``None``.
    """
    import sqlalchemy as sa
    from services.dialect_profiles import (
        sql_bool_false_literal,
        sql_bool_is_not_true,
        sql_bool_is_true,
        sql_bool_true_literal,
    )

    delete_mode = (delete_mode or "soft").strip().lower()
    dialect_name = dialect or _dialect_of(conn)
    col_quoted = quote_stored_identifier(dialect_name, soft_delete_column)
    true_lit = sql_bool_true_literal(dialect_name)
    false_lit = sql_bool_false_literal(dialect_name)
    deleted_pred = sql_bool_is_true(dialect_name, col_quoted)
    active_pred = sql_bool_is_not_true(dialect_name, col_quoted)
    outer_ref = quote_stored_identifier(dialect_name, target_table) if target_table else target_qualified
    stg_alias = "df_stg"
    staging_from = f"{staging_qualified} {stg_alias}"
    join_pred = " AND ".join(
        f"{stg_alias}.{quote_stored_identifier(dialect_name, c)} = "
        f"{outer_ref}.{quote_stored_identifier(dialect_name, c)}"
        for c in pk_columns
    )
    absent_pred = f"NOT EXISTS (SELECT 1 FROM {staging_from} WHERE {join_pred})"
    if keep_keys and delete_mode == "soft":
        # Kept means kept *active*: a key already tombstoned stays as it is.
        _ensure_soft_delete_column(conn, target_qualified, soft_delete_column)
    kept = _kept_absent_keys(
        conn,
        target_qualified,
        pk_columns,
        f"{absent_pred} AND {active_pred}" if delete_mode == "soft" else absent_pred,
        keep_keys,
        dialect_name,
    )
    keep_pred, keep_params = _not_in_keys_pred(pk_columns, kept, dialect_name, key_types)
    if keep_pred:
        absent_pred = f"{absent_pred} AND {keep_pred}"
    kept_out = {"kept_current_keys": kept} if kept else {}

    if delete_mode == COUNT_ONLY:
        # Measure only: how many destination keys this snapshot did not
        # present. Nothing is written — the caller discloses the number
        # when it may not (or was told not to) remove them.
        scanned = _dest_engine_count(
            conn,
            f"SELECT COUNT(*) FROM {target_qualified}",  # nosec B608
        )
        would_delete = _dest_engine_count(
            conn,
            f"SELECT COUNT(*) FROM {target_qualified} WHERE {absent_pred}",  # nosec B608
            keep_params,
        )
        return {
            "soft_deleted": 0,
            "hard_deleted": 0,
            "would_delete": would_delete,
            "reactivated": 0,
            "mirror_delete_mode": COUNT_ONLY,
            "tombstone_rows": 0,
            "physical_rows": scanned,
            "rows_scanned": scanned,
            **kept_out,
        }

    if delete_mode == "hard":
        # D38: the documented mirror behavior — keys missing from this
        # snapshot are DELETEed, not tombstoned behind an undeclared
        # ``_deleted`` lattice column. A dest upgraded from an earlier
        # soft-delete run may still carry the lattice: probe it (savepoint,
        # failure must not abort the write txn), clear flags on rows the
        # snapshot re-presents, then delete every key the snapshot misses —
        # tombstoned or not.
        # Reflect the catalog: a SELECT probe cannot prove the column on
        # SQLite, whose double-quoted-string fallback happily selects a
        # missing identifier as a literal.
        lattice_present = False
        try:
            _probe_table = (
                target_table
                or target_qualified.split(".")[-1].strip('"[]`')
            )
            _cols = sa.inspect(conn).get_columns(_probe_table)
            lattice_present = soft_delete_column in {
                str(c.get("name")) for c in _cols
            }
        except Exception as exc:  # noqa: BLE001
            logging.getLogger(__name__).debug(
                "lattice reflection failed: %s", exc, exc_info=exc
            )
        scanned = _dest_engine_count(
            conn,
            f"SELECT COUNT(*) FROM {target_qualified}",  # nosec B608
        )
        hard_deleted = _dest_engine_count(
            conn,
            f"SELECT COUNT(*) FROM {target_qualified} WHERE {absent_pred}",  # nosec B608
            keep_params,
        )
        if lattice_present:
            at_clear = ""
            if _has_column(conn, target_qualified, SOFT_DELETE_AT_COLUMN):
                at_clear = f", {quote_stored_identifier(dialect_name, SOFT_DELETE_AT_COLUMN)} = NULL"
            conn.execute(
                sa.text(
                    f"UPDATE {target_qualified} SET {col_quoted} = {false_lit}{at_clear} "  # nosec B608
                    f"WHERE {deleted_pred} AND EXISTS "
                    f"(SELECT 1 FROM {staging_from} WHERE {join_pred})"
                )
            )
        conn.execute(
            sa.text(f"DELETE FROM {target_qualified} WHERE {absent_pred}"),  # nosec B608
            keep_params,
        )
        physical = _dest_engine_count(
            conn,
            f"SELECT COUNT(*) FROM {target_qualified}",  # nosec B608
        )
        return {
            "soft_deleted": 0,
            "hard_deleted": hard_deleted,
            "reactivated": 0,
            "mirror_delete_mode": "hard",
            "tombstone_rows": 0,
            "physical_rows": physical,
            "rows_scanned": scanned,
            **kept_out,
        }

    _ensure_soft_delete_column(conn, target_qualified, soft_delete_column)
    reactivated = _dest_engine_count(
        conn,
        f"SELECT COUNT(*) FROM {target_qualified} "  # nosec B608
        f"WHERE {deleted_pred} "
        f"AND EXISTS (SELECT 1 FROM {staging_from} WHERE {join_pred})",
    )
    soft_deleted = _dest_engine_count(
        conn,
        f"SELECT COUNT(*) FROM {target_qualified} "  # nosec B608
        f"WHERE {active_pred} AND {absent_pred}",
        keep_params,
    )
    # ``_deleted_at`` records when the flag was set; a reactivated row clears it.
    at_set = at_clear = ""
    if _has_column(conn, target_qualified, SOFT_DELETE_AT_COLUMN):
        at_q = quote_stored_identifier(dialect_name, SOFT_DELETE_AT_COLUMN)
        at_set = f", {at_q} = CURRENT_TIMESTAMP"
        at_clear = f", {at_q} = NULL"
    conn.execute(
        sa.text(
            f"UPDATE {target_qualified} "  # nosec B608
            f"SET {col_quoted} = {false_lit}{at_clear} "
            f"WHERE EXISTS (SELECT 1 FROM {staging_from} WHERE {join_pred}) "
            f"AND {deleted_pred}"
        )
    )
    conn.execute(
        sa.text(
            f"UPDATE {target_qualified} "  # nosec B608
            f"SET {col_quoted} = {true_lit}{at_set} "
            f"WHERE {absent_pred} AND {active_pred}"
        ),
        keep_params,
    )
    # Physical dest population including tombstones. Soft-delete does not
    # drop COUNT(*) (Fivetran _fivetran_deleted hole). Dest-engine COUNT(*)
    # is this figure — never a Python dest scan, never stuffed active COUNT.
    physical = _dest_engine_count(
        conn,
        f"SELECT COUNT(*) FROM {target_qualified}",  # nosec B608
    )
    tombstones = _dest_engine_count(
        conn,
        f"SELECT COUNT(*) FROM {target_qualified} WHERE {deleted_pred}",  # nosec B608
    )
    return {
        "soft_deleted": soft_deleted,
        "reactivated": reactivated,
        "mirror_delete_mode": "soft",
        "tombstone_rows": tombstones,
        "soft_delete_column": soft_delete_column,
        "physical_rows": physical,
        "rows_scanned": physical,
        **kept_out,
    }


def _kept_absent_keys(
    conn: Any,
    target_qualified: str,
    pk_columns: list[str],
    absent_pred: str,
    keep_keys: set[str] | None,
    dialect: str,
) -> list[str]:
    """The ``keep_keys`` the snapshot is missing: rows the delete would hit."""
    if not keep_keys:
        return []
    import sqlalchemy as sa
    from services.reconciliation_api import iter_select_row_dicts
    from services.scd2_engine import _compose_key as _wire_key

    pk_quoted = ", ".join(quote_stored_identifier(dialect, c) for c in pk_columns)
    absent = (
        _wire_key(row, pk_columns)
        for batch in iter_select_row_dicts(
            conn,
            sa.text(f"SELECT {pk_quoted} FROM {target_qualified} WHERE {absent_pred}"),  # nosec B608
            pk_columns,
            itersize=1_000,
        )
        for row in batch
    )
    return sorted({k for k in absent if k in keep_keys})


def mirror_pk_sources(
    conflict_columns: list[str], mappings: list[dict[str, Any]] | None
) -> list[str]:
    """Map destination PK columns back to source names.

    Same identity the buffered writer and the engine spill use. One owner —
    adapters and ``engine_record_spill`` must not copy this loop.
    """
    pk_sources: list[str] = []
    for pk_target in conflict_columns:
        if not pk_target:
            continue
        pk_source = pk_target
        for m in mappings or []:
            if (m.get("target") or m.get("source")) == pk_target:
                src = m.get("source")
                if src:
                    pk_source = str(src)
                    break
        pk_sources.append(str(pk_source))
    return pk_sources


def complete_mirror_pk_tuple(values: Iterable[Any]) -> tuple[Any, ...] | None:
    """Return the PK tuple, or None when identity is incomplete.

    Incomplete is skip, not invent: None, ``DF_MISSING``, or extract
    reader-null (``SQL_NULL_SENTINEL``). A missing CDC field is not a key. Do
    not coerce it to NULL or ``""``; an empty string is a valid key (D53).
    """
    from connectors.writer_common import _is_nullish_conflict_key

    out: list[Any] = []
    for value in values:
        if _is_nullish_conflict_key(value):
            return None
        out.append(value)
    if not out:
        return None
    return tuple(out)


def iter_mirror_pk_tuples_from_records(
    records: Iterable[dict[str, Any]], pk_sources: list[str]
) -> Iterator[tuple[Any, ...]]:
    """Complete PK tuples from unexpanded source records. Duplicates are kept.

    EXISTS/NOT EXISTS on dest staging is set-based — a second copy of the
    same key does not change the inferred-delete census. Callers that need
    a unique list (tests, small fixtures) use ``unique_mirror_pk_tuples``.
    """
    for rec in records:
        if not isinstance(rec, dict):
            continue
        tup = complete_mirror_pk_tuple(rec.get(c) for c in pk_sources)
        if tup is not None:
            yield tup


def iter_mirror_pk_tuples_from_spool(
    source_spool: Any, pk_sources: list[str]
) -> Iterator[tuple[Any, ...]]:
    """Complete PK tuples from a JSONL spool (payload or keys-only).

    Header lookup is exact source-name match. A PK column absent from the
    spool headers is incomplete identity — skip, not invent.
    """
    headers = list(getattr(source_spool, "headers", None) or [])
    index = {name: i for i, name in enumerate(headers)}
    for row in source_spool.iter_rows():
        values: list[Any] = []
        for col in pk_sources:
            pos = index.get(col)
            if pos is None or pos >= len(row):
                values.append(None)
            else:
                values.append(row[pos])
        tup = complete_mirror_pk_tuple(values)
        if tup is not None:
            yield tup


def unique_mirror_pk_tuples(
    tuples: Iterable[tuple[Any, ...]],
) -> list[tuple[Any, ...]]:
    """Unique complete keys for tests and small fixtures. Not the write path.

    Unhashable key parts are kept (same as the historical seen-set). This
    materializes the unique set — ``apply_inferred_soft_deletes`` must not
    call it. Peak RAM is keys-only, not payloads.
    """
    seen: set[tuple[Any, ...]] = set()
    out: list[tuple[Any, ...]] = []
    for tup in tuples:
        try:
            if tup in seen:
                continue
            seen.add(tup)
        except TypeError:
            pass
        out.append(tup)
    return out


def _source_pk_tuples(
    records: list[dict[str, Any]], pk_sources: list[str]
) -> list[tuple[Any, ...]]:
    """Unique complete PK tuples from source records. Incomplete identity is skip."""
    return unique_mirror_pk_tuples(
        iter_mirror_pk_tuples_from_records(records, pk_sources)
    )


def _iter_mirror_census_keys(
    *,
    records: list[dict[str, Any]] | None,
    pk_sources: list[str],
    source_pk_tuples: Iterable[tuple[Any, ...]] | None,
    source_spool: Any,
    source_key_spool: Any,
) -> Iterator[tuple[Any, ...]]:
    """Prefer keys-only spool, then payload spool, then an iterator, then records.

    The keys-only spool is written from *unexpanded* records during the same
    ingest pass as the payload spool — raw PK types, one key per source row,
    STRUCT explode does not invent a second parent key. The payload spool is
    the write image (exploded); use it only when no key spool was retained.
    """
    if source_key_spool is not None:
        yield from iter_mirror_pk_tuples_from_spool(source_key_spool, pk_sources)
        return
    if source_spool is not None:
        yield from iter_mirror_pk_tuples_from_spool(source_spool, pk_sources)
        return
    if source_pk_tuples is not None:
        yield from source_pk_tuples
        return
    yield from iter_mirror_pk_tuples_from_records(records or [], pk_sources)


def _stream_insert_pk_staging(
    conn: Any,
    insert_stmt: Any,
    tuples: Iterable[tuple[Any, ...]],
    pk_width: int,
    batch_size: int,
) -> int:
    """Chunk-INSERT keys into dest staging. Peak RAM is one insert chunk."""
    chunk_n = max(int(batch_size), 1)
    batch: list[dict[str, Any]] = []
    inserted = 0

    def _flush() -> None:
        nonlocal inserted
        if not batch:
            return
        conn.execute(insert_stmt, batch)
        inserted += len(batch)
        batch.clear()

    for tup in tuples:
        batch.append({f"p{i}": val for i, val in enumerate(tup[:pk_width])})
        if len(batch) >= chunk_n:
            _flush()
    _flush()
    return inserted


def _forces_primary_key(conn: Any) -> bool:
    """Whether this MySQL-family connection's CREATE TABLE demands a PRIMARY KEY."""
    from services.dest_require_primary_key import (
        PrimaryKeyRequirementUnreadable,
        server_forces_primary_key_on,
    )

    try:
        cursor = conn.connection.cursor()
    except Exception as exc:  # noqa: BLE001 - re-raised as unreadable
        # Not "not forced" (review 3 item 7): whether this server forces a
        # PRIMARY KEY could not be read, like a probe that failed.
        raise PrimaryKeyRequirementUnreadable(
            "could not open a cursor to read whether the destination forces a "
            f"PRIMARY KEY ({type(exc).__name__})"
        ) from exc
    try:
        return server_forces_primary_key_on(cursor)[0]
    finally:
        try:
            cursor.close()
        except Exception as exc:  # noqa: BLE001
            logging.getLogger(__name__).debug("cursor close failed: %s", exc)


def _create_pk_staging(
    conn: Any,
    stg_qualified: str,
    dest_qualified: str,
    pk_quoted: str,
    dialect_name: str,
) -> bool:
    """Empty staging table with dest PK column types. Never invent TEXT vs INTEGER.

    Returns True when the staging table declares a PRIMARY KEY (a MySQL-family
    server that forces one).
    """
    import sqlalchemy as sa
    from services.dialect_profiles import warehouse_sql_quote_dialect

    family = warehouse_sql_quote_dialect(dialect_name)
    if family == "sqlserver":
        sql = (
            f"SELECT {pk_quoted} INTO {stg_qualified} "  # nosec B608
            f"FROM {dest_qualified} WHERE 1=0"
        )
    elif str(dialect_name or "").lower() in {"mysql", "mariadb"} and _forces_primary_key(conn):
        # Keyed: a server that forces a PRIMARY KEY (sql_require_primary_key /
        # innodb_force_primary_key) refuses a keyless CREATE ... SELECT (QA
        # batch 1). The staged census holds each complete key once, and the
        # destination table it is copied from enforces the same key.
        sql = (
            f"CREATE TABLE {stg_qualified} (PRIMARY KEY ({pk_quoted})) AS "  # nosec B608
            f"SELECT {pk_quoted} FROM {dest_qualified} WHERE 1=0"
        )
    else:
        sql = (
            f"CREATE TABLE {stg_qualified} AS "  # nosec B608
            f"SELECT {pk_quoted} FROM {dest_qualified} WHERE 1=0"
        )
    conn.execute(sa.text(sql))
    return "PRIMARY KEY" in sql


#: Prefix of the internal key-staging table a mirror run needs. Operator-facing
#: listings hide it, and orphans are reaped: a run killed mid-flight (deploy,
#: OOM, API restart) leaves one behind, and 32 of them accumulated in a schema
#: is both noise and the reason a real table sorted out of a bounded listing.
#: Naming, age stamps, lock bounding and the sweep itself live in
#: ``services.staging_reaper`` — the SCD2 source spool has the same problem and
#: must not carry a second copy of the rules.
MIRROR_STAGING_PREFIX = "_df_mirrorkeys_"


def _staging_table_name() -> str:
    """``_df_mirrorkeys_<epoch>_<rand>`` — the stamp is what makes reaping safe."""
    return staging_table_name(MIRROR_STAGING_PREFIX)


def _staging_age_seconds(name: str) -> float | None:
    """Seconds since this staging table was named, or ``None`` if unstamped."""
    return staging_age_seconds(MIRROR_STAGING_PREFIX, name)


def _reap_orphan_staging(conn: Any, schema_name: str, dialect_name: str) -> list[str]:
    """Drop key-staging tables no live run can own. Returns what was dropped."""
    return reap_orphan_staging(
        conn, MIRROR_STAGING_PREFIX, schema_name, dialect_name
    )


def _drop_pk_staging(conn: Any, stg_qualified: str) -> None:
    drop_staging_table(conn, stg_qualified)


def apply_inferred_soft_deletes(
    endpoint: Any,
    records: list[dict[str, Any]],
    columns: list[str],
    schema: dict[str, str] | None,
    mappings: list[dict[str, Any]] | None,
    conflict_columns: list[str],
    *,
    soft_delete_column: str = SOFT_DELETE_COLUMN,
    batch_size: int = 10_000,
    source_pk_tuples: Iterable[tuple[Any, ...]] | None = None,
    source_spool: Any = None,
    source_key_spool: Any = None,
    pk_sources: list[str] | None = None,
    delete_mode: str = "soft",
    active_checksum: bool = True,
    rejected_details: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Soft-delete destination rows that are no longer in the source snapshot.

    ``rejected_details`` are the write's quarantine findings. Their keys are
    in the source key census, so they are never inferred deletes; the ones
    still live on the destination were kept, not written, by this run and are
    reported as retained with a digest of the rows this run did write.

    ``delete_mode="count"`` measures the keys the snapshot would remove and
    changes nothing. ``active_checksum=False`` skips the full-table active
    digest (a caller that discards it — the CDC snapshot sweep — must not pay
    for a SELECT of every column of every swept table).

    ``endpoint`` must be a database ``EndpointConfig`` for an SQLAlchemy-backed
    destination. ``conflict_columns`` is the destination primary key. Source
    rows must already be upserted. This-run ``soft_deleted`` / ``reactivated``
    are dest-engine COUNT of transitions (same staging anti-join as the
    stream path). Driver ``rowcount`` and a Python dest scan are not this
    census. Physical dest COUNT is dest-engine ``COUNT(*)`` of the table
    (tombstones included). Active checksum is still a streamed dest read
    for Gate-8.

    Key census prefers ``source_key_spool`` (keys-only, unexpanded, written
    during payload ingest) then ``source_spool`` (write image) then an
    iterator of tuples then ``records``. Keys stream into dest staging in
    ``batch_size`` chunks — the full unique PK set is not a Python list.
    Duplicate keys in staging do not change EXISTS. Empty key set after a
    non-empty source is fail-closed. File-stream is disabled for mirror so
    this census always sees the full snapshot, not the last chunk.
    """
    if not conflict_columns:
        raise ValueError("mirror sync requires a primary key / conflict column")

    pk_columns = [c for c in conflict_columns if c]
    if not pk_columns:
        raise ValueError("mirror sync requires a primary key / conflict column")

    resolved_pk_sources = list(pk_sources) if pk_sources else mirror_pk_sources(
        pk_columns, mappings
    )
    if not resolved_pk_sources:
        raise ValueError("mirror sync requires a primary key / conflict column")
    delete_mode = (delete_mode or "soft").strip().lower()
    if delete_mode not in {"hard", "soft", COUNT_ONLY}:
        raise ValueError(
            f"Unknown mirror delete_mode {delete_mode!r} — declare 'hard' or 'soft'."
        )
    if delete_mode == COUNT_ONLY:
        active_checksum = False

    from connectors.generic_sql import get_sql_schema, get_sqlalchemy_engine
    from src.transfer.adapters import resolve_connector_config

    cfg = resolve_connector_config(endpoint)
    table = endpoint.table or endpoint.collection or "dt_import"
    schema_name = get_sql_schema(cfg)

    import sqlalchemy as sa

    from src.transfer.connector_capabilities import resolve_driver_type

    mirror_dest = resolve_driver_type(str(getattr(endpoint, "format", "") or ""))
    target_cols = _target_columns(columns, mappings, schema, mirror_dest)
    engine = get_sqlalchemy_engine(cfg)
    engine_dialect = str(getattr(getattr(engine, "dialect", None), "name", "") or "")
    from connectors.generic_sql import _resolve_physical_table_ident

    table, schema_name = _resolve_physical_table_ident(engine, table, schema_name)
    qualified = _qualified_name(table, schema_name, engine_dialect)
    stg_name = _staging_table_name()
    stg_qualified = _qualified_name(stg_name, schema_name, engine_dialect)
    # Hand-built SQL quotes every identifier, so on a case-folding engine the
    # logical "id" is a different column from the ID the table stores (D250,
    # ORA-00904 on Oracle). Address the catalog's own spelling.
    stored = _stored_mirror_names(
        engine, table, schema_name, pk_columns, target_cols if active_checksum else []
    )
    pk_physical = [stored.get(c, c) for c in pk_columns]
    pk_quoted = ", ".join(
        quote_stored_identifier(engine_dialect, c) for c in pk_physical
    )
    placeholders = ", ".join(f":p{i}" for i in range(len(pk_columns)))
    insert_sql = (
        f"INSERT INTO {stg_qualified} ({pk_quoted}) VALUES ({placeholders})"  # nosec B608
    )
    census: dict[str, Any] = {}
    active_rows = 0
    active_digest = ""
    source_key_rows = 0
    try:
        with engine.connect() as conn:
            if delete_mode == "soft":
                _ensure_soft_delete_column(conn, qualified, soft_delete_column)
            dialect_name = _dialect_of(conn) or engine_dialect
            conn.commit()
            # The orphan sweep commits, rolls back and bounds lock waits on the
            # connection it is given: never the write connection (R11).
            with engine.connect() as reap_conn:
                _reap_orphan_staging(reap_conn, schema_name or "", dialect_name)
            keyed_staging = _create_pk_staging(
                conn, stg_qualified, qualified, pk_quoted, dialect_name
            )
            conn.commit()
            if keyed_staging:
                # A repeated source key is legal in the census (EXISTS does not
                # care); on a keyed staging table it must not be an error.
                # Only a duplicate key is absorbed — never a conversion error.
                first = quote_stored_identifier(engine_dialect, pk_physical[0])
                insert_sql = f"{insert_sql} ON DUPLICATE KEY UPDATE {first} = {first}"
            source_key_rows = _stream_insert_pk_staging(
                conn,
                sa.text(insert_sql),
                _iter_mirror_census_keys(
                    records=records,
                    pk_sources=resolved_pk_sources,
                    source_pk_tuples=source_pk_tuples,
                    source_spool=source_spool,
                    source_key_spool=source_key_spool,
                ),
                len(pk_columns),
                batch_size,
            )
            if source_key_rows <= 0:
                raise ValueError(
                    "mirror sync could not build a non-empty source key set "
                    "from the primary key"
                )
            conn.commit()
            census = apply_inferred_deletes_via_staging(
                conn,
                qualified,
                stg_qualified,
                pk_physical,
                soft_delete_column=soft_delete_column,
                dialect=dialect_name,
                target_table=table,
                delete_mode=delete_mode,
            )
            conn.commit()
            if active_checksum:
                lattice = soft_delete_column if delete_mode == "soft" else ""
                active_rows, active_digest = _compute_active_checksum(
                    conn,
                    qualified,
                    target_cols,
                    lattice,
                    batch_size,
                    dest_types=target_fingerprint_types(mappings, schema, mirror_dest),
                    physical=stored,
                )
                kept = _live_held_out_keys(
                    conn, endpoint, rejected_details, mappings, schema,
                    pk_columns, pk_physical, qualified, lattice, dialect_name,
                )
                if kept:
                    retained = {
                        "retained_missing_rows": len(kept),
                        "quarantined_keys_kept_current": len(kept),
                    }
                    (
                        retained["source_scoped_rows"],
                        retained["source_scoped_checksum"],
                    ) = _compute_active_checksum(
                        conn,
                        qualified,
                        target_cols,
                        lattice,
                        batch_size,
                        dest_types=target_fingerprint_types(mappings, schema, mirror_dest),
                        physical=stored,
                        pk_columns=pk_physical,
                        exclude_keys=kept,
                    )
                    census.update(retained)
                conn.commit()
            _drop_pk_staging(conn, stg_qualified)
    except Exception:
        try:
            with engine.connect() as conn:
                _drop_pk_staging(conn, stg_qualified)
        except Exception as exc:
            logging.getLogger(__name__).debug(
                "Exception suppressed: %s", exc, exc_info=exc
            )
        raise
    finally:
        release_engine(engine)

    physical = census.get("physical_rows")
    if physical is None:
        physical = census.get("rows_scanned")
    return {
        "soft_deleted": census.get("soft_deleted"),
        "hard_deleted": census.get("hard_deleted"),
        "reactivated": census.get("reactivated"),
        "mirror_delete_mode": census.get("mirror_delete_mode") or delete_mode,
        "tombstone_rows": census.get("tombstone_rows"),
        "physical_rows": physical,
        "rows_scanned": physical,
        "would_delete": census.get("would_delete"),
        "active_rows": active_rows,
        "active_checksum": active_digest,
        "target_columns": target_cols,
        "primary_key_columns": pk_columns,
        "soft_delete_column": census.get("soft_delete_column") or (
            soft_delete_column if delete_mode == "soft" else ""
        ),
        "source_key_rows": source_key_rows,
        "mode": "mirror",
        **{
            k: census[k]
            for k in (
                "retained_missing_rows",
                "quarantined_keys_kept_current",
                "source_scoped_rows",
                "source_scoped_checksum",
            )
            if k in census
        },
    }


def _live_held_out_keys(
    conn: Any,
    endpoint: Any,
    rejected_details: list[dict[str, Any]] | None,
    mappings: list[dict[str, Any]] | None,
    schema: dict[str, str] | None,
    pk_columns: list[str],
    pk_physical: list[str],
    qualified: str,
    lattice: str,
    dialect: str,
) -> set[str]:
    """Keys of quarantined source rows that still have a live destination row."""
    if not rejected_details:
        return set()
    import sqlalchemy as sa
    from services.dialect_profiles import sql_bool_is_not_true
    from services.scd2_engine import (
        _compose_key as _wire_key,
        _pk_or_clause as _owner,
        held_out_keys,
        iter_pk_key_chunks,
    )

    held = held_out_keys(endpoint, rejected_details, mappings, schema, pk_columns)
    if not held:
        return set()
    pk_quoted = ", ".join(quote_stored_identifier(dialect, c) for c in pk_physical)
    live = (
        f" AND {sql_bool_is_not_true(dialect, quote_stored_identifier(dialect, lattice))}"
        if lattice
        else ""
    )
    found: set[str] = set()
    for i, chunk in enumerate(iter_pk_key_chunks(sorted(held))):
        clause, params = _owner(pk_physical, chunk, prefix=f"h{i}", dialect=dialect)
        for row in conn.execute(
            sa.text(f"SELECT {pk_quoted} FROM {qualified} WHERE {clause}{live}"),  # nosec B608
            params,
        ).mappings():
            found.add(_wire_key({c: row[p] for c, p in zip(pk_columns, pk_physical)}, pk_columns))
    return found & held


def quote_sql_identifier(name: str, quote_char: str = '"') -> str:
    """Re-export the writer-common identifier quoting helper."""
    from connectors.writer_common import quote_sql_identifier as _quote
    return _quote(name, quote_char)
