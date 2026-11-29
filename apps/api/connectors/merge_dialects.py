"""Long-tail dialect MERGE bodies (DB2, Teradata, Trino, HANA, Vertica, ...).

Each engine spells the same idempotent apply differently — staging tables,
``MERGE`` vs ``UPDATE``+``INSERT``, bracket vs double-quote identifiers. The
strategy inventory lives in :mod:`connectors.merge_registry`; the SQL lives
here so ``generic_sql`` stays about the shared write path.

``update_insert_upsert`` is the portable MERGE when native upsert cannot run
and dest-owned columns must survive (never DELETE+INSERT). All of these are
at-least-once idempotent applies, never exactly-once.
"""

from __future__ import annotations

import contextlib
import logging
import re
from typing import Any

import sqlalchemy as sa

logger = logging.getLogger(__name__)


def _stage_insert(
    table_obj: sa.Table, stage_insert_sql: str, target_cols: list[str]
) -> Any:
    """Staging INSERT whose binds carry the *target* column types.

    A bare :func:`sqlalchemy.text` insert binds every parameter as "whatever the
    driver guesses". pyodbc guesses wall-clock ``datetime2`` for a tz-aware
    value, so a SQL Server MERGE staged ``2021-03-14 01:59:29+05:30`` and the
    destination kept ``01:59:29`` with no offset — an instant silently moved by
    the upsert path while the plain INSERT path (typed by SQLAlchemy) was
    correct. Stages are column-shape clones of the target, so the target's own
    types are the right binds.
    """
    binds = [
        sa.bindparam(col, type_=table_obj.c[col].type)
        for col in target_cols
        if col in table_obj.c
    ]
    stmt = sa.text(stage_insert_sql)
    return stmt.bindparams(*binds) if binds else stmt


_STAGE_INSERT_TARGET = re.compile(r"^\s*INSERT\s+INTO\s+(\S+)\s*\(", re.IGNORECASE)


def _stage_insert_compiled(
    conn: Any, table_obj: sa.Table, stage_insert_sql: str, target_cols: list[str]
) -> Any:
    """A compiled Core INSERT into the stage, for drivers typed by input sizes.

    SQLAlchemy calls ``setinputsizes`` only for compiled statements, never for
    a ``text()`` one, typed binds or not. python-oracledb then binds a
    ``datetime`` as DATE, so an Oracle MERGE staged ``05:00:00.123`` and the
    upsert wrote ``05:00:00`` into a TIMESTAMP column the overwrite path had
    filled exactly: run 2 of an upsert into DataFlow's own table failed Gate 8
    on every timestamp (Family B, D198). ``None`` when the driver does not use
    input sizes (the typed ``text()`` stage stays) or the stage is not a plain
    ``INSERT INTO <name> (...)``.
    """
    from sqlalchemy.engine.interfaces import BindTyping

    dialect = getattr(conn, "dialect", None)
    if getattr(dialect, "bind_typing", None) is not BindTyping.SETINPUTSIZES:
        return None
    match = _STAGE_INSERT_TARGET.match(stage_insert_sql or "")
    ref = match.group(1) if match else ""
    # Only a single ANSI-quoted stage name is rebuilt (Oracle's PTT / GTT). A
    # SQL Server ``#temp`` stage keeps its typed ``text()`` insert unchanged.
    if not (len(ref) > 2 and ref.startswith('"') and ref.endswith('"')) or '"."' in ref:
        return None
    name = ref[1:-1].replace('""', '"')
    columns = [
        sa.column(sa.sql.quoted_name(c, quote=True), table_obj.c[c].type)
        for c in target_cols
        if c in table_obj.c
    ]
    if len(columns) != len(target_cols):
        return None
    return sa.table(sa.sql.quoted_name(name, quote=True), *columns).insert()


_MSSQL_TEMP_STAGE = re.compile(r"^\s*INSERT\s+INTO\s+(#[A-Za-z0-9_]+)\s*\(", re.IGNORECASE)

#: SQLAlchemy's insertmanyvalues bound for SQL Server: at most this many
#: parameters (and 1,000 rows) per packed statement.
MSSQL_MAX_STAGE_PARAMETERS = 2099
MSSQL_MAX_STAGE_ROWS = 1000


def mssql_stage_rows_per_statement(ncols: int) -> int:
    """Rows one packed SQL Server stage INSERT carries for ``ncols`` columns."""
    return max(1, min(MSSQL_MAX_STAGE_ROWS, MSSQL_MAX_STAGE_PARAMETERS // max(1, int(ncols))))


def _stage_insert_many_values(
    conn: Any, table_obj: sa.Table, stage_insert_sql: str, target_cols: list[str]
) -> Any:
    """A SQL Server ``#temp`` stage as a Core INSERT, typed by the target columns.

    The stage used to be loaded one ``execute`` per row: 1,024 round trips for
    every batch of an upsert. Over a WAN link (QA: about 150 ms per round trip)
    a batch took 2-3 minutes while the source sat idle in transaction and the
    job read "waiting for the source" (D407: a 40k-row retry crawled to 2,048
    rows in 13 minutes). A Core INSERT executed with the whole batch lets
    SQLAlchemy pack the rows into multi-row ``VALUES`` statements
    (insertmanyvalues): :func:`mssql_stage_rows_per_statement` rows each
    (2,099 // columns, at most 1,000), so a 1,024-row batch of 4 columns is
    two statements and one of 40 columns is twenty, with the same
    per-column bind types as the typed ``text()`` insert.

    Only on the SQL Server dialect: SAP ASE stages into ``#df_mrg_*`` too, and
    its dialect renders ``"#df_mrg_1"``, which ASE with ``quoted_identifier``
    off reads as a string literal. ``None`` for any other stage or dialect.
    """
    if str(getattr(getattr(conn, "dialect", None), "name", "") or "") != "mssql":
        return None
    match = _MSSQL_TEMP_STAGE.match(stage_insert_sql or "")
    if not match:
        return None
    columns = [
        sa.column(c, table_obj.c[c].type if c in table_obj.c else None)
        for c in target_cols
    ]
    return sa.table(match.group(1), *columns).insert()


def _mixed_type_columns(params: list[dict[str, Any]], target_cols: list[str]) -> list[str]:
    """Stage columns whose non-NULL values are not all one Python type.

    A multi-row ``VALUES`` list is a table value constructor: SQL Server types
    each column the way ``UNION ALL`` does, by data-type precedence over every
    row, before converting to the stage column. A column mixing, say, text and
    integers (or ``Decimal`` and ``float``) could then be converted through a
    type the server picked, not the column's own. The writer coerces each
    column to one type before this point; a column that is still mixed is
    staged one row at a time instead, where each value converts on its own.
    """
    mixed = []
    for col in target_cols:
        kinds = {type(p[col]) for p in params if p.get(col) is not None}
        if len(kinds) > 1:
            mixed.append(col)
    return mixed


def _stage_rows(
    conn: Any,
    table_obj: sa.Table,
    stage_insert_sql: str,
    rows: list[dict[str, Any]],
    target_cols: list[str],
) -> None:
    """Load ``rows`` into a staging table with type-carrying binds.

    SQL Server's ``#temp`` stage is one ``execute`` with every row, packed into
    multi-row statements (:func:`_stage_insert_many_values`), unless a column
    mixes Python types (:func:`_mixed_type_columns`). Other stages, and a
    mixed batch, keep a call per row.
    """
    params = [{c: row.get(c) for c in target_cols} for row in rows]
    if not params:
        return
    packed = _stage_insert_many_values(conn, table_obj, stage_insert_sql, target_cols)
    if packed is not None:
        mixed = _mixed_type_columns(params, target_cols)
        if not mixed:
            conn.execute(packed, params)
            return
        logger.warning(
            "SQL Server stage column(s) %s carry more than one value type; "
            "staging this batch one row at a time",
            ", ".join(mixed),
        )
    insert_sql = _stage_insert_compiled(conn, table_obj, stage_insert_sql, target_cols)
    if insert_sql is None:
        insert_sql = _stage_insert(table_obj, stage_insert_sql, target_cols)
    for one in params:
        conn.execute(insert_sql, one)


def _duckdb_quote(ident: str) -> str:
    return '"' + str(ident).replace('"', '""') + '"'


def _duckdb_qualified_table(table_obj: sa.Table) -> str:
    parts = []
    if table_obj.schema:
        parts.append(_duckdb_quote(table_obj.schema))
    parts.append(_duckdb_quote(table_obj.name))
    return ".".join(parts)


def _duckdb_merge_upsert(
    conn: Any,
    table_obj: sa.Table,
    rows: list[dict[str, Any]],
    conflict_cols: list[str],
    target_cols: list[str],
    update_cols: list[str],
) -> int:
    """Native DuckDB MERGE INTO with NULL-safe ON (no PK required).

    DuckDB supports MERGE without a unique index — preferred over delete+insert
    for concurrent readers. Still at-least-once. Caller falls back on error.
    """
    from connectors.writer_common import null_safe_merge_on

    if not rows:
        return 0
    suffix = abs(hash((table_obj.name, tuple(conflict_cols)))) % 10_000_000
    stage = f"df_mrg_{suffix}"
    stage_q = _duckdb_quote(stage)
    target = _duckdb_qualified_table(table_obj)
    col_sql = ", ".join(_duckdb_quote(c) for c in target_cols)
    conn.execute(
        sa.text(
            f"CREATE TEMP TABLE {stage_q} AS "
            f"SELECT {col_sql} FROM {target} WHERE 1=0"  # nosec B608
        )
    )
    try:
        placeholders = ", ".join(f":{c}" for c in target_cols)
        _stage_rows(
            conn,
            table_obj,
            f"INSERT INTO {stage_q} ({col_sql}) VALUES ({placeholders})",  # nosec B608
            rows,
            target_cols,
        )

        on_sql = null_safe_merge_on(
            conflict_cols,
            left_alias="t",
            right_alias="s",
            quote_column=_duckdb_quote,
        )
        insert_cols = ", ".join(_duckdb_quote(c) for c in target_cols)
        insert_vals = ", ".join(f"s.{_duckdb_quote(c)}" for c in target_cols)
        if update_cols:
            set_sql = ", ".join(
                f"{_duckdb_quote(c)} = s.{_duckdb_quote(c)}" for c in update_cols
            )
            # DuckDB UPDATE SET uses bare column names on the target side.
            merge_sql = (
                f"MERGE INTO {target} t "
                f"USING {stage_q} s "
                f"ON ({on_sql}) "
                f"WHEN MATCHED THEN UPDATE SET {set_sql} "
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) "
                f"VALUES ({insert_vals})"
            )
        else:
            merge_sql = (
                f"MERGE INTO {target} t "
                f"USING {stage_q} s "
                f"ON ({on_sql}) "
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) "
                f"VALUES ({insert_vals})"
            )
        conn.execute(sa.text(merge_sql))  # nosec B608
        return len(rows)
    finally:
        with contextlib.suppress(Exception):
            conn.execute(sa.text(f"DROP TABLE IF EXISTS {stage_q}"))


def _db2_quote(ident: str) -> str:
    return '"' + str(ident).replace('"', '""') + '"'


def _db2_qualified_table(table_obj: sa.Table) -> str:
    parts = []
    if table_obj.schema:
        parts.append(_db2_quote(table_obj.schema))
    parts.append(_db2_quote(table_obj.name))
    return ".".join(parts)


def _db2_merge_upsert(
    conn: Any,
    table_obj: sa.Table,
    rows: list[dict[str, Any]],
    conflict_cols: list[str],
    target_cols: list[str],
    update_cols: list[str],
) -> int:
    """Native DB2 ``MERGE INTO`` with NULL-safe ON via session temp stage.

    Matches IBM / Fivetran-class LUW upsert: DECLARE GLOBAL TEMPORARY TABLE →
    INSERT stage → MERGE. Falls back to delete+insert when DECLARE/MERGE fails.
    Still at-least-once — not exactly-once.
    """
    from connectors.writer_common import null_safe_merge_on

    if not rows:
        return 0
    suffix = abs(hash((table_obj.name, tuple(conflict_cols)))) % 10_000_000
    # SESSION. prefix is required for DGTT identity on LUW.
    stage = f"SESSION.DF_MRG_{suffix}"
    target = _db2_qualified_table(table_obj)
    col_sql = ", ".join(_db2_quote(c) for c in target_cols)
    try:
        conn.execute(
            sa.text(
                f"DECLARE GLOBAL TEMPORARY TABLE {stage} AS "
                f"(SELECT {col_sql} FROM {target} WHERE 1=0) "
                f"WITH REPLACE ON COMMIT PRESERVE ROWS NOT LOGGED"  # nosec B608
            )
        )
    except (sa.exc.SQLAlchemyError, OSError, ValueError):
        # Some DB2 z/OS / privilege profiles reject DGTT — let caller fall back.
        raise

    try:
        placeholders = ", ".join(f":{c}" for c in target_cols)
        _stage_rows(
            conn,
            table_obj,
            f"INSERT INTO {stage} ({col_sql}) VALUES ({placeholders})",  # nosec B608
            rows,
            target_cols,
        )

        on_sql = null_safe_merge_on(
            conflict_cols,
            left_alias="t",
            right_alias="s",
            quote_column=_db2_quote,
        )
        insert_cols = ", ".join(_db2_quote(c) for c in target_cols)
        insert_vals = ", ".join(f"s.{_db2_quote(c)}" for c in target_cols)
        if update_cols:
            set_sql = ", ".join(
                f"t.{_db2_quote(c)} = s.{_db2_quote(c)}" for c in update_cols
            )
            merge_sql = (
                f"MERGE INTO {target} AS t "
                f"USING {stage} AS s "
                f"ON ({on_sql}) "
                f"WHEN MATCHED THEN UPDATE SET {set_sql} "
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) "
                f"VALUES ({insert_vals})"
            )
        else:
            merge_sql = (
                f"MERGE INTO {target} AS t "
                f"USING {stage} AS s "
                f"ON ({on_sql}) "
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) "
                f"VALUES ({insert_vals})"
            )
        conn.execute(sa.text(merge_sql))  # nosec B608
        return len(rows)
    finally:
        with contextlib.suppress(Exception):
            conn.execute(sa.text(f"DROP TABLE {stage}"))  # nosec B608


def _teradata_quote(ident: str) -> str:
    return '"' + str(ident).replace('"', '""') + '"'


def _teradata_qualified_table(table_obj: sa.Table) -> str:
    parts = []
    if table_obj.schema:
        parts.append(_teradata_quote(table_obj.schema))
    parts.append(_teradata_quote(table_obj.name))
    return ".".join(parts)


def _teradata_merge_on(conflict_cols: list[str]) -> str:
    """Teradata MERGE ON must be PI equality — cannot equate explicitly with NULL.

    Docs: match_condition cannot equate with NULL and must hash to a single AMP
    on the primary index. Do **not** use null_safe OR-IS-NULL form here.
    """
    return " AND ".join(
        f"t.{_teradata_quote(c)} = s.{_teradata_quote(c)}" for c in conflict_cols
    )


def _teradata_merge_upsert(
    conn: Any,
    table_obj: sa.Table,
    rows: list[dict[str, Any]],
    conflict_cols: list[str],
    target_cols: list[str],
    update_cols: list[str],
) -> int:
    """Native Teradata ``MERGE INTO`` via VOLATILE stage (Fivetran/Vantage class).

    ON uses PI equality only (Teradata forbids NULL equate in MERGE ON).
    Conflict/PI columns are never UPDATEd. Still at-least-once.
    """
    if not rows:
        return 0
    # Never attempt to UPDATE primary-index columns (Teradata rejects it).
    safe_update = [c for c in update_cols if c not in conflict_cols]
    suffix = abs(hash((table_obj.name, tuple(conflict_cols)))) % 10_000_000
    stage = _teradata_quote(f"DF_MRG_{suffix}")
    target = _teradata_qualified_table(table_obj)
    col_sql = ", ".join(_teradata_quote(c) for c in target_cols)
    pi_sql = ", ".join(_teradata_quote(c) for c in conflict_cols)
    conn.execute(
        sa.text(
            f"CREATE MULTISET VOLATILE TABLE {stage} AS "
            f"(SELECT {col_sql} FROM {target} WHERE 1=0) "
            f"WITH DATA PRIMARY INDEX ({pi_sql}) "
            f"ON COMMIT PRESERVE ROWS"  # nosec B608
        )
    )
    try:
        placeholders = ", ".join(f":{c}" for c in target_cols)
        _stage_rows(
            conn,
            table_obj,
            f"INSERT INTO {stage} ({col_sql}) VALUES ({placeholders})",  # nosec B608
            rows,
            target_cols,
        )

        on_sql = _teradata_merge_on(conflict_cols)
        insert_cols = ", ".join(_teradata_quote(c) for c in target_cols)
        insert_vals = ", ".join(f"s.{_teradata_quote(c)}" for c in target_cols)
        if safe_update:
            set_sql = ", ".join(
                f"{_teradata_quote(c)} = s.{_teradata_quote(c)}" for c in safe_update
            )
            merge_sql = (
                f"MERGE INTO {target} AS t "
                f"USING {stage} AS s "
                f"ON {on_sql} "
                f"WHEN MATCHED THEN UPDATE SET {set_sql} "
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) "
                f"VALUES ({insert_vals})"
            )
        else:
            merge_sql = (
                f"MERGE INTO {target} AS t "
                f"USING {stage} AS s "
                f"ON {on_sql} "
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) "
                f"VALUES ({insert_vals})"
            )
        conn.execute(sa.text(merge_sql))  # nosec B608
        return len(rows)
    finally:
        with contextlib.suppress(Exception):
            conn.execute(sa.text(f"DROP TABLE {stage}"))  # nosec B608


def _trino_quote(ident: str) -> str:
    return '"' + str(ident).replace('"', '""') + '"'


def _trino_qualified_table(table_obj: sa.Table) -> str:
    parts: list[str] = []
    if table_obj.schema:
        # Trino may embed catalog.schema in Table.schema (e.g. "hive.default").
        for part in str(table_obj.schema).split("."):
            if part:
                parts.append(_trino_quote(part))
    parts.append(_trino_quote(table_obj.name))
    return ".".join(parts)


def _trino_merge_upsert(
    conn: Any,
    table_obj: sa.Table,
    rows: list[dict[str, Any]],
    conflict_cols: list[str],
    target_cols: list[str],
    update_cols: list[str],
    *,
    chunk_size: int = 50,
) -> int:
    """Native Trino/Presto/Athena ``MERGE INTO`` with NULL-safe ON (Iceberg MoR).

    Stages via ``VALUES`` chunks — Trino connector MERGE and Athena engine v3
    Iceberg ``MERGE INTO`` (AWS Big Data Blog / Athena MERGE docs). Falls back
    to delete+insert for Trino/Presto; Athena callers must use append-only
    fallback (see ``_upsert_batch``). Still at-least-once.
    """
    from connectors.writer_common import null_safe_merge_on

    if not rows:
        return 0
    target = _trino_qualified_table(table_obj)
    on_sql = null_safe_merge_on(
        conflict_cols,
        left_alias="t",
        right_alias="s",
        quote_column=_trino_quote,
    )
    insert_cols = ", ".join(_trino_quote(c) for c in target_cols)
    insert_vals = ", ".join(f"s.{_trino_quote(c)}" for c in target_cols)
    set_sql = ""
    if update_cols:
        set_sql = ", ".join(
            f"{_trino_quote(c)} = s.{_trino_quote(c)}" for c in update_cols
        )
    alias_list = ", ".join(_trino_quote(c) for c in target_cols)
    written = 0
    size = max(1, int(chunk_size))
    for i in range(0, len(rows), size):
        chunk = rows[i : i + size]
        value_rows: list[str] = []
        params: dict[str, Any] = {}
        for ridx, row in enumerate(chunk):
            placeholders = []
            for col in target_cols:
                key = f"r{ridx}_{col}"
                params[key] = row.get(col)
                placeholders.append(f":{key}")
            value_rows.append(f"({', '.join(placeholders)})")
        values_sql = ", ".join(value_rows)
        if set_sql:
            merge_sql = (
                f"MERGE INTO {target} t "
                f"USING (VALUES {values_sql}) AS s ({alias_list}) "
                f"ON ({on_sql}) "
                f"WHEN MATCHED THEN UPDATE SET {set_sql} "
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) "
                f"VALUES ({insert_vals})"
            )
        else:
            merge_sql = (
                f"MERGE INTO {target} t "
                f"USING (VALUES {values_sql}) AS s ({alias_list}) "
                f"ON ({on_sql}) "
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) "
                f"VALUES ({insert_vals})"
            )
        conn.execute(sa.text(merge_sql), params)  # nosec B608
        written += len(chunk)
    return written


def _hana_quote(ident: str) -> str:
    return '"' + str(ident).replace('"', '""') + '"'


def _hana_qualified_table(table_obj: sa.Table) -> str:
    parts = []
    if table_obj.schema:
        parts.append(_hana_quote(table_obj.schema))
    parts.append(_hana_quote(table_obj.name))
    return ".".join(parts)


def _hana_merge_upsert(
    conn: Any,
    table_obj: sa.Table,
    rows: list[dict[str, Any]],
    conflict_cols: list[str],
    target_cols: list[str],
    update_cols: list[str],
) -> int:
    """Native SAP HANA ``MERGE INTO`` with NULL-safe ON via local temp stage.

    HANA also offers ``UPSERT … WITH PRIMARY KEY`` for single-row PK paths;
    MERGE is the composite-key / CDC-class algorithm (Airbyte/Fivetran HANA
    destinations). Still at-least-once.
    """
    from connectors.writer_common import null_safe_merge_on

    if not rows:
        return 0
    suffix = abs(hash((table_obj.name, tuple(conflict_cols)))) % 10_000_000
    # HANA local temporary tables are session-scoped and named with #.
    stage = f"#DF_MRG_{suffix}"
    target = _hana_qualified_table(table_obj)
    col_sql = ", ".join(_hana_quote(c) for c in target_cols)
    conn.execute(
        sa.text(
            f"CREATE LOCAL TEMPORARY COLUMN TABLE {stage} AS "
            f"(SELECT {col_sql} FROM {target} WHERE 1=0)"  # nosec B608
        )
    )
    try:
        placeholders = ", ".join(f":{c}" for c in target_cols)
        _stage_rows(
            conn,
            table_obj,
            f"INSERT INTO {stage} ({col_sql}) VALUES ({placeholders})",  # nosec B608
            rows,
            target_cols,
        )

        on_sql = null_safe_merge_on(
            conflict_cols,
            left_alias="t",
            right_alias="s",
            quote_column=_hana_quote,
        )
        insert_cols = ", ".join(_hana_quote(c) for c in target_cols)
        insert_vals = ", ".join(f"s.{_hana_quote(c)}" for c in target_cols)
        if update_cols:
            set_sql = ", ".join(
                f"t.{_hana_quote(c)} = s.{_hana_quote(c)}" for c in update_cols
            )
            merge_sql = (
                f"MERGE INTO {target} AS t "
                f"USING {stage} AS s "
                f"ON ({on_sql}) "
                f"WHEN MATCHED THEN UPDATE SET {set_sql} "
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) "
                f"VALUES ({insert_vals})"
            )
        else:
            merge_sql = (
                f"MERGE INTO {target} AS t "
                f"USING {stage} AS s "
                f"ON ({on_sql}) "
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) "
                f"VALUES ({insert_vals})"
            )
        conn.execute(sa.text(merge_sql))  # nosec B608
        return len(rows)
    finally:
        with contextlib.suppress(Exception):
            conn.execute(sa.text(f"DROP TABLE {stage}"))  # nosec B608


def _vertica_quote(ident: str) -> str:
    return '"' + str(ident).replace('"', '""') + '"'


def _vertica_qualified_table(table_obj: sa.Table) -> str:
    parts = []
    if table_obj.schema:
        parts.append(_vertica_quote(table_obj.schema))
    parts.append(_vertica_quote(table_obj.name))
    return ".".join(parts)


def _vertica_merge_upsert(
    conn: Any,
    table_obj: sa.Table,
    rows: list[dict[str, Any]],
    conflict_cols: list[str],
    target_cols: list[str],
    update_cols: list[str],
) -> int:
    """Native Vertica ``MERGE INTO`` with NULL-safe ON via local temp stage.

    Vertica docs: one MERGE upserts matched + unmatched in a single transaction
    (Fivetran Vertica / enterprise warehouse pattern). Still at-least-once.
    """
    from connectors.writer_common import null_safe_merge_on

    if not rows:
        return 0
    suffix = abs(hash((table_obj.name, tuple(conflict_cols)))) % 10_000_000
    stage = _vertica_quote(f"df_mrg_{suffix}")
    target = _vertica_qualified_table(table_obj)
    col_sql = ", ".join(_vertica_quote(c) for c in target_cols)
    conn.execute(
        sa.text(
            f"CREATE LOCAL TEMPORARY TABLE {stage} ON COMMIT PRESERVE ROWS AS "
            f"SELECT {col_sql} FROM {target} WHERE FALSE"  # nosec B608
        )
    )
    try:
        placeholders = ", ".join(f":{c}" for c in target_cols)
        _stage_rows(
            conn,
            table_obj,
            f"INSERT INTO {stage} ({col_sql}) VALUES ({placeholders})",  # nosec B608
            rows,
            target_cols,
        )

        on_sql = null_safe_merge_on(
            conflict_cols,
            left_alias="t",
            right_alias="s",
            quote_column=_vertica_quote,
        )
        insert_cols = ", ".join(_vertica_quote(c) for c in target_cols)
        insert_vals = ", ".join(f"s.{_vertica_quote(c)}" for c in target_cols)
        if update_cols:
            set_sql = ", ".join(
                f"{_vertica_quote(c)} = s.{_vertica_quote(c)}" for c in update_cols
            )
            merge_sql = (
                f"MERGE INTO {target} AS t "
                f"USING {stage} AS s "
                f"ON ({on_sql}) "
                f"WHEN MATCHED THEN UPDATE SET {set_sql} "
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) "
                f"VALUES ({insert_vals})"
            )
        else:
            merge_sql = (
                f"MERGE INTO {target} AS t "
                f"USING {stage} AS s "
                f"ON ({on_sql}) "
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) "
                f"VALUES ({insert_vals})"
            )
        conn.execute(sa.text(merge_sql))  # nosec B608
        return len(rows)
    finally:
        with contextlib.suppress(Exception):
            conn.execute(sa.text(f"DROP TABLE {stage}"))  # nosec B608


def _netezza_quote(ident: str) -> str:
    return '"' + str(ident).replace('"', '""') + '"'


def _netezza_qualified_table(table_obj: sa.Table) -> str:
    parts = []
    if table_obj.schema:
        parts.append(_netezza_quote(table_obj.schema))
    parts.append(_netezza_quote(table_obj.name))
    return ".".join(parts)


def _netezza_merge_upsert(
    conn: Any,
    table_obj: sa.Table,
    rows: list[dict[str, Any]],
    conflict_cols: list[str],
    target_cols: list[str],
    update_cols: list[str],
) -> int:
    """Native Netezza / IBM NPS ``MERGE INTO`` with NULL-safe ON (7.2.1+).

    Stages via ``CREATE TEMP TABLE … AS SELECT … LIMIT 0`` then MERGE —
    IBM Performance Server / Fivetran Netezza class. Still at-least-once.
    """
    from connectors.writer_common import null_safe_merge_on

    if not rows:
        return 0
    suffix = abs(hash((table_obj.name, tuple(conflict_cols)))) % 10_000_000
    stage = _netezza_quote(f"df_mrg_{suffix}")
    target = _netezza_qualified_table(table_obj)
    col_sql = ", ".join(_netezza_quote(c) for c in target_cols)
    conn.execute(
        sa.text(
            f"CREATE TEMP TABLE {stage} AS "
            f"SELECT {col_sql} FROM {target} LIMIT 0"  # nosec B608
        )
    )
    try:
        placeholders = ", ".join(f":{c}" for c in target_cols)
        _stage_rows(
            conn,
            table_obj,
            f"INSERT INTO {stage} ({col_sql}) VALUES ({placeholders})",  # nosec B608
            rows,
            target_cols,
        )

        on_sql = null_safe_merge_on(
            conflict_cols,
            left_alias="t",
            right_alias="s",
            quote_column=_netezza_quote,
        )
        insert_cols = ", ".join(_netezza_quote(c) for c in target_cols)
        insert_vals = ", ".join(f"s.{_netezza_quote(c)}" for c in target_cols)
        if update_cols:
            set_sql = ", ".join(
                f"{_netezza_quote(c)} = s.{_netezza_quote(c)}" for c in update_cols
            )
            merge_sql = (
                f"MERGE INTO {target} AS t "
                f"USING {stage} AS s "
                f"ON ({on_sql}) "
                f"WHEN MATCHED THEN UPDATE SET {set_sql} "
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) "
                f"VALUES ({insert_vals})"
            )
        else:
            merge_sql = (
                f"MERGE INTO {target} AS t "
                f"USING {stage} AS s "
                f"ON ({on_sql}) "
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) "
                f"VALUES ({insert_vals})"
            )
        conn.execute(sa.text(merge_sql))  # nosec B608
        return len(rows)
    finally:
        with contextlib.suppress(Exception):
            conn.execute(sa.text(f"DROP TABLE {stage}"))  # nosec B608


def _informix_quote(ident: str) -> str:
    return '"' + str(ident).replace('"', '""') + '"'


def _informix_qualified_table(table_obj: sa.Table) -> str:
    parts = []
    if table_obj.schema:
        parts.append(_informix_quote(table_obj.schema))
    parts.append(_informix_quote(table_obj.name))
    return ".".join(parts)


def _informix_merge_upsert(
    conn: Any,
    table_obj: sa.Table,
    rows: list[dict[str, Any]],
    conflict_cols: list[str],
    target_cols: list[str],
    update_cols: list[str],
) -> int:
    """Native Informix ``MERGE INTO`` with NULL-safe ON via TEMP stage.

    IBM/HCL docs: TEMP ``WITH NO LOG`` + MERGE join (Fivetran Informix class).
    Still at-least-once — not exactly-once.
    """
    from connectors.writer_common import null_safe_merge_on

    if not rows:
        return 0
    suffix = abs(hash((table_obj.name, tuple(conflict_cols)))) % 10_000_000
    stage = _informix_quote(f"df_mrg_{suffix}")
    target = _informix_qualified_table(table_obj)
    col_sql = ", ".join(_informix_quote(c) for c in target_cols)
    conn.execute(
        sa.text(
            f"CREATE TEMP TABLE {stage} AS "
            f"SELECT {col_sql} FROM {target} WHERE 1=0 "
            f"WITH NO LOG"  # nosec B608
        )
    )
    try:
        placeholders = ", ".join(f":{c}" for c in target_cols)
        _stage_rows(
            conn,
            table_obj,
            f"INSERT INTO {stage} ({col_sql}) VALUES ({placeholders})",  # nosec B608
            rows,
            target_cols,
        )

        on_sql = null_safe_merge_on(
            conflict_cols,
            left_alias="t",
            right_alias="s",
            quote_column=_informix_quote,
        )
        insert_cols = ", ".join(_informix_quote(c) for c in target_cols)
        insert_vals = ", ".join(f"s.{_informix_quote(c)}" for c in target_cols)
        if update_cols:
            set_sql = ", ".join(
                f"t.{_informix_quote(c)} = s.{_informix_quote(c)}" for c in update_cols
            )
            merge_sql = (
                f"MERGE INTO {target} AS t "
                f"USING {stage} AS s "
                f"ON ({on_sql}) "
                f"WHEN MATCHED THEN UPDATE SET {set_sql} "
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) "
                f"VALUES ({insert_vals})"
            )
        else:
            merge_sql = (
                f"MERGE INTO {target} AS t "
                f"USING {stage} AS s "
                f"ON ({on_sql}) "
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) "
                f"VALUES ({insert_vals})"
            )
        conn.execute(sa.text(merge_sql))  # nosec B608
        return len(rows)
    finally:
        with contextlib.suppress(Exception):
            conn.execute(sa.text(f"DROP TABLE {stage}"))  # nosec B608


def _sybase_bracket(ident: str) -> str:
    return "[" + str(ident).replace("]", "]]") + "]"


def _sybase_qualified_table(table_obj: sa.Table) -> str:
    parts = []
    if table_obj.schema:
        parts.append(_sybase_bracket(table_obj.schema))
    parts.append(_sybase_bracket(table_obj.name))
    return ".".join(parts)


def _sybase_merge_upsert(
    conn: Any,
    table_obj: sa.Table,
    rows: list[dict[str, Any]],
    conflict_cols: list[str],
    target_cols: list[str],
    update_cols: list[str],
) -> int:
    """Native SAP ASE / Sybase ``MERGE`` (15.7+) with NULL-safe ON.

    Stages via ``SELECT … INTO #temp WHERE 1=0`` then MERGE — SAP Infocenter
    ASE MERGE class (same family as SQL Server, without HOLDLOCK). Still
    at-least-once.
    """
    from connectors.writer_common import null_safe_merge_on

    if not rows:
        return 0
    stage = f"#df_mrg_{abs(hash((table_obj.name, tuple(conflict_cols)))) % 10_000_000}"
    target = _sybase_qualified_table(table_obj)
    col_sql = ", ".join(_sybase_bracket(c) for c in target_cols)
    conn.execute(
        sa.text(
            f"SELECT {col_sql} INTO {stage} FROM {target} WHERE 1=0"  # nosec B608
        )
    )
    try:
        placeholders = ", ".join(f":{c}" for c in target_cols)
        _stage_rows(
            conn,
            table_obj,
            f"INSERT INTO {stage} ({col_sql}) VALUES ({placeholders})",  # nosec B608
            rows,
            target_cols,
        )

        on_sql = null_safe_merge_on(
            conflict_cols,
            left_alias="t",
            right_alias="s",
            quote_column=_sybase_bracket,
        )
        insert_cols = ", ".join(_sybase_bracket(c) for c in target_cols)
        insert_vals = ", ".join(f"s.{_sybase_bracket(c)}" for c in target_cols)
        if update_cols:
            set_sql = ", ".join(
                f"t.{_sybase_bracket(c)} = s.{_sybase_bracket(c)}" for c in update_cols
            )
            merge_sql = (
                f"MERGE INTO {target} AS t "
                f"USING {stage} AS s "
                f"ON ({on_sql}) "
                f"WHEN MATCHED THEN UPDATE SET {set_sql} "
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) "
                f"VALUES ({insert_vals})"
            )
        else:
            merge_sql = (
                f"MERGE INTO {target} AS t "
                f"USING {stage} AS s "
                f"ON ({on_sql}) "
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) "
                f"VALUES ({insert_vals})"
            )
        conn.execute(sa.text(merge_sql))  # nosec B608
        return len(rows)
    finally:
        with contextlib.suppress(Exception):
            conn.execute(sa.text(f"DROP TABLE {stage}"))  # nosec B608


#: Dialects where ``INSERT … SELECT :v, … WHERE NOT EXISTS (…)`` is verified.
#: DB2 / Firebird / Informix reject untyped markers in a SELECT list, DB2 /
#: HANA / Firebird need a dummy FROM, and Oracle binds text over 4000 bytes in
#: ``SELECT :v FROM DUAL`` as VARCHAR2 (ORA-01461 / ORA-01489).
_INSERT_SELECT_DIALECTS = frozenset({"postgresql", "mysql", "mariadb", "sqlite", "mssql"})


def _absent_insert_by_select(dialect_name: str) -> bool:
    return str(dialect_name or "").lower() in _INSERT_SELECT_DIALECTS


def update_insert_upsert(
    conn: Any,
    table_obj: sa.Table,
    rows: list[dict[str, Any]],
    conflict_cols: list[str],
    target_cols: list[str],
    *,
    update_cols: list[str] | None = None,
) -> int:
    """Portable MERGE: UPDATE matched keys, INSERT missing. Never DELETE.

    Native ``ON CONFLICT`` / ``MERGE`` already have this identity. Delete+insert
    is not the same algorithm: DELETE drops dest-owned columns (mirror
    ``_deleted``, identity, generated defaults) and INSERT materializes
    DEFAULT — a silent un-delete. This fallback is used when the dest table
    has dest-owned columns and native upsert cannot run (no unique index).
    Does not require a unique constraint. At-least-once, not exactly-once.

    The database decides key equality, never Python: a case- or
    trailing-space-insensitive collation matches ``'ABC'`` to ``'abc'`` in SQL,
    and a Python tuple compare then inserted a duplicate (or hit the unique
    index). So every row runs ``UPDATE … WHERE key = :k`` and then ``INSERT …
    SELECT :v… WHERE NOT EXISTS (… key = :k)`` — two executemany statements in
    the caller's transaction. UPDATE rowcount is not used to find absent keys:
    MySQL reports changed, not matched, rows, so identical values would read
    as "absent". A stored row keeps its own key spelling. A new key that one
    batch carries under two collation-equal spellings inserts its first image
    once; the later spelling is not inserted again.

    ``update_cols`` is the caller's SET list (``upsert_set_columns``: lattice
    and, under skip_duplicates, nothing). Under skip there is no UPDATE; each
    row inserts only when its key is absent, the count returned is the rows
    inserted, and every kept key's marker is left for :func:`pop_skip_kept`.

    The INSERT … SELECT … WHERE NOT EXISTS form runs only on
    :data:`_INSERT_SELECT_DIALECTS`. Every other dialect asks
    ``SELECT COUNT(*) … WHERE key = :k`` per row (the database still decides
    equality) and sends a plain ``INSERT … VALUES`` when it is 0.
    """
    if not rows or not conflict_cols:
        return 0
    from connectors.writer_common import assert_dense_upsert_keys_present, identity_marker
    from services.duplicate_policy import current_match_action

    assert_dense_upsert_keys_present(rows, conflict_cols)
    skip = current_match_action() == "skip"
    if skip:
        update_cols = []
    elif update_cols is None:
        update_cols = [c for c in target_cols if c not in conflict_cols]
    key_match = sa.and_(
        *(table_obj.c[c] == sa.bindparam(f"_k_{c}", type_=table_obj.c[c].type) for c in conflict_cols)
    )
    params = [
        {
            **{f"_k_{c}": row[c] for c in conflict_cols},
            **{f"_v_{c}": row.get(c) for c in target_cols},
        }
        for row in rows
    ]
    if update_cols:
        stmt = (
            table_obj.update()
            .where(key_match)
            .values({c: sa.bindparam(f"_v_{c}", type_=table_obj.c[c].type) for c in update_cols})
        )
        conn.execute(stmt, params)
    absent = sa.select(
        *(sa.bindparam(f"_v_{c}", type_=table_obj.c[c].type) for c in target_cols)
    ).where(~sa.exists().where(key_match))
    by_select = _absent_insert_by_select(getattr(getattr(conn, "dialect", None), "name", ""))
    insert_absent = table_obj.insert().from_select(list(target_cols), absent)
    if by_select and not skip:
        conn.execute(insert_absent, params)
        return len(rows)
    count_stored = sa.select(sa.func.count()).select_from(table_obj).where(key_match)
    insert_values = table_obj.insert()
    inserted = 0
    kept: list[str] = []
    for row, one in zip(rows, params):
        if by_select:
            added = conn.execute(insert_absent, one).rowcount == 1
        elif conn.execute(count_stored, one).scalar():
            added = False
        else:
            conn.execute(insert_values, {c: row.get(c) for c in target_cols})
            added = True
        if added:
            inserted += 1
        else:
            kept.append(identity_marker(tuple(row[c] for c in conflict_cols)))
    if not skip:
        return len(rows)
    if kept and isinstance(getattr(table_obj, "info", None), dict):
        table_obj.info.setdefault(_SKIP_KEPT_INFO, []).extend(kept)
    return inserted


_SKIP_KEPT_INFO = "df_skip_kept_markers"


def pop_skip_kept(table_obj: Any) -> list[str]:
    """Kept-key markers the fallback left on ``table_obj`` under skip_duplicates."""
    info = getattr(table_obj, "info", None)
    return list(info.pop(_SKIP_KEPT_INFO, None) or []) if isinstance(info, dict) else []


# --------------------------------------------------------------------------- #
# MSSQL / Oracle / ClickHouse / Firebird MERGE bodies and the sparse-column CDC
# apply, moved out of ``generic_sql`` (Phase F8 size freeze). Same contract as
# the rest of this module: an idempotent at-least-once apply, never a
# DELETE+INSERT that would drop destination-owned columns.
# --------------------------------------------------------------------------- #


def _generic_apply_sparse_upsert(
    conn: Any,
    table_obj: sa.Table,
    target_cols: list[str],
    conflict_columns: list[str],
    sparse_rows: list[dict[str, Any]],
    *,
    dialect_name: str = "",
    rejected_details: list[dict[str, Any]] | None = None,
    policy: str = "quarantine",
) -> tuple[int, int, list[tuple]]:
    """Per-row upsert omitting DF_MISSING — never SET col=NULL for absent CDC fields."""
    from connectors.writer_common import resolve_conflict_targets, run_sparse_cdc_upsert
    from services.value_serializer import is_missing_sentinel

    conflict = resolve_conflict_targets(conflict_columns, target_cols, strict=True)
    if not conflict:
        raise ValueError("sparse SQLAlchemy upsert requires conflict_columns")

    # Normalize dict rows to target_cols tuples for the shared loop.
    from services.value_serializer import DF_MISSING_SENTINEL

    as_tuples: list[tuple] = []
    for row in sparse_rows:
        as_tuples.append(
            tuple(
                (
                    row[c]
                    if c in row and not is_missing_sentinel(row.get(c))
                    else DF_MISSING_SENTINEL
                )
                for c in target_cols
            )
        )

    is_clickhouse = dialect_name == "clickhouse" or str(dialect_name).startswith(
        "clickhouse"
    )

    def fetch_existing(pk_vals: list[Any]) -> tuple | None:
        pk_clause = sa.and_(
            *[table_obj.c[c] == pk_vals[i] for i, c in enumerate(conflict)]
        )
        cols = [table_obj.c[c] for c in target_cols if c in table_obj.c]
        if len(cols) != len(target_cols):
            # Missing physical columns — return None so insert path can run.
            return None
        if is_clickhouse:
            # ReplacingMergeTree without FINAL can miss the current version and
            # fall through to a partial INSERT that NULL-wipes omitted attrs.
            from connectors.writer_common import quote_sql_identifier

            parts = []
            if table_obj.schema:
                parts.append(quote_sql_identifier(table_obj.schema))
            parts.append(quote_sql_identifier(table_obj.name))
            table_ref = clickhouse_final_table_sql(".".join(parts))
            col_sql = ", ".join(quote_sql_identifier(c) for c in target_cols)
            where_sql = " AND ".join(
                f"{quote_sql_identifier(c)} = :p{i}" for i, c in enumerate(conflict)
            )
            params = {f"p{i}": pk_vals[i] for i in range(len(conflict))}
            found = conn.execute(
                sa.text(f"SELECT {col_sql} FROM {table_ref} WHERE {where_sql}"),  # nosec B608
                params,
            ).fetchone()
            return tuple(found) if found is not None else None
        found = conn.execute(sa.select(*cols).where(pk_clause)).fetchone()
        return tuple(found) if found is not None else None

    def update_non_pk(non_pk: dict[str, Any], pk_vals: list[Any]) -> int:
        if is_clickhouse:
            # Mutations are not Airbyte-class upsert; force versioned INSERT path.
            return 0
        pk_clause = sa.and_(
            *[table_obj.c[c] == pk_vals[i] for i, c in enumerate(conflict)]
        )
        result = conn.execute(sa.update(table_obj).where(pk_clause).values(**non_pk))
        return int(getattr(result, "rowcount", 0) or 0)

    def insert_present(present: dict[str, Any]) -> None:
        conn.execute(sa.insert(table_obj).values(**present))

    return run_sparse_cdc_upsert(
        target_cols=target_cols,
        conflict_columns=conflict,
        sparse_rows=as_tuples,
        fetch_existing_row=fetch_existing,
        update_non_pk=update_non_pk,
        insert_present=insert_present,
        hydrate_versioned_insert=is_clickhouse,
        rejected_details=rejected_details,
        policy=policy,
    )


def _mssql_bracket(ident: str) -> str:
    """Bracket-quote a SQL Server identifier (escape ``]``)."""
    return "[" + str(ident).replace("]", "]]") + "]"


def _mssql_qualified_table(table_obj: sa.Table) -> str:
    parts = []
    if table_obj.schema:
        parts.append(_mssql_bracket(table_obj.schema))
    parts.append(_mssql_bracket(table_obj.name))
    return ".".join(parts)


def _mssql_merge_upsert(
    conn: Any,
    table_obj: sa.Table,
    rows: list[dict[str, Any]],
    conflict_cols: list[str],
    target_cols: list[str],
    update_cols: list[str],
) -> int:
    """Native T-SQL MERGE with HOLDLOCK + NULL-safe ON; staging temp table.

    Matches Airbyte/Fivetran-class SQL Server upsert: stage → MERGE → drop.
    Caller must fall back to delete+insert when this raises.
    """
    from connectors.writer_common import null_safe_merge_on

    if not rows:
        return 0
    stage = f"#df_mrg_{abs(hash((table_obj.name, tuple(conflict_cols)))) % 10_000_000}"
    target = _mssql_qualified_table(table_obj)
    col_sql = ", ".join(_mssql_bracket(c) for c in target_cols)
    # Clone column shapes from target — never invent VARCHAR widths.
    conn.execute(
        sa.text(f"SELECT TOP 0 {col_sql} INTO {stage} FROM {target}")  # nosec B608
    )
    try:
        placeholders = ", ".join(f":{c}" for c in target_cols)
        _stage_rows(
            conn,
            table_obj,
            f"INSERT INTO {stage} ({col_sql}) VALUES ({placeholders})",  # nosec B608
            rows,
            target_cols,
        )

        on_sql = null_safe_merge_on(
            conflict_cols,
            left_alias=_mssql_bracket("t"),
            right_alias=_mssql_bracket("s"),
            quote_column=_mssql_bracket,
        )
        insert_cols = ", ".join(_mssql_bracket(c) for c in target_cols)
        insert_vals = ", ".join(
            f"{_mssql_bracket('s')}.{_mssql_bracket(c)}" for c in target_cols
        )
        if update_cols:
            set_sql = ", ".join(
                f"{_mssql_bracket('t')}.{_mssql_bracket(c)} = "
                f"{_mssql_bracket('s')}.{_mssql_bracket(c)}"
                for c in update_cols
            )
            merge_sql = (
                f"MERGE {target} WITH (HOLDLOCK) AS {_mssql_bracket('t')} "
                f"USING {stage} AS {_mssql_bracket('s')} "
                f"ON {on_sql} "
                f"WHEN MATCHED THEN UPDATE SET {set_sql} "
                f"WHEN NOT MATCHED BY TARGET THEN "
                f"INSERT ({insert_cols}) VALUES ({insert_vals});"
            )
        else:
            # Conflict-key-only rows: insert missing; leave matched alone.
            merge_sql = (
                f"MERGE {target} WITH (HOLDLOCK) AS {_mssql_bracket('t')} "
                f"USING {stage} AS {_mssql_bracket('s')} "
                f"ON {on_sql} "
                f"WHEN NOT MATCHED BY TARGET THEN "
                f"INSERT ({insert_cols}) VALUES ({insert_vals});"
            )
        conn.execute(sa.text(merge_sql))  # nosec B608
        return len(rows)
    finally:
        with contextlib.suppress(Exception):
            conn.execute(sa.text(f"DROP TABLE {stage}"))  # nosec B608


def _oracle_quote(ident: str) -> str:
    """Double-quote an Oracle identifier (escape embedded quotes)."""
    return '"' + str(ident).replace('"', '""') + '"'


def _oracle_qualified_table(table_obj: sa.Table) -> str:
    parts = []
    if table_obj.schema:
        parts.append(_oracle_quote(table_obj.schema))
    parts.append(_oracle_quote(table_obj.name))
    return ".".join(parts)


def _oracle_merge_upsert(
    conn: Any,
    table_obj: sa.Table,
    rows: list[dict[str, Any]],
    conflict_cols: list[str],
    target_cols: list[str],
    update_cols: list[str],
) -> int:
    """Native Oracle MERGE with NULL-safe ON via session staging table.

    Stage → MERGE INTO … WHEN MATCHED / WHEN NOT MATCHED (Oracle has no
    ``BY TARGET`` keyword). Prefer PRIVATE TEMPORARY TABLE (18c+); fall back to
    a session GLOBAL TEMPORARY TABLE. Caller falls back to delete+insert on error.
    Still at-least-once — not exactly-once.
    """
    from connectors.writer_common import null_safe_merge_on

    if not rows:
        return 0
    suffix = abs(hash((table_obj.name, tuple(conflict_cols)))) % 10_000_000
    # Private temp tables require the ORA$PTT_ prefix (Oracle default).
    ptt = f"ORA$PTT_DF_MRG_{suffix}"
    gtt = f"DF_MRG_{suffix}"
    target = _oracle_qualified_table(table_obj)
    col_sql = ", ".join(_oracle_quote(c) for c in target_cols)
    stage_ref = ""
    created: str | None = None
    try:
        try:
            stage_ref = _oracle_quote(ptt)
            conn.execute(
                sa.text(
                    f"CREATE PRIVATE TEMPORARY TABLE {stage_ref} "
                    f"ON COMMIT PRESERVE DEFINITION AS "
                    f"SELECT {col_sql} FROM {target} WHERE 1=0"  # nosec B608
                )
            )
            created = "ptt"
        except (sa.exc.SQLAlchemyError, OSError, ValueError):
            # Older Oracle / privilege gap — try session GTT (definition may persist).
            with contextlib.suppress(Exception):
                conn.rollback()
            stage_ref = _oracle_quote(gtt)
            conn.execute(
                sa.text(
                    f"CREATE GLOBAL TEMPORARY TABLE {stage_ref} "
                    f"ON COMMIT PRESERVE ROWS AS "
                    f"SELECT {col_sql} FROM {target} WHERE 1=0"  # nosec B608
                )
            )
            created = "gtt"

        placeholders = ", ".join(f":{c}" for c in target_cols)
        _stage_rows(
            conn,
            table_obj,
            f"INSERT INTO {stage_ref} ({col_sql}) VALUES ({placeholders})",  # nosec B608
            rows,
            target_cols,
        )

        on_sql = null_safe_merge_on(
            conflict_cols,
            left_alias="t",
            right_alias="s",
            quote_column=_oracle_quote,
        )
        insert_cols = ", ".join(_oracle_quote(c) for c in target_cols)
        insert_vals = ", ".join(f"s.{_oracle_quote(c)}" for c in target_cols)
        if update_cols:
            set_sql = ", ".join(
                f"t.{_oracle_quote(c)} = s.{_oracle_quote(c)}" for c in update_cols
            )
            merge_sql = (
                f"MERGE INTO {target} t "
                f"USING {stage_ref} s "
                f"ON ({on_sql}) "
                f"WHEN MATCHED THEN UPDATE SET {set_sql} "
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) "
                f"VALUES ({insert_vals})"
            )
        else:
            merge_sql = (
                f"MERGE INTO {target} t "
                f"USING {stage_ref} s "
                f"ON ({on_sql}) "
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) "
                f"VALUES ({insert_vals})"
            )
        conn.execute(sa.text(merge_sql))  # nosec B608
        return len(rows)
    finally:
        if created == "gtt" and stage_ref:
            # PTT drops with session/definition; GTT definition may linger.
            with contextlib.suppress(Exception):
                conn.execute(sa.text(f"TRUNCATE TABLE {stage_ref}"))
            with contextlib.suppress(Exception):
                conn.execute(sa.text(f"DROP TABLE {stage_ref}"))


def _clickhouse_replacing_upsert(
    conn: Any,
    table_obj: sa.Table,
    rows: list[dict[str, Any]],
    conflict_cols: list[str],
    target_cols: list[str],
    update_cols: list[str],
) -> int:
    """Airbyte-class ClickHouse upsert: INSERT only into ReplacingMergeTree.

    Dedup is **engine-level and lazy** (background merge / ``SELECT … FINAL``).
    Never DELETE+INSERT — ClickHouse mutations race merges and are not
    Fivetran/Airbyte-class upsert semantics. Still at-least-once.
    """
    del conflict_cols, update_cols  # identity is table ORDER BY / version col
    if not rows:
        return 0
    result = conn.execute(table_obj.insert(), rows)
    return max(0, getattr(result, "rowcount", None) or 0) or len(rows)


def clickhouse_final_table_sql(table_ref: str) -> str:
    """``FROM <table> FINAL`` — Gate-8 must collapse ReplacingMergeTree duplicates.

    Airbyte ClickHouse destination docs: without FINAL (or OPTIMIZE), queries
    may see duplicate keys after at-least-once INSERT upserts.
    """
    ref = (table_ref or "").strip()
    if not ref:
        raise ValueError("clickhouse table ref required for FINAL select")
    # Idempotent if caller already appended FINAL.
    if re.search(r"\bFINAL\b", ref, flags=re.IGNORECASE):
        return ref
    return f"{ref} FINAL"


def _firebird_quote(ident: str) -> str:
    return '"' + str(ident).replace('"', '""') + '"'


def _firebird_qualified_table(table_obj: sa.Table) -> str:
    parts = []
    if table_obj.schema:
        parts.append(_firebird_quote(table_obj.schema))
    parts.append(_firebird_quote(table_obj.name))
    return ".".join(parts)


def _firebird_merge_upsert(
    conn: Any,
    table_obj: sa.Table,
    rows: list[dict[str, Any]],
    conflict_cols: list[str],
    target_cols: list[str],
    update_cols: list[str],
) -> int:
    """Native Firebird ``MERGE INTO`` with NULL-safe ON via ``RDB$DATABASE``.

    Firebird 2.1+ MERGE; staging each row from ``RDB$DATABASE`` avoids inventing
    GTT DDL without typed columns (Firebird Language Reference). Still
    at-least-once.
    """
    from connectors.writer_common import null_safe_merge_on

    if not rows:
        return 0
    target = _firebird_qualified_table(table_obj)
    on_sql = null_safe_merge_on(
        conflict_cols,
        left_alias="t",
        right_alias="s",
        quote_column=_firebird_quote,
    )
    insert_cols = ", ".join(_firebird_quote(c) for c in target_cols)
    insert_vals = ", ".join(f"s.{_firebird_quote(c)}" for c in target_cols)
    set_sql = ""
    if update_cols:
        set_sql = ", ".join(
            f"t.{_firebird_quote(c)} = s.{_firebird_quote(c)}" for c in update_cols
        )
    select_list = ", ".join(f":{c} AS {_firebird_quote(c)}" for c in target_cols)
    for row in rows:
        params = {c: row.get(c) for c in target_cols}
        if set_sql:
            merge_sql = (
                f"MERGE INTO {target} AS t "
                f"USING (SELECT {select_list} FROM RDB$DATABASE) AS s "
                f"ON ({on_sql}) "
                f"WHEN MATCHED THEN UPDATE SET {set_sql} "
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) "
                f"VALUES ({insert_vals})"
            )
        else:
            merge_sql = (
                f"MERGE INTO {target} AS t "
                f"USING (SELECT {select_list} FROM RDB$DATABASE) AS s "
                f"ON ({on_sql}) "
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) "
                f"VALUES ({insert_vals})"
            )
        conn.execute(sa.text(merge_sql), params)  # nosec B608
    return len(rows)
