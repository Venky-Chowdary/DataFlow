"""Identity incremental COPY — cursor-filtered staging load, then append or upsert.

Full-table identity COPY already moves PostgreSQL→MySQL and PostgreSQL→PostgreSQL
without Python seeing a row. After the first load, operators run incremental.
The COPY router used to decline every incremental route, so the second run paid
the row-path tax and never advanced a watermark when COPY had succeeded.

This module is the missing second run for the handover SQL core
(PostgreSQL, MySQL, and SQLite any direction). Proven incremental
cursors are DATE, naive DATETIME/TIMESTAMP, TEXT, and INTEGER (numeric
compare so ``9`` then ``10`` is not the string trap). INTEGER unix
stored as DATETIME, tz-aware, date-only DATETIME, BOOLEAN, float, JSON,
and TIME stay unsafe as cursors. BOOLEAN 0/1 is COPY-safe as payload;
as a cursor it would skip rows after watermark ``1``. DATE into
PostgreSQL is an ISO calendar day.

1. Build the run-seed ``cursor >= watermark`` predicate (D60/D98 re-reads the
   whole tie group; Airbyte timestamp-cursor trap).
2. COPY that filtered population into staging (one shard — do not PK-range a
   subset).
3. ``incremental_append``: ``INSERT INTO dest SELECT FROM staging``; the
   run seed is ``cursor >= watermark`` (D60/D98), so staging can carry the
   boundary tie group again — boundary rows are inserted only when absent
   (dedupe by mapped PK, else full-row content). Rows past the watermark
   always insert; a conflicting key there still fails closed.
   ``incremental_deduped`` still creates the key and MERGEs.
4. ``incremental_deduped``: existing ``ON DUPLICATE`` / ``ON CONFLICT``.
5. Proof: staging COUNT = filtered source COUNT. Append: dest_after =
   dest_before + inserted (boundary replays excluded). Deduped: dest PK ⋈
   staging = staging. Dest COUNT independently reread.
6. High-water is MAX(cursor[, pk]) on staging *before* it is dropped — the
   same population the COPY moved, not dest MAX of older rows.

No watermark (first incremental) is a full-table COPY of that sync mode, then
the same high-water write. CDC / SCD2 / mirror stay on the row path.
"""

from __future__ import annotations

import logging
import re
from typing import Any

from services.copy_fast_path import (
    FastPathResult,
    FastPathUnavailable,
    _quote,
    settle_fast_path_create_on,
)
from services.copy_pg_mysql import _pg_quoted_literal
from services.copy_tie_check import check_staged_tie_group
from services.keyset_pagination import (
    encode_keyset_bookmark,
    present_cursor_bookmark,
    split_cursor_bookmark,
)


def create_key_for_mode(mode: str, dest_pk: str) -> list[str]:
    """Primary-key columns a new incremental table should declare.

    ``incremental_append`` must not create a unique key: a later file that
    repeats a key is an insert, and a ``{table}_pkey`` constraint fails it.
    ``incremental_deduped`` still declares the key. An existing key is left
    in place; this only decides CREATE.
    """
    normalized = (mode or "").strip().lower().replace("-", "_").replace(" ", "_")
    if normalized == "incremental_append" or not str(dest_pk or "").strip():
        return []
    return [str(dest_pk)]

logger = logging.getLogger(__name__)

COPY_INCREMENTAL_MODES = frozenset({"incremental_append", "incremental_deduped"})
_SQL_CORE = frozenset({"postgresql", "postgres", "mysql", "mariadb"})
_SQL_FAMILY = _SQL_CORE | {"sqlite"}
APPEND_PROOF_SCOPE = (
    "staging_count_equals_filtered_source_and_dest_count_equals_before_plus_staging"
)


def identity_incremental_route(src_type: str, dest_type: str) -> bool:
    """True when identity incremental COPY is proven for this pair.

    PostgreSQL DATE (not TIMESTAMP) and MySQL DATETIME (not TIMESTAMP) are
    COPY-safe into SQLite. SQLite as source uses TEXT, naive-ISO DATETIME,
    DATE, or INTEGER (not unix-epoch DATETIME, tz-aware, BOOLEAN cursor,
    or float). DATE into PostgreSQL is ISO calendar-day. BOOLEAN 0/1 is
    COPY-safe as payload; ``true``/``yes`` synonyms decline.
    """
    src = (src_type or "").strip().lower()
    dest = (dest_type or "").strip().lower()
    return src in _SQL_FAMILY and dest in _SQL_FAMILY


#: Cursor types that would skip or invent rows under lexicographic COPY.
#: BOOLEAN payload COPY is proven; BOOLEAN as a cursor is not (2 values).
_UNSAFE_INCREMENTAL_CURSOR_BASES = frozenset({
    "BOOLEAN",
    "BOOL",
    "FLOAT",
    "REAL",
    "DOUBLE",
    "DOUBLEPRECISION",
    "NUMERIC",
    "DECIMAL",
    "BLOB",
    "BINARY",
    "VARBINARY",
    "BYTEA",
    "JSON",
    "JSONB",
    "TIMESTAMPTZ",
    "TIMETZ",
    "TIME",
})


def incremental_cursor_type_base(declared: str) -> str:
    """Normalize a mapping/schema type for incremental cursor gating."""
    text = " ".join((declared or "").strip().upper().split())
    if not text:
        return ""
    if text in {"TIMESTAMPTZ", "TIMETZ"} or (
        "WITH TIME ZONE" in text and "WITHOUT" not in text
    ):
        return "TIMETZ" if text == "TIMETZ" or text.startswith("TIME WITH") else "TIMESTAMPTZ"
    text = text.replace("WITHOUT TIME ZONE", "").replace(" ", "")
    return text.split("(", 1)[0]


def mapped_cursor_declared_type(
    mappings: list[dict[str, Any]] | None,
    schema: dict[str, Any] | None,
    cursor_column: str,
) -> str:
    """Declared type of the incremental cursor column (mapping, then schema)."""
    want = (cursor_column or "").strip().lower()
    if not want:
        return ""
    schema = schema or {}
    for item in mappings or []:
        src = str(item.get("source") or "").strip()
        if src.lower() != want:
            continue
        tgt = str(item.get("target") or "").strip()
        return str(
            item.get("type") or schema.get(src) or schema.get(tgt) or ""
        )
    return str(schema.get(cursor_column) or schema.get(want) or "")


def identity_incremental_cursor_reason(declared: str) -> str:
    """Refusal when this declared type is not a monotonic COPY cursor.

    Empty declared type stays allowed — payload COPY-safe checks still apply.
    """
    base = incremental_cursor_type_base(declared)
    if not base or base not in _UNSAFE_INCREMENTAL_CURSOR_BASES:
        return ""
    return (
        f"incremental COPY declined: cursor type {declared or base} is not a "
        "monotonic COPY cursor (BOOLEAN/float/JSON/tz-aware invent or skip "
        "rows). Use DATE, naive DATETIME/TIMESTAMP, TEXT, or INTEGER."
    )


def mapped_pair(
    pairs: list[tuple[str, str]], source_col: str
) -> tuple[str, str] | None:
    want = (source_col or "").strip().lower()
    if not want:
        return None
    for src, dest in pairs:
        if str(src).lower() == want:
            return str(src), str(dest)
    return None


def pg_cursor_predicate_sql(
    cur: Any,
    *,
    cursor_column: str,
    watermark: str | None,
    pk_column: str = "",
) -> str:
    """SQL fragment matching ``postgresql_reader`` lexicographic cursor seek.

    COPY cannot bind ``%s`` inside ``COPY (SELECT … WHERE …) TO STDOUT``, so
    values are rendered with the same ``mogrify`` the engine uses for PK-range
    literals. Empty watermark → empty predicate (first incremental = full table).
    """
    bookmark = present_cursor_bookmark(watermark)
    if bookmark is None:
        return ""
    cursor_ident = _quote(cursor_column)
    cur_val, _ = split_cursor_bookmark(bookmark, has_tiebreak=True)
    # D60/D98 — the run watermark re-reads the whole tie group: rows sharing
    # the watermark cursor value must be re-delivered regardless of their
    # key order (at-least-once; append dedupes boundary rows).
    return f"{cursor_ident} >= {_pg_quoted_literal(cur, cur_val)}"


def mysql_cursor_predicate_sql(
    cur: Any,
    *,
    cursor_column: str,
    watermark: str | None,
    pk_column: str = "",
) -> str:
    """SQL fragment matching ``mysql_reader`` lexicographic cursor seek.

    INSERT SELECT / LOAD DATA cannot bind ``%s`` in the COPY-shaped SELECT, so
    values are ``mogrify``'d the same way MySQL PK-range predicates are.
    """
    from services.copy_mysql_pg import _mysql_ident

    bookmark = present_cursor_bookmark(watermark)
    if bookmark is None:
        return ""
    cursor_ident = _mysql_ident(cursor_column)
    # D60/D98 — run watermark re-reads the whole tie group (>=).
    cur_val, _ = split_cursor_bookmark(bookmark, has_tiebreak=True)
    clause = f"{cursor_ident} >= %s"
    params = (cur_val,)
    pred = cur.mogrify(clause, params)
    if isinstance(pred, bytes):
        pred = pred.decode()
    return str(pred)


def _sqlite_quoted_literal(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    if isinstance(value, float):
        return repr(value)
    return "'" + str(value).replace("'", "''") + "'"


_SQLITE_DATETIME_HEAD = re.compile(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}")


def sqlite_normalize_cursor_watermark(value: str) -> str:
    """Naive ISO watermarks use space so they match SQLite TEXT DATETIME cells.

    ``datetime.isoformat()`` emits ``T``. SQLite ``datetime()`` and the
    sqlite3 default adapter emit space. Lexicographic ``>`` on mixed
    separators skips same-day later rows (space < ``T``) — silent
    incremental loss.
    """
    text = (value or "").strip()
    if len(text) >= 19 and text[10] == "T" and text[4] == "-" and text[7] == "-":
        return text[:10] + " " + text[11:]
    return text


def sqlite_cursor_sort_expr(cursor_ident: str) -> str:
    """Cursor operand that orders SQLite TEXT timestamps by time, not by separator.

    SQLite stores temporals as TEXT, and one column can hold both ISO forms
    (``2025-01-01T01:40:00`` from ``isoformat`` and ``2025-01-01 03:21:00``
    from ``datetime()`` / the sqlite3 adapter). Compared raw, space < ``T``, so
    later rows sort below the watermark and are skipped (QA MX3-04). Only cells
    shaped ``YYYY-MM-DDT…`` are rewritten to the space form; integers, reals
    and other text keep their own ordering.
    """
    return (
        f"(CASE WHEN {cursor_ident} GLOB "
        "'[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*' "
        f"THEN substr({cursor_ident}, 1, 10) || ' ' || substr({cursor_ident}, 12) "
        f"ELSE {cursor_ident} END)"
    )


def sqlite_cursor_operand(cursor_ident: str, watermark_value: str) -> str:
    """The cursor side of ``cursor > watermark`` on SQLite.

    A date-time watermark compares against :func:`sqlite_cursor_sort_expr`.
    Any other watermark keeps the bare column: the expression has no column
    affinity, so an INTEGER cursor against a quoted ``'9'`` would compare as
    integer < text and read nothing.
    """
    text = (watermark_value or "").strip()
    if len(text) >= 19 and text[10] in "T " and _SQLITE_DATETIME_HEAD.match(text):
        return sqlite_cursor_sort_expr(cursor_ident)
    return cursor_ident


def sqlite_cursor_predicate_sql(
    *,
    cursor_column: str,
    watermark: str | None,
    pk_column: str = "",
) -> str:
    """SQL fragment matching SQLite generic_sql lexicographic cursor seek.

    Tuple comparison is equivalent to the reader's OR/AND keyset for non-NULL
    cursors. Values are quoted — INSERT SELECT cannot bind through ATTACH COPY.
    Naive ISO ``T`` watermarks are normalized to space (SQLite TEXT DATETIME).
    """
    from services.copy_sqlite_common import sqlite_ident

    bookmark = present_cursor_bookmark(watermark)
    if bookmark is None:
        return ""
    cursor_ident = sqlite_ident(cursor_column)
    cur_val, _ = split_cursor_bookmark(bookmark, has_tiebreak=True)
    cursor_ident = sqlite_cursor_operand(cursor_ident, str(cur_val))
    cur_val = sqlite_normalize_cursor_watermark(str(cur_val))
    # D60/D98 — run watermark re-reads the whole tie group (>=).
    return f"{cursor_ident} >= {_sqlite_quoted_literal(cur_val)}"


def mysql_insert_from_staging_sql(
    dest_q: str, staging_q: str, columns: list[str], quote
) -> str:
    """Fail-closed append. ``INSERT IGNORE`` would hide duplicate PKs."""
    cols = ", ".join(quote(c) for c in columns)
    return f"INSERT INTO {dest_q} ({cols}) SELECT {cols} FROM {staging_q}"


def pg_insert_from_staging_sql(
    dest_ref: str, staging_ref: str, columns: list[str], quote
) -> str:
    cols = ", ".join(quote(c) for c in columns)
    return f"INSERT INTO {dest_ref} ({cols}) SELECT {cols} FROM {staging_ref}"


def _sql_null_safe_eq(dialect: str, left: str, right: str) -> str:
    if dialect == "mysql":
        return f"{left} <=> {right}"
    if dialect == "sqlite":
        return f"{left} IS {right}"
    return f"{left} IS NOT DISTINCT FROM {right}"


# A value slot in a statement composed of route-quoted identifiers; the value
# itself is always bound (:func:`bind_statement`), never written into the SQL.
# A text literal escaped by hand is not one on MariaDB, where a backslash is an
# escape character: ``'back\\slash'`` read as ``backslash``.
BIND = "\x00bind\x00"


def bind_statement(dialect: str, sql: str, params: list[Any]) -> tuple[str, tuple]:
    """``(sql, params)`` for the DB-API cursor: each :data:`BIND` slot, in order."""
    if dialect == "sqlite":
        return sql.replace(BIND, "?"), tuple(params)
    # pymysql / psycopg2 interpolate with ``%``: a literal one is doubled.
    return sql.replace("%", "%%").replace(BIND, "%s"), tuple(params)


def _sql_mark_eq(dialect: str, ident: str, mark: str) -> tuple[str, list[Any]]:
    """``(predicate, values)``: ``ident`` is the stored mark's cursor value.

    The bookmark value comes from present_cell_text (ISO ``T``), while an
    engine's temporal text form renders space-separated — compare both sides
    in the same separator-normalized form (same rule as
    sqlite_cursor_sort_expr / sqlite_normalize_cursor_watermark, MX3-04).
    """
    value = sqlite_normalize_cursor_watermark(str(mark))
    # Try the engine's own typed equality first: it binds the value in the
    # column's domain, which a pure text compare cannot do — a MySQL
    # ``datetime(6)`` column CAST AS CHAR renders ``...:00.000000`` and never
    # equals a second-precision value, so the boundary dedupe silently
    # dropped no rows and the append INSERT hit Duplicate entry. For a TEXT
    # staging cell in ``T`` form the typed compare misses instead, so the
    # separator-normalized text form stays as the fallback.
    typed = _sql_null_safe_eq(dialect, ident, BIND)
    if dialect == "mysql":
        text_eq = (
            f"(CASE WHEN CAST({ident} AS CHAR) REGEXP "
            "'^[0-9]{4}-[0-9]{2}-[0-9]{2}T' THEN "
            f"CONCAT(SUBSTRING(CAST({ident} AS CHAR), 1, 10), ' ', "
            f"SUBSTRING(CAST({ident} AS CHAR), 12)) "
            f"ELSE CAST({ident} AS CHAR) END) = {BIND}"
        )
    elif dialect == "sqlite":
        text_eq = f"{sqlite_cursor_sort_expr(f'CAST({ident} AS TEXT)')} = {BIND}"
    else:
        text_eq = (
            f"(CASE WHEN {ident}::text ~ '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}T' THEN "
            f"substring({ident}::text from 1 for 10) || ' ' || "
            f"substring({ident}::text from 12) ELSE {ident}::text END) = {BIND}"
        )
    return f"({typed} OR {text_eq})", [value, value]


def boundary_mark(watermark: Any) -> str:
    """The cursor value of the tie group at the stored watermark ("" when none).

    A seed that re-reads behind the stored mark names the mark itself: the
    tie group is at the stored watermark, not at the lowered seed.
    """
    if watermark is None or str(watermark) == "":
        return ""
    cur_val, _tb = split_cursor_bookmark(str(watermark), has_tiebreak=True)
    return str(getattr(watermark, "replay_through", "") or cur_val)


def boundary_append_insert_stmt(
    dest_ref: str,
    staging_ref: str,
    columns: list[str],
    quote,
    *,
    dialect: str,
    cursor_col: str,
    watermark: str | None,
    pk_col: str = "",
) -> tuple[str, tuple]:
    """``(sql, params)``: append INSERT FROM staging that re-reads the tie group.

    The source seed is ``cursor >= watermark``, so staging can carry rows the
    destination already holds. Boundary rows (``cursor == watermark``) are
    inserted only when absent: keyed loads match by the mapped primary key,
    unkeyed loads by full-row content. Rows past the watermark always pass;
    a conflicting key there still fails closed on the destination PK.

    The mark is bound, never inlined. Cursor and key are matched with plain
    ``=`` (a row at the mark has a cursor, a key is never NULL), so the
    destination's index serves the anti-join; NULL-safe equality is kept for
    the value columns an unkeyed load matches on.
    """
    cols = ", ".join(quote(c) for c in columns)
    mark = boundary_mark(watermark)
    if not mark:
        # Bound even with no values: pymysql / psycopg2 interpolate any params
        # tuple, so a ``%`` in an identifier must be doubled here too (LOW-1).
        stmt = f"INSERT INTO {dest_ref} ({cols}) SELECT {cols} FROM {staging_ref}"  # nosec B608
        return bind_statement(dialect, stmt, [])
    s_cur = f"s.{quote(cursor_col)}"
    at_mark, values = _sql_mark_eq(dialect, s_cur, mark)
    plain = {cursor_col, pk_col} - {""}
    match = " AND ".join(
        f"d.{quote(c)} = s.{quote(c)}" if c in plain
        else _sql_null_safe_eq(dialect, f"d.{quote(c)}", f"s.{quote(c)}")
        for c in dict.fromkeys([cursor_col, *([pk_col] if pk_col else columns)])
    )
    stmt = (
        f"INSERT INTO {dest_ref} ({cols}) SELECT {cols} FROM {staging_ref} s "  # nosec B608
        f"WHERE NOT EXISTS (SELECT 1 FROM {dest_ref} d WHERE {match} AND {at_mark})"
    )
    return bind_statement(dialect, stmt, values)


def replay_prune_sql(
    *,
    dialect: str,
    dest_ref: str,
    staging_ref: str,
    quote,
    cursor_col: str,
    match_cols: list[str],
    through: str,
) -> tuple[tuple[str, tuple], tuple[str, tuple]]:
    """``(count, delete)`` bound statements for staged re-reads the destination holds.

    Identifiers arrive quoted by the route's own ``quote``; ``through`` is the
    stored watermark's cursor value, bound (never inlined).
    Strictly below the stored mark: the tie group at it keeps its own rule (an
    upsert rewrites a changed peer; an append drops delivered peers —
    :func:`boundary_append_insert_stmt`).
    """
    s_cur = f"s.{quote(cursor_col)}"
    # Below the mark a row has a cursor, and identity columns are keys: plain
    # ``=`` lets the destination's index serve the probe (NULL-safe does not).
    same = " AND ".join(f"d.{quote(c)} = s.{quote(c)}" for c in dict.fromkeys([cursor_col, *match_cols]))
    below = f"{s_cur} < {BIND}"
    landed = f"{below} AND EXISTS (SELECT 1 FROM {dest_ref} d WHERE {same})"
    count_sql = f"SELECT COUNT(*) FROM {staging_ref} s WHERE {below}"  # nosec B608
    if dialect == "mysql":
        delete_sql = f"DELETE s FROM {staging_ref} s WHERE {landed}"  # nosec B608
    elif dialect == "sqlite":
        delete_sql = (
            f"DELETE FROM {staging_ref} WHERE rowid IN "  # nosec B608
            f"(SELECT s.rowid FROM {staging_ref} s WHERE {landed})"
        )
    else:
        delete_sql = f"DELETE FROM {staging_ref} s WHERE {landed}"  # nosec B608
    return bind_statement(dialect, count_sql, [through]), bind_statement(dialect, delete_sql, [through])


def prune_replayed_staging(
    dst_cur: Any,
    result: FastPathResult,
    *,
    dialect: str,
    dest_ref: str,
    staging_ref: str,
    quote,
    cursor_col: str,
    match_cols: list[str],
    watermark: str | None,
) -> tuple[FastPathResult, int]:
    """Drop staged re-reads the destination already holds (audit C1).

    A commit-safe window seeds the COPY behind the stored watermark
    (``services.commit_safe_window.ReplaySeed``), so staging carries rows an
    earlier run delivered. A staged row below the stored watermark whose
    row version — its cursor value and its identity (``match_cols``; none when
    the cursor itself is the unique key) — is already at the destination is
    that delivery: it leaves staging before the append or the merge, so a quiet
    poll stays a no-op and a late commit is the only row written. A row edited
    in place without moving its cursor is the same version: it stays
    out-of-window drift (D188). Returns the result re-counted and the rows
    still staged.
    """
    through = str(getattr(watermark, "replay_through", "") or "")
    staged = int(result.source_rows)
    if not through or not staged:
        return result, staged
    if dialect == "sqlite":
        through = sqlite_normalize_cursor_watermark(through)
    count_stmt, delete_stmt = replay_prune_sql(
        dialect=dialect, dest_ref=dest_ref, staging_ref=staging_ref, quote=quote,
        cursor_col=cursor_col, match_cols=match_cols, through=through,
    )
    dst_cur.execute(*count_stmt)
    replayed = int(dst_cur.fetchone()[0] or 0)
    if not replayed:
        return result, staged
    dst_cur.execute(*delete_stmt)
    removed = max(0, int(dst_cur.rowcount or 0))
    remaining = max(0, staged - removed)
    snapshot = dict(result.source_snapshot or {})
    snapshot["replay_rows_read"] = replayed
    snapshot["replay_rows_already_landed"] = removed
    return (
        result._replace(rows_copied=remaining, source_rows=remaining, source_snapshot=snapshot),
        remaining,
    )


def read_high_water_row(
    cur: Any,
    table_sql: str,
    columns: list[str],
    quote,
    *,
    mysql: bool = False,
    sqlite: bool = False,
) -> tuple[Any, ...] | None:
    """MAX(cursor[, pk]) of the copied population. NULLs do not advance the mark."""
    if not columns:
        return None
    idents = [quote(c) for c in columns]
    sort_keys = list(idents)
    if sqlite:
        sort_keys[0] = sqlite_cursor_sort_expr(idents[0])
    order = ", ".join(
        f"{key} DESC" if mysql else f"{key} DESC NULLS LAST" for key in sort_keys
    )
    cur.execute(
        f"SELECT {', '.join(idents)} FROM {table_sql} "  # nosec B608
        f"WHERE {idents[0]} IS NOT NULL ORDER BY {order} LIMIT 1"
    )
    row = cur.fetchone()
    return tuple(row) if row else None


def encode_high_water(row: tuple[Any, ...] | None) -> str:
    if not row:
        return ""
    from services.value_serializer import present_cell_text

    parts = [present_cell_text(v) for v in row]
    if any(p is None for p in parts):
        return ""
    return encode_keyset_bookmark(list(parts))


def _require_mapped_cursor(
    pairs: list[tuple[str, str]], cursor_column: str, pk_column: str
) -> tuple[str, str, str, str]:
    mapped = mapped_pair(pairs, cursor_column)
    if mapped is None:
        raise FastPathUnavailable(
            "incremental COPY requires the cursor column to be mapped"
        )
    src_cursor, dest_cursor = mapped
    dest_pk = ""
    src_pk = ""
    if (pk_column or "").strip() and pk_column.strip() != cursor_column:
        pk_mapped = mapped_pair(pairs, pk_column)
        if pk_mapped is None:
            raise FastPathUnavailable(
                "incremental COPY tie-break PK must be mapped when the watermark is composite"
            )
        src_pk, dest_pk = pk_mapped
    return src_cursor, dest_cursor, src_pk, dest_pk


def _source_where(
    source_cfg: dict[str, Any],
    source_schema: str,
    source_table: str,
    cursor_column: str,
    watermark: str | None,
    pk_column: str,
) -> str:
    from services.copy_pg_mysql import _pg_connect

    conn = _pg_connect(source_cfg)
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            # Probe only — identifiers are quoted; the table must exist.
            cur.execute(
                "SELECT 1 FROM pg_catalog.pg_class c "
                "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = %s AND c.relname = %s LIMIT 1",
                (source_schema or "public", source_table),
            )
            if cur.fetchone() is None:
                raise FastPathUnavailable("incremental COPY source table is absent")
            return pg_cursor_predicate_sql(
                cur,
                cursor_column=cursor_column,
                watermark=watermark,
                pk_column=pk_column,
            )
    finally:
        try:
            conn.close()
        except Exception:
            logger.debug("incremental WHERE probe close skipped", exc_info=True)


def _mysql_source_where(
    source_cfg: dict[str, Any],
    source_table: str,
    cursor_column: str,
    watermark: str | None,
    pk_column: str,
) -> str:
    from services.copy_mysql_pg import _mysql_connect

    conn = _mysql_connect(source_cfg)
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = DATABASE() AND table_name = %s LIMIT 1",
                (source_table,),
            )
            if cur.fetchone() is None:
                raise FastPathUnavailable("incremental COPY source table is absent")
            return mysql_cursor_predicate_sql(
                cur,
                cursor_column=cursor_column,
                watermark=watermark,
                pk_column=pk_column,
            )
    finally:
        try:
            conn.close()
        except Exception:
            logger.debug("mysql incremental WHERE probe close skipped", exc_info=True)


def _sqlite_source_where(
    source_cfg: dict[str, Any],
    source_table: str,
    cursor_column: str,
    watermark: str | None,
    pk_column: str,
) -> str:
    from services.copy_sqlite_common import sqlite_connect, sqlite_table_exists

    conn = sqlite_connect(source_cfg)
    try:
        if not sqlite_table_exists(conn, source_table):
            raise FastPathUnavailable("incremental COPY source table is absent")
        return sqlite_cursor_predicate_sql(
            cursor_column=cursor_column,
            watermark=watermark,
            pk_column=pk_column,
        )
    finally:
        try:
            conn.close()
        except Exception:
            logger.debug("sqlite incremental WHERE probe close skipped", exc_info=True)


def _sqlite_mapped_dest_pk(
    source_cfg: dict[str, Any],
    source_table: str,
    pairs: list[tuple[str, str]],
) -> str:
    from services.copy_pg_mysql import mapped_single_pk
    from services.copy_sqlite_common import sqlite_connect, sqlite_table_pk_columns

    conn = sqlite_connect(source_cfg)
    try:
        pk_cols = sqlite_table_pk_columns(conn, source_table)
        pk_map = mapped_single_pk(pk_cols, pairs)
        if pk_map is None:
            raise FastPathUnavailable(
                "incremental COPY requires exactly one mapped primary key"
            )
        return pk_map[1]
    finally:
        try:
            conn.close()
        except Exception:
            logger.debug("sqlite incremental PK probe close skipped", exc_info=True)


def _stamp_incremental(
    result: FastPathResult,
    *,
    watermark: str,
    dest_count: int,
    dest_count_before: int,
    staging_count: int,
    sync_mode: str,
    proof_scope: str,
) -> FastPathResult:
    snapshot = dict(result.source_snapshot or {})
    snapshot["incremental"] = True
    snapshot["incremental_sync_mode"] = sync_mode
    snapshot["incremental_watermark"] = watermark
    snapshot["dest_count"] = dest_count
    snapshot["dest_count_before"] = dest_count_before
    snapshot["staging_count"] = staging_count
    return FastPathResult(
        rows_copied=result.source_rows,
        source_rows=result.source_rows,
        source_checksum=result.source_checksum,
        target_rows=result.target_rows,
        target_checksum=result.target_checksum,
        source_snapshot=snapshot,
        indexes_carried=result.indexes_carried,
        proof_scope=proof_scope,
    )


def _apply_staging_to_mysql(
    dst_cur: Any,
    *,
    dest_q: str,
    staging_q: str,
    staging_name: str,
    dest_table: str,
    target_cols: list[str],
    dest_pk: str,
    dest_cursor: str,
    dest_pk_col: str,
    dest_count_before: int,
    mode: str,
    result: FastPathResult,
    quote,
    watermark: str | None = None,
) -> FastPathResult:
    from services.copy_upsert import (
        UPSERT_PROOF_SCOPE,
        merge_staging_into_dest,
        mysql_upsert_from_staging_sql,
        _result_with_upsert_proof,
    )

    wm_cols = [dest_cursor] + ([dest_pk_col] if dest_pk_col else [])
    high = encode_high_water(
        read_high_water_row(dst_cur, staging_q, wm_cols, quote, mysql=True)
    )
    result, staging_count = prune_replayed_staging(
        dst_cur, result, dialect="mysql", dest_ref=dest_q, staging_ref=staging_q, quote=quote,
        cursor_col=dest_cursor, match_cols=[c for c in (dest_pk, dest_pk_col) if c],
        watermark=watermark,
    )
    if staging_count == 0:
        dst_cur.execute(f"DROP TABLE IF EXISTS {staging_q}")  # nosec B608
        return _stamp_incremental(
            result,
            watermark="",
            dest_count=dest_count_before,
            dest_count_before=dest_count_before,
            staging_count=0,
            sync_mode=mode,
            proof_scope=APPEND_PROOF_SCOPE
            if mode == "incremental_append"
            else UPSERT_PROOF_SCOPE,
        )
    if mode == "incremental_deduped":
        preexisting, join_count, dest_count = merge_staging_into_dest(
            dst_cur,
            merge_sql=mysql_upsert_from_staging_sql(
                dest_q, staging_q, target_cols, dest_pk, quote
            ),
            dest_q=dest_q,
            staging_q=staging_q,
            pk_ident=quote(dest_pk),
        )
        proven = _result_with_upsert_proof(
            result,
            join_count=join_count,
            dest_count=dest_count,
            staging_table=staging_name,
            dest_table=dest_table,
            dest_preexisting=preexisting,
        )
        return _stamp_incremental(
            proven,
            watermark=high,
            dest_count=dest_count,
            dest_count_before=dest_count_before,
            staging_count=staging_count,
            sync_mode=mode,
            proof_scope=UPSERT_PROOF_SCOPE,
        )
    # 5c: an edit at the mark is refused, never left out on its key alone.
    check_staged_tie_group(
        dst_cur, mode=mode, watermark=watermark, key_col=dest_pk, dialect="mysql", dest_ref=dest_q, staging_ref=staging_q, quote=quote,
        cursor_col=dest_cursor, columns=target_cols,
    )
    dst_cur.execute(
        *boundary_append_insert_stmt(
            dest_q,
            staging_q,
            target_cols,
            quote,
            dialect="mysql",
            cursor_col=dest_cursor,
            watermark=watermark,
            pk_col=dest_pk,
        )
    )
    inserted = int(dst_cur.rowcount or 0)
    dst_cur.execute(f"SELECT COUNT(*) FROM {dest_q}")  # nosec B608
    dest_count = int(dst_cur.fetchone()[0])
    expected = dest_count_before + inserted
    if dest_count != expected:
        raise ValueError(
            "incremental append refused: dest COUNT(*) "
            f"{dest_count} != dest_before {dest_count_before} "
            f"+ inserted {inserted}"
        )
    if staging_count != inserted:
        if isinstance(result.source_snapshot, dict):
            result.source_snapshot["boundary_rows_replayed"] = staging_count - inserted
        result = result._replace(rows_copied=inserted, source_rows=inserted)
    dst_cur.execute(f"DROP TABLE IF EXISTS {staging_q}")  # nosec B608
    return _stamp_incremental(
        result,
        watermark=high,
        dest_count=dest_count,
        dest_count_before=dest_count_before,
        staging_count=staging_count,
        sync_mode=mode,
        proof_scope=APPEND_PROOF_SCOPE,
    )


def _apply_staging_to_pg(
    dst_cur: Any,
    *,
    dest_ref: str,
    staging_ref: str,
    staging_name: str,
    dest_table: str,
    target_cols: list[str],
    dest_pk: str,
    dest_cursor: str,
    dest_pk_col: str,
    dest_count_before: int,
    mode: str,
    result: FastPathResult,
    watermark: str | None = None,
) -> FastPathResult:
    from services.copy_upsert import (
        UPSERT_PROOF_SCOPE,
        merge_staging_into_dest,
        pg_upsert_from_staging_sql,
        _result_with_upsert_proof,
    )

    wm_cols = [dest_cursor] + ([dest_pk_col] if dest_pk_col else [])
    high = encode_high_water(
        read_high_water_row(dst_cur, staging_ref, wm_cols, _quote, mysql=False)
    )
    result, staging_count = prune_replayed_staging(
        dst_cur, result, dialect="pg", dest_ref=dest_ref, staging_ref=staging_ref, quote=_quote,
        cursor_col=dest_cursor, match_cols=[c for c in (dest_pk, dest_pk_col) if c],
        watermark=watermark,
    )
    if staging_count == 0:
        dst_cur.execute(f"DROP TABLE IF EXISTS {staging_ref}")  # nosec B608
        return _stamp_incremental(
            result,
            watermark="",
            dest_count=dest_count_before,
            dest_count_before=dest_count_before,
            staging_count=0,
            sync_mode=mode,
            proof_scope=APPEND_PROOF_SCOPE
            if mode == "incremental_append"
            else UPSERT_PROOF_SCOPE,
        )
    if mode == "incremental_deduped":
        preexisting, join_count, dest_count = merge_staging_into_dest(
            dst_cur,
            merge_sql=pg_upsert_from_staging_sql(
                dest_ref, staging_ref, target_cols, dest_pk, _quote
            ),
            dest_q=dest_ref,
            staging_q=staging_ref,
            pk_ident=_quote(dest_pk),
        )
        proven = _result_with_upsert_proof(
            result,
            join_count=join_count,
            dest_count=dest_count,
            staging_table=staging_name,
            dest_table=dest_table,
            dest_preexisting=preexisting,
        )
        return _stamp_incremental(
            proven,
            watermark=high,
            dest_count=dest_count,
            dest_count_before=dest_count_before,
            staging_count=staging_count,
            sync_mode=mode,
            proof_scope=UPSERT_PROOF_SCOPE,
        )
    # 5c: an edit at the mark is refused, never left out on its key alone.
    check_staged_tie_group(
        dst_cur, mode=mode, watermark=watermark, key_col=dest_pk, dialect="pg", dest_ref=dest_ref, staging_ref=staging_ref, quote=_quote,
        cursor_col=dest_cursor, columns=target_cols,
    )
    dst_cur.execute(
        *boundary_append_insert_stmt(
            dest_ref,
            staging_ref,
            target_cols,
            _quote,
            dialect="pg",
            cursor_col=dest_cursor,
            watermark=watermark,
            pk_col=dest_pk,
        )
    )
    inserted = int(dst_cur.rowcount or 0)
    dst_cur.execute(f"SELECT COUNT(*) FROM {dest_ref}")  # nosec B608
    dest_count = int(dst_cur.fetchone()[0])
    expected = dest_count_before + inserted
    if dest_count != expected:
        raise ValueError(
            "incremental append refused: dest COUNT(*) "
            f"{dest_count} != dest_before {dest_count_before} "
            f"+ inserted {inserted}"
        )
    if staging_count != inserted:
        if isinstance(result.source_snapshot, dict):
            result.source_snapshot["boundary_rows_replayed"] = staging_count - inserted
        result = result._replace(rows_copied=inserted, source_rows=inserted)
    dst_cur.execute(f"DROP TABLE IF EXISTS {staging_ref}")  # nosec B608
    return _stamp_incremental(
        result,
        watermark=high,
        dest_count=dest_count,
        dest_count_before=dest_count_before,
        staging_count=staging_count,
        sync_mode=mode,
        proof_scope=APPEND_PROOF_SCOPE,
    )


def _apply_staging_to_sqlite(
    dst_cur: Any,
    *,
    dest_q: str,
    staging_q: str,
    staging_name: str,
    dest_table: str,
    target_cols: list[str],
    dest_pk: str,
    dest_cursor: str,
    dest_pk_col: str,
    dest_count_before: int,
    mode: str,
    result: FastPathResult,
    watermark: str | None = None,
) -> FastPathResult:
    from services.copy_sqlite_common import sqlite_ident
    from services.copy_upsert import (
        UPSERT_PROOF_SCOPE,
        merge_staging_into_dest,
        sqlite_upsert_from_staging_sql,
        _result_with_upsert_proof,
    )

    wm_cols = [dest_cursor] + ([dest_pk_col] if dest_pk_col else [])
    high = encode_high_water(
        read_high_water_row(
            dst_cur, staging_q, wm_cols, sqlite_ident, mysql=False, sqlite=True
        )
    )
    result, staging_count = prune_replayed_staging(
        dst_cur, result, dialect="sqlite", dest_ref=dest_q, staging_ref=staging_q,
        quote=sqlite_ident, cursor_col=dest_cursor,
        match_cols=[c for c in (dest_pk, dest_pk_col) if c], watermark=watermark,
    )
    if staging_count == 0:
        dst_cur.execute(f"DROP TABLE IF EXISTS {staging_q}")  # nosec B608
        return _stamp_incremental(
            result,
            watermark="",
            dest_count=dest_count_before,
            dest_count_before=dest_count_before,
            staging_count=0,
            sync_mode=mode,
            proof_scope=APPEND_PROOF_SCOPE
            if mode == "incremental_append"
            else UPSERT_PROOF_SCOPE,
        )
    if mode == "incremental_deduped":
        preexisting, join_count, dest_count = merge_staging_into_dest(
            dst_cur,
            merge_sql=sqlite_upsert_from_staging_sql(
                dest_q, staging_q, target_cols, dest_pk, sqlite_ident
            ),
            dest_q=dest_q,
            staging_q=staging_q,
            pk_ident=sqlite_ident(dest_pk),
        )
        proven = _result_with_upsert_proof(
            result,
            join_count=join_count,
            dest_count=dest_count,
            staging_table=staging_name,
            dest_table=dest_table,
            dest_preexisting=preexisting,
        )
        return _stamp_incremental(
            proven,
            watermark=high,
            dest_count=dest_count,
            dest_count_before=dest_count_before,
            staging_count=staging_count,
            sync_mode=mode,
            proof_scope=UPSERT_PROOF_SCOPE,
        )
    # D102: refuse to start the merge statement after a cancel.
    from services.cancel_check import cancel_checkpoint

    cancel_checkpoint()
    # 5c: an edit at the mark is refused, never left out on its key alone.
    check_staged_tie_group(
        dst_cur, mode=mode, watermark=watermark, key_col=dest_pk, dialect="sqlite", dest_ref=dest_q, staging_ref=staging_q, quote=sqlite_ident,
        cursor_col=dest_cursor, columns=target_cols,
    )
    dst_cur.execute(
        *boundary_append_insert_stmt(
            dest_q,
            staging_q,
            target_cols,
            sqlite_ident,
            dialect="sqlite",
            cursor_col=dest_cursor,
            watermark=watermark,
            pk_col=dest_pk,
        )
    )
    inserted = int(dst_cur.rowcount or 0)
    dst_cur.execute(f"SELECT COUNT(*) FROM {dest_q}")  # nosec B608
    dest_count = int(dst_cur.fetchone()[0])
    expected = dest_count_before + inserted
    if dest_count != expected:
        raise ValueError(
            "incremental append refused: dest COUNT(*) "
            f"{dest_count} != dest_before {dest_count_before} "
            f"+ inserted {inserted}"
        )
    if staging_count != inserted:
        if isinstance(result.source_snapshot, dict):
            result.source_snapshot["boundary_rows_replayed"] = staging_count - inserted
        result = result._replace(rows_copied=inserted, source_rows=inserted)
    dst_cur.execute(f"DROP TABLE IF EXISTS {staging_q}")  # nosec B608
    return _stamp_incremental(
        result,
        watermark=high,
        dest_count=dest_count,
        dest_count_before=dest_count_before,
        staging_count=staging_count,
        sync_mode=mode,
        proof_scope=APPEND_PROOF_SCOPE,
    )


def _sqlite_incremental_idents(dest_table: str) -> tuple[str, str, str]:
    from services.copy_sqlite_common import sqlite_ident
    from services.copy_upsert import staging_table_name

    dest_q = sqlite_ident(dest_table)
    staging = staging_table_name(dest_table)
    return dest_q, staging, sqlite_ident(staging)


def _prepare_sqlite_incremental_dest(
    dest_cfg: dict[str, Any],
    dest_table: str,
    pairs: list[tuple[str, str]],
    sqlite_ddls: list[str],
    dest_pk: str,
    mode: str = "",
) -> tuple[bool, int]:
    """Create dest with PK if missing. Returns (created_here, dest_count_before)."""
    from services.copy_sqlite_common import (
        sqlite_connect,
        sqlite_create_sql,
        sqlite_ident,
        sqlite_table_exists,
        sqlite_table_pk_columns,
    )

    dest_q = sqlite_ident(dest_table)
    dest_conn = sqlite_connect(dest_cfg)
    created_dest = False
    dest_count_before = 0
    try:
        dest_conn.execute("BEGIN IMMEDIATE")
        if not sqlite_table_exists(dest_conn, dest_table):
            dest_conn.execute(
                sqlite_create_sql(dest_table, pairs, sqlite_ddls, create_key_for_mode(mode, dest_pk))
            )
            settle_fast_path_create_on(dest_conn, dest_dialect="sqlite", dest_table=dest_table)
            created_dest = True
        else:
            dest_pks = sqlite_table_pk_columns(dest_conn, dest_table)
            if create_key_for_mode(mode, dest_pk) and not any(
                c.lower() == dest_pk.lower() for c in dest_pks
            ):
                raise FastPathUnavailable(
                    "incremental COPY dest must enforce the mapped primary key"
                )
            dest_count_before = int(
                dest_conn.execute(f"SELECT COUNT(*) FROM {dest_q}").fetchone()[0]  # nosec B608
            )
        dest_conn.commit()
        return created_dest, dest_count_before
    except Exception:
        try:
            dest_conn.rollback()
        except Exception:
            logger.debug("sqlite incremental dest probe rollback skipped", exc_info=True)
        raise
    finally:
        try:
            dest_conn.close()
        except Exception:
            logger.debug("sqlite incremental dest probe close skipped", exc_info=True)


def _finish_sqlite_incremental_staging(
    dest_cfg: dict[str, Any],
    *,
    dest_table: str,
    dest_pk: str,
    dest_cursor: str,
    dest_pk_col: str,
    dest_count_before: int,
    target_cols: list[str],
    mode: str,
    result: FastPathResult,
    created_dest: bool,
    watermark: str | None = None,
) -> FastPathResult:
    from services.copy_sqlite_common import sqlite_connect

    dest_q, staging, staging_q = _sqlite_incremental_idents(dest_table)
    dest_conn = None
    try:
        dest_conn = sqlite_connect(dest_cfg)
        dest_conn.execute("BEGIN IMMEDIATE")
        dst_cur = dest_conn.cursor()
        out = _apply_staging_to_sqlite(
            dst_cur,
            dest_q=dest_q,
            staging_q=staging_q,
            staging_name=staging,
            dest_table=dest_table,
            target_cols=target_cols,
            dest_pk=dest_pk,
            dest_cursor=dest_cursor,
            dest_pk_col=dest_pk_col,
            dest_count_before=dest_count_before,
            mode=mode,
            result=result,
            watermark=watermark,
        )
        dest_conn.commit()
        return out
    except Exception:
        if dest_conn is not None:
            try:
                dest_conn.rollback()
            except Exception:
                logger.debug("sqlite incremental apply rollback skipped", exc_info=True)
        cleanup = dest_conn
        opened = False
        if cleanup is None:
            cleanup = sqlite_connect(dest_cfg)
            opened = True
        try:
            cleanup.execute(f"DROP TABLE IF EXISTS {staging_q}")  # nosec B608
            if created_dest:
                cleanup.execute(f"DROP TABLE IF EXISTS {dest_q}")  # nosec B608
            cleanup.commit()
        except Exception:
            logger.debug("sqlite incremental cleanup skipped", exc_info=True)
        if opened:
            try:
                cleanup.close()
            except Exception:
                logger.debug("sqlite incremental cleanup close skipped", exc_info=True)
        raise
    finally:
        if dest_conn is not None:
            try:
                dest_conn.close()
            except Exception:
                logger.debug("sqlite incremental dest close skipped", exc_info=True)


def copy_postgres_to_mysql_incremental(
    *,
    source_cfg: dict[str, Any],
    source_schema: str,
    source_table: str,
    dest_cfg: dict[str, Any],
    dest_table: str,
    pairs: list[tuple[str, str]],
    mysql_ddls: list[str],
    sync_mode: str,
    cursor_column: str,
    watermark: str | None,
    pk_column: str = "",
) -> FastPathResult:
    """Filtered PG→MySQL COPY into staging, then append INSERT or upsert MERGE."""
    from services.copy_pg_mysql import (
        _mysql_connect,
        _mysql_create_sql,
        _mysql_ident,
        _pg_connect,
        copy_postgres_to_mysql,
        mapped_single_pk,
    )
    from services.copy_fast_path import source_table_shape
    from services.copy_upsert import staging_table_name

    mode = (sync_mode or "").strip().lower()
    if mode not in COPY_INCREMENTAL_MODES:
        raise FastPathUnavailable(f"incremental COPY does not cover {sync_mode!r}")
    src_cursor, dest_cursor, _src_pk, dest_pk_col = _require_mapped_cursor(
        pairs, cursor_column, pk_column
    )
    source_cols = [p[0] for p in pairs]
    target_cols = [p[1] for p in pairs]
    source_where = _source_where(
        source_cfg, source_schema, source_table, src_cursor, watermark, pk_column
    )

    source_conn = _pg_connect(source_cfg)
    try:
        source_conn.autocommit = True
        with source_conn.cursor() as src_cur:
            shape = source_table_shape(
                src_cur, source_schema, source_table, source_cols
            )
        pk_map = mapped_single_pk(list(shape.primary_key or []), pairs)
        if pk_map is None:
            raise FastPathUnavailable(
                "incremental COPY requires exactly one mapped primary key"
            )
        _src_pk_table, dest_pk = pk_map
    finally:
        source_conn.close()

    dest_q = _mysql_ident(dest_table)
    staging = staging_table_name(dest_table)
    staging_q = _mysql_ident(staging)
    dest_conn = _mysql_connect(dest_cfg)
    created_dest = False
    dest_count_before = 0
    try:
        with dest_conn.cursor() as dst_cur:
            dst_cur.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = DATABASE() AND table_name = %s LIMIT 1",
                (dest_table,),
            )
            if dst_cur.fetchone() is None:
                create_sql = _mysql_create_sql(
                    dest_table, pairs, mysql_ddls, create_key_for_mode(mode, dest_pk)
                )
                dst_cur.execute(create_sql)  # nosec B608
                settle_fast_path_create_on(
                    dst_cur, dest_dialect="mysql", dest_table=dest_table
                )
                dest_conn.commit()
                created_dest = True
            else:
                dst_cur.execute(f"SELECT COUNT(*) FROM {dest_q}")  # nosec B608
                dest_count_before = int(dst_cur.fetchone()[0])
    finally:
        try:
            dest_conn.close()
        except Exception:
            logger.debug("mysql incremental dest probe close skipped", exc_info=True)

    dest_conn = None
    try:
        result = copy_postgres_to_mysql(
            source_cfg=source_cfg,
            source_schema=source_schema,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=staging,
            pairs=pairs,
            mysql_ddls=mysql_ddls,
            replace_destination=True,
            source_where=source_where,
        )
        dest_conn = _mysql_connect(dest_cfg)
        with dest_conn.cursor() as dst_cur:
            out = _apply_staging_to_mysql(
                dst_cur,
                dest_q=dest_q,
                staging_q=staging_q,
                staging_name=staging,
                dest_table=dest_table,
                target_cols=target_cols,
                dest_pk=dest_pk,
                dest_cursor=dest_cursor,
                dest_pk_col=dest_pk_col,
                dest_count_before=dest_count_before,
            mode=mode,
                result=result,
                watermark=watermark,
                quote=_mysql_ident,
            )
            dest_conn.commit()
            return out
    except Exception:
        cleanup = dest_conn or _mysql_connect(dest_cfg)
        try:
            with cleanup.cursor() as dst_cur:
                dst_cur.execute(f"DROP TABLE IF EXISTS {staging_q}")  # nosec B608
                if created_dest:
                    dst_cur.execute(f"DROP TABLE IF EXISTS {dest_q}")  # nosec B608
            cleanup.commit()
        except Exception:
            logger.debug("mysql incremental cleanup skipped", exc_info=True)
        if cleanup is not dest_conn:
            try:
                cleanup.close()
            except Exception:
                logger.debug("mysql incremental cleanup close skipped", exc_info=True)
        raise
    finally:
        if dest_conn is not None:
            try:
                dest_conn.close()
            except Exception:
                logger.debug("mysql incremental dest close skipped", exc_info=True)


def copy_between_postgres_incremental(
    *,
    source_cfg: dict[str, Any],
    source_schema: str,
    source_table: str,
    dest_cfg: dict[str, Any],
    dest_schema: str,
    dest_table: str,
    pairs: list[tuple[str, str]],
    sync_mode: str,
    cursor_column: str,
    watermark: str | None,
    pk_column: str = "",
) -> FastPathResult:
    """Filtered PG→PG binary COPY into staging, then append INSERT or upsert MERGE."""
    from services.copy_fast_path import (
        _connect,
        _table_ref,
        copy_between_postgres,
        create_destination_like_source,
        source_table_shape,
    )
    from services.copy_pg_mysql import mapped_single_pk
    from services.copy_upsert import staging_table_name

    mode = (sync_mode or "").strip().lower()
    if mode not in COPY_INCREMENTAL_MODES:
        raise FastPathUnavailable(f"incremental COPY does not cover {sync_mode!r}")
    src_cursor, dest_cursor, _src_pk, dest_pk_col = _require_mapped_cursor(
        pairs, cursor_column, pk_column
    )
    source_cols = [p[0] for p in pairs]
    target_cols = [p[1] for p in pairs]
    source_where = _source_where(
        source_cfg, source_schema, source_table, src_cursor, watermark, pk_column
    )

    source_conn = _connect(source_cfg)
    dest_conn = _connect(dest_cfg)
    dest_ref = _table_ref(dest_schema, dest_table)
    staging = staging_table_name(dest_table)
    staging_ref = _table_ref(dest_schema, staging)
    created_dest = False
    dest_count_before = 0
    dest_pk = ""
    try:
        source_conn.autocommit = True
        dest_conn.autocommit = True
        with source_conn.cursor() as src_cur, dest_conn.cursor() as dst_cur:
            shape = source_table_shape(
                src_cur, source_schema, source_table, source_cols
            )
            pk_map = mapped_single_pk(list(shape.primary_key or []), pairs)
            if pk_map is None:
                raise FastPathUnavailable(
                    "incremental COPY requires exactly one mapped primary key"
                )
            _src_pk_table, dest_pk = pk_map
            from connectors.sql_identifiers import pg_regclass_literal

            dst_cur.execute(
                "SELECT to_regclass(%s)",
                (pg_regclass_literal(dest_schema or "public", dest_table),),
            )
            if dst_cur.fetchone()[0] is None:
                create_destination_like_source(
                    dst_cur, dest_schema, dest_table, pairs, shape
                )
                created_dest = True
            else:
                dst_cur.execute(f"SELECT COUNT(*) FROM {dest_ref}")  # nosec B608
                dest_count_before = int(dst_cur.fetchone()[0])
    finally:
        try:
            source_conn.close()
        except Exception:
            logger.debug("pg incremental source probe close skipped", exc_info=True)
        try:
            dest_conn.close()
        except Exception:
            logger.debug("pg incremental dest probe close skipped", exc_info=True)

    result = copy_between_postgres(
        source_cfg=source_cfg,
        source_schema=source_schema,
        source_table=source_table,
        dest_cfg=dest_cfg,
        dest_schema=dest_schema,
        dest_table=staging,
        pairs=pairs,
        replace_destination=True,
        source_where=source_where,
    )

    dest_conn = _connect(dest_cfg)
    try:
        dest_conn.autocommit = False
        with dest_conn.cursor() as dst_cur:
            from services.copy_fast_path import _pair_source_types, pg_lock_and_check_live_types

            pg_lock_and_check_live_types(
                dst_cur, dest_schema, dest_table, _pair_source_types(pairs, shape.types)
            )
            out = _apply_staging_to_pg(
                dst_cur,
                dest_ref=dest_ref,
                staging_ref=staging_ref,
                staging_name=staging,
                dest_table=dest_table,
                target_cols=target_cols,
                dest_pk=dest_pk,
                dest_cursor=dest_cursor,
                dest_pk_col=dest_pk_col,
                dest_count_before=dest_count_before,
            mode=mode,
                result=result,
                watermark=watermark,
            )
            dest_conn.commit()
            return out
    except Exception:
        dest_conn.rollback()
        try:
            dest_conn.autocommit = True
            with dest_conn.cursor() as dst_cur:
                dst_cur.execute(f"DROP TABLE IF EXISTS {staging_ref}")  # nosec B608
                if created_dest:
                    dst_cur.execute(f"DROP TABLE IF EXISTS {dest_ref}")  # nosec B608
        except Exception:
            logger.debug("pg incremental cleanup skipped", exc_info=True)
        raise
    finally:
        try:
            dest_conn.close()
        except Exception:
            logger.debug("pg incremental dest close skipped", exc_info=True)


def copy_mysql_to_postgres_incremental(
    *,
    source_cfg: dict[str, Any],
    source_table: str,
    dest_cfg: dict[str, Any],
    dest_schema: str,
    dest_table: str,
    pairs: list[tuple[str, str]],
    pg_ddls: list[str],
    sync_mode: str,
    cursor_column: str,
    watermark: str | None,
    pk_column: str = "",
) -> FastPathResult:
    """Filtered MySQL→PG COPY into staging, then append INSERT or upsert MERGE."""
    from services.copy_fast_path import _connect, _table_ref
    from services.copy_mysql_pg import (
        _mysql_connect,
        _mysql_table_pk_and_types,
        _pg_create_sql,
        copy_mysql_to_postgres,
    )
    from services.copy_pg_mysql import mapped_single_pk
    from services.copy_upsert import staging_table_name

    mode = (sync_mode or "").strip().lower()
    if mode not in COPY_INCREMENTAL_MODES:
        raise FastPathUnavailable(f"incremental COPY does not cover {sync_mode!r}")
    src_cursor, dest_cursor, _src_pk, dest_pk_col = _require_mapped_cursor(
        pairs, cursor_column, pk_column
    )
    source_cols = [p[0] for p in pairs]
    target_cols = [p[1] for p in pairs]
    source_where = _mysql_source_where(
        source_cfg, source_table, src_cursor, watermark, pk_column
    )

    source_conn = _mysql_connect(source_cfg)
    try:
        source_conn.autocommit = True
        with source_conn.cursor() as src_cur:
            pk_cols, _live = _mysql_table_pk_and_types(
                src_cur, source_table, source_cols
            )
        pk_map = mapped_single_pk(pk_cols, pairs)
        if pk_map is None:
            raise FastPathUnavailable(
                "incremental COPY requires exactly one mapped primary key"
            )
        _src_pk_table, dest_pk = pk_map
    finally:
        source_conn.close()

    dest_ref = _table_ref(dest_schema, dest_table)
    staging = staging_table_name(dest_table)
    staging_ref = _table_ref(dest_schema, staging)
    dest_conn = _connect(dest_cfg)
    created_dest = False
    dest_count_before = 0
    try:
        dest_conn.autocommit = True
        with dest_conn.cursor() as dst_cur:
            from connectors.sql_identifiers import pg_regclass_literal

            dst_cur.execute(
                "SELECT to_regclass(%s)",
                (pg_regclass_literal(dest_schema or "public", dest_table),),
            )
            if dst_cur.fetchone()[0] is None:
                dst_cur.execute(
                    _pg_create_sql(
                        dest_schema, dest_table, pairs, pg_ddls, create_key_for_mode(mode, dest_pk)
                    )
                )
                settle_fast_path_create_on(
                    dst_cur, dest_dialect="postgresql", dest_table=dest_table,
                    dest_schema=dest_schema,
                )
                created_dest = True
            else:
                dst_cur.execute(f"SELECT COUNT(*) FROM {dest_ref}")  # nosec B608
                dest_count_before = int(dst_cur.fetchone()[0])
    finally:
        try:
            dest_conn.close()
        except Exception:
            logger.debug("mysql→pg incremental dest probe close skipped", exc_info=True)

    result = copy_mysql_to_postgres(
        source_cfg=source_cfg,
        source_table=source_table,
        dest_cfg=dest_cfg,
        dest_schema=dest_schema,
        dest_table=staging,
        pairs=pairs,
        pg_ddls=pg_ddls,
        replace_destination=True,
        source_where=source_where,
    )

    dest_conn = _connect(dest_cfg)
    try:
        dest_conn.autocommit = False
        with dest_conn.cursor() as dst_cur:
            out = _apply_staging_to_pg(
                dst_cur,
                dest_ref=dest_ref,
                staging_ref=staging_ref,
                staging_name=staging,
                dest_table=dest_table,
                target_cols=target_cols,
                dest_pk=dest_pk,
                dest_cursor=dest_cursor,
                dest_pk_col=dest_pk_col,
                dest_count_before=dest_count_before,
            mode=mode,
                result=result,
                watermark=watermark,
            )
            dest_conn.commit()
            return out
    except Exception:
        dest_conn.rollback()
        try:
            dest_conn.autocommit = True
            with dest_conn.cursor() as dst_cur:
                dst_cur.execute(f"DROP TABLE IF EXISTS {staging_ref}")  # nosec B608
                if created_dest:
                    dst_cur.execute(f"DROP TABLE IF EXISTS {dest_ref}")  # nosec B608
        except Exception:
            logger.debug("mysql→pg incremental cleanup skipped", exc_info=True)
        raise
    finally:
        try:
            dest_conn.close()
        except Exception:
            logger.debug("mysql→pg incremental dest close skipped", exc_info=True)


def copy_mysql_to_mysql_incremental(
    *,
    source_cfg: dict[str, Any],
    source_table: str,
    dest_cfg: dict[str, Any],
    dest_table: str,
    pairs: list[tuple[str, str]],
    mysql_ddls: list[str],
    sync_mode: str,
    cursor_column: str,
    watermark: str | None,
    pk_column: str = "",
) -> FastPathResult:
    """Filtered MySQL→MySQL COPY into staging, then append INSERT or upsert MERGE."""
    from services.copy_mysql_mysql import copy_mysql_to_mysql
    from services.copy_mysql_pg import _mysql_connect, _mysql_table_pk_and_types
    from services.copy_pg_mysql import _mysql_create_sql, _mysql_ident, mapped_single_pk
    from services.copy_upsert import staging_table_name

    mode = (sync_mode or "").strip().lower()
    if mode not in COPY_INCREMENTAL_MODES:
        raise FastPathUnavailable(f"incremental COPY does not cover {sync_mode!r}")
    src_cursor, dest_cursor, _src_pk, dest_pk_col = _require_mapped_cursor(
        pairs, cursor_column, pk_column
    )
    source_cols = [p[0] for p in pairs]
    target_cols = [p[1] for p in pairs]
    source_where = _mysql_source_where(
        source_cfg, source_table, src_cursor, watermark, pk_column
    )

    source_conn = _mysql_connect(source_cfg)
    try:
        source_conn.autocommit = True
        with source_conn.cursor() as src_cur:
            pk_cols, _live = _mysql_table_pk_and_types(
                src_cur, source_table, source_cols
            )
        pk_map = mapped_single_pk(pk_cols, pairs)
        if pk_map is None:
            raise FastPathUnavailable(
                "incremental COPY requires exactly one mapped primary key"
            )
        _src_pk_table, dest_pk = pk_map
    finally:
        source_conn.close()

    dest_q = _mysql_ident(dest_table)
    staging = staging_table_name(dest_table)
    staging_q = _mysql_ident(staging)
    dest_conn = _mysql_connect(dest_cfg)
    created_dest = False
    dest_count_before = 0
    try:
        with dest_conn.cursor() as dst_cur:
            dst_cur.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = DATABASE() AND table_name = %s LIMIT 1",
                (dest_table,),
            )
            if dst_cur.fetchone() is None:
                dst_cur.execute(
                    _mysql_create_sql(dest_table, pairs, mysql_ddls, create_key_for_mode(mode, dest_pk))
                )
                settle_fast_path_create_on(
                    dst_cur, dest_dialect="mysql", dest_table=dest_table
                )
                dest_conn.commit()
                created_dest = True
            else:
                dst_cur.execute(f"SELECT COUNT(*) FROM {dest_q}")  # nosec B608
                dest_count_before = int(dst_cur.fetchone()[0])
    finally:
        try:
            dest_conn.close()
        except Exception:
            logger.debug("mysql incremental dest probe close skipped", exc_info=True)

    dest_conn = None
    try:
        result = copy_mysql_to_mysql(
            source_cfg=source_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=staging,
            pairs=pairs,
            mysql_ddls=mysql_ddls,
            replace_destination=True,
            source_where=source_where,
        )
        dest_conn = _mysql_connect(dest_cfg)
        with dest_conn.cursor() as dst_cur:
            out = _apply_staging_to_mysql(
                dst_cur,
                dest_q=dest_q,
                staging_q=staging_q,
                staging_name=staging,
                dest_table=dest_table,
                target_cols=target_cols,
                dest_pk=dest_pk,
                dest_cursor=dest_cursor,
                dest_pk_col=dest_pk_col,
                dest_count_before=dest_count_before,
            mode=mode,
                result=result,
                watermark=watermark,
                quote=_mysql_ident,
            )
            dest_conn.commit()
            return out
    except Exception:
        cleanup = dest_conn or _mysql_connect(dest_cfg)
        try:
            with cleanup.cursor() as dst_cur:
                dst_cur.execute(f"DROP TABLE IF EXISTS {staging_q}")  # nosec B608
                if created_dest:
                    dst_cur.execute(f"DROP TABLE IF EXISTS {dest_q}")  # nosec B608
            cleanup.commit()
        except Exception:
            logger.debug("mysql incremental cleanup skipped", exc_info=True)
        if cleanup is not dest_conn:
            try:
                cleanup.close()
            except Exception:
                logger.debug("mysql incremental cleanup close skipped", exc_info=True)
        raise
    finally:
        if dest_conn is not None:
            try:
                dest_conn.close()
            except Exception:
                logger.debug("mysql incremental dest close skipped", exc_info=True)


def copy_sqlite_to_sqlite_incremental(
    *,
    source_cfg: dict[str, Any],
    source_table: str,
    dest_cfg: dict[str, Any],
    dest_table: str,
    pairs: list[tuple[str, str]],
    sqlite_ddls: list[str],
    sync_mode: str,
    cursor_column: str,
    watermark: str | None,
    pk_column: str = "",
) -> FastPathResult:
    """Filtered SQLite INSERT SELECT into staging, then append or ON CONFLICT."""
    from services.copy_sqlite_sqlite import copy_sqlite_to_sqlite

    mode = (sync_mode or "").strip().lower()
    if mode not in COPY_INCREMENTAL_MODES:
        raise FastPathUnavailable(f"incremental COPY does not cover {sync_mode!r}")
    src_cursor, dest_cursor, _src_pk, dest_pk_col = _require_mapped_cursor(
        pairs, cursor_column, pk_column
    )
    target_cols = [p[1] for p in pairs]
    source_where = _sqlite_source_where(
        source_cfg, source_table, src_cursor, watermark, pk_column
    )
    dest_pk = _sqlite_mapped_dest_pk(source_cfg, source_table, pairs)

    _dest_q, staging, _staging_q = _sqlite_incremental_idents(dest_table)
    created_dest, dest_count_before = _prepare_sqlite_incremental_dest(
        dest_cfg, dest_table, pairs, sqlite_ddls, dest_pk, mode
    )
    result = copy_sqlite_to_sqlite(
        source_cfg=source_cfg,
        source_table=source_table,
        dest_cfg=dest_cfg,
        dest_table=staging,
        pairs=pairs,
        sqlite_ddls=sqlite_ddls,
        replace_destination=True,
        source_where=source_where,
    )
    return _finish_sqlite_incremental_staging(
        dest_cfg,
        dest_table=dest_table,
        dest_pk=dest_pk,
        dest_cursor=dest_cursor,
        dest_pk_col=dest_pk_col,
        dest_count_before=dest_count_before,
        target_cols=target_cols,
        mode=mode,
        result=result,
        created_dest=created_dest,
        watermark=watermark,
    )


def copy_postgres_to_sqlite_incremental(
    *,
    source_cfg: dict[str, Any],
    source_schema: str,
    source_table: str,
    dest_cfg: dict[str, Any],
    dest_table: str,
    pairs: list[tuple[str, str]],
    sqlite_ddls: list[str],
    sync_mode: str,
    cursor_column: str,
    watermark: str | None,
    pk_column: str = "",
) -> FastPathResult:
    """Filtered PG COPY text into SQLite staging, then append or ON CONFLICT."""
    from services.copy_fast_path import source_table_shape
    from services.copy_pg_mysql import mapped_single_pk, _pg_connect
    from services.copy_pg_sqlite import copy_postgres_to_sqlite

    mode = (sync_mode or "").strip().lower()
    if mode not in COPY_INCREMENTAL_MODES:
        raise FastPathUnavailable(f"incremental COPY does not cover {sync_mode!r}")
    src_cursor, dest_cursor, _src_pk, dest_pk_col = _require_mapped_cursor(
        pairs, cursor_column, pk_column
    )
    source_cols = [p[0] for p in pairs]
    target_cols = [p[1] for p in pairs]
    source_where = _source_where(
        source_cfg,
        source_schema or "public",
        source_table,
        src_cursor,
        watermark,
        pk_column,
    )

    source_conn = _pg_connect(source_cfg)
    try:
        source_conn.autocommit = True
        with source_conn.cursor() as src_cur:
            shape = source_table_shape(
                src_cur, source_schema or "public", source_table, source_cols
            )
        pk_map = mapped_single_pk(list(shape.primary_key or []), pairs)
        if pk_map is None:
            raise FastPathUnavailable(
                "incremental COPY requires exactly one mapped primary key"
            )
        _src_pk_table, dest_pk = pk_map
    finally:
        source_conn.close()

    _dest_q, staging, _staging_q = _sqlite_incremental_idents(dest_table)
    created_dest, dest_count_before = _prepare_sqlite_incremental_dest(
        dest_cfg, dest_table, pairs, sqlite_ddls, dest_pk, mode
    )
    result = copy_postgres_to_sqlite(
        source_cfg=source_cfg,
        source_schema=source_schema,
        source_table=source_table,
        dest_cfg=dest_cfg,
        dest_table=staging,
        pairs=pairs,
        sqlite_ddls=sqlite_ddls,
        replace_destination=True,
        source_where=source_where,
    )
    return _finish_sqlite_incremental_staging(
        dest_cfg,
        dest_table=dest_table,
        dest_pk=dest_pk,
        dest_cursor=dest_cursor,
        dest_pk_col=dest_pk_col,
        dest_count_before=dest_count_before,
        target_cols=target_cols,
        mode=mode,
        result=result,
        created_dest=created_dest,
        watermark=watermark,
    )


def copy_mysql_to_sqlite_incremental(
    *,
    source_cfg: dict[str, Any],
    source_table: str,
    dest_cfg: dict[str, Any],
    dest_table: str,
    pairs: list[tuple[str, str]],
    sqlite_ddls: list[str],
    sync_mode: str,
    cursor_column: str,
    watermark: str | None,
    pk_column: str = "",
) -> FastPathResult:
    """Filtered MySQL snapshot SELECT into SQLite staging, then append or ON CONFLICT."""
    from services.copy_mysql_pg import _mysql_connect, _mysql_table_pk_and_types
    from services.copy_mysql_sqlite import copy_mysql_to_sqlite
    from services.copy_pg_mysql import mapped_single_pk

    mode = (sync_mode or "").strip().lower()
    if mode not in COPY_INCREMENTAL_MODES:
        raise FastPathUnavailable(f"incremental COPY does not cover {sync_mode!r}")
    src_cursor, dest_cursor, _src_pk, dest_pk_col = _require_mapped_cursor(
        pairs, cursor_column, pk_column
    )
    source_cols = [p[0] for p in pairs]
    target_cols = [p[1] for p in pairs]
    source_where = _mysql_source_where(
        source_cfg, source_table, src_cursor, watermark, pk_column
    )

    source_conn = _mysql_connect(source_cfg)
    try:
        source_conn.autocommit = True
        with source_conn.cursor() as src_cur:
            pk_cols, _live = _mysql_table_pk_and_types(
                src_cur, source_table, source_cols
            )
        pk_map = mapped_single_pk(pk_cols, pairs)
        if pk_map is None:
            raise FastPathUnavailable(
                "incremental COPY requires exactly one mapped primary key"
            )
        _src_pk_table, dest_pk = pk_map
    finally:
        source_conn.close()

    _dest_q, staging, _staging_q = _sqlite_incremental_idents(dest_table)
    created_dest, dest_count_before = _prepare_sqlite_incremental_dest(
        dest_cfg, dest_table, pairs, sqlite_ddls, dest_pk, mode
    )
    result = copy_mysql_to_sqlite(
        source_cfg=source_cfg,
        source_table=source_table,
        dest_cfg=dest_cfg,
        dest_table=staging,
        pairs=pairs,
        sqlite_ddls=sqlite_ddls,
        replace_destination=True,
        source_where=source_where,
    )
    return _finish_sqlite_incremental_staging(
        dest_cfg,
        dest_table=dest_table,
        dest_pk=dest_pk,
        dest_cursor=dest_cursor,
        dest_pk_col=dest_pk_col,
        dest_count_before=dest_count_before,
        target_cols=target_cols,
        mode=mode,
        result=result,
        created_dest=created_dest,
        watermark=watermark,
    )


def copy_sqlite_to_postgres_incremental(
    *,
    source_cfg: dict[str, Any],
    source_table: str,
    dest_cfg: dict[str, Any],
    dest_schema: str,
    dest_table: str,
    pairs: list[tuple[str, str]],
    pg_ddls: list[str],
    sync_mode: str,
    cursor_column: str,
    watermark: str | None,
    pk_column: str = "",
) -> FastPathResult:
    """Filtered SQLite SELECT into PG staging COPY, then append or ON CONFLICT."""
    from services.copy_fast_path import _connect, _table_ref
    from services.copy_mysql_pg import _pg_create_sql
    from services.copy_sqlite_pg import copy_sqlite_to_postgres
    from services.copy_upsert import staging_table_name

    mode = (sync_mode or "").strip().lower()
    if mode not in COPY_INCREMENTAL_MODES:
        raise FastPathUnavailable(f"incremental COPY does not cover {sync_mode!r}")
    src_cursor, dest_cursor, _src_pk, dest_pk_col = _require_mapped_cursor(
        pairs, cursor_column, pk_column
    )
    target_cols = [p[1] for p in pairs]
    source_where = _sqlite_source_where(
        source_cfg, source_table, src_cursor, watermark, pk_column
    )
    dest_pk = _sqlite_mapped_dest_pk(source_cfg, source_table, pairs)

    dest_ref = _table_ref(dest_schema, dest_table)
    staging = staging_table_name(dest_table)
    staging_ref = _table_ref(dest_schema, staging)
    dest_conn = _connect(dest_cfg)
    created_dest = False
    dest_count_before = 0
    try:
        dest_conn.autocommit = True
        with dest_conn.cursor() as dst_cur:
            from connectors.sql_identifiers import pg_regclass_literal

            dst_cur.execute(
                "SELECT to_regclass(%s)",
                (pg_regclass_literal(dest_schema or "public", dest_table),),
            )
            if dst_cur.fetchone()[0] is None:
                dst_cur.execute(
                    _pg_create_sql(
                        dest_schema, dest_table, pairs, pg_ddls, create_key_for_mode(mode, dest_pk)
                    )
                )
                settle_fast_path_create_on(
                    dst_cur, dest_dialect="postgresql", dest_table=dest_table,
                    dest_schema=dest_schema,
                )
                created_dest = True
            else:
                dst_cur.execute(f"SELECT COUNT(*) FROM {dest_ref}")  # nosec B608
                dest_count_before = int(dst_cur.fetchone()[0])
    finally:
        try:
            dest_conn.close()
        except Exception:
            logger.debug("sqlite→pg incremental dest probe close skipped", exc_info=True)

    result = copy_sqlite_to_postgres(
        source_cfg=source_cfg,
        source_table=source_table,
        dest_cfg=dest_cfg,
        dest_schema=dest_schema,
        dest_table=staging,
        pairs=pairs,
        pg_ddls=pg_ddls,
        replace_destination=True,
        source_where=source_where,
    )

    dest_conn = _connect(dest_cfg)
    try:
        dest_conn.autocommit = False
        with dest_conn.cursor() as dst_cur:
            out = _apply_staging_to_pg(
                dst_cur,
                dest_ref=dest_ref,
                staging_ref=staging_ref,
                staging_name=staging,
                dest_table=dest_table,
                target_cols=target_cols,
                dest_pk=dest_pk,
                dest_cursor=dest_cursor,
                dest_pk_col=dest_pk_col,
                dest_count_before=dest_count_before,
            mode=mode,
                result=result,
                watermark=watermark,
            )
            dest_conn.commit()
            return out
    except Exception:
        dest_conn.rollback()
        try:
            dest_conn.autocommit = True
            with dest_conn.cursor() as dst_cur:
                dst_cur.execute(f"DROP TABLE IF EXISTS {staging_ref}")  # nosec B608
                if created_dest:
                    dst_cur.execute(f"DROP TABLE IF EXISTS {dest_ref}")  # nosec B608
        except Exception:
            logger.debug("sqlite→pg incremental cleanup skipped", exc_info=True)
        raise
    finally:
        try:
            dest_conn.close()
        except Exception:
            logger.debug("sqlite→pg incremental dest close skipped", exc_info=True)


def copy_sqlite_to_mysql_incremental(
    *,
    source_cfg: dict[str, Any],
    source_table: str,
    dest_cfg: dict[str, Any],
    dest_table: str,
    pairs: list[tuple[str, str]],
    mysql_ddls: list[str],
    sync_mode: str,
    cursor_column: str,
    watermark: str | None,
    pk_column: str = "",
) -> FastPathResult:
    """Filtered SQLite SELECT TSV into MySQL staging LOAD DATA, then append or upsert."""
    from services.copy_mysql_pg import _mysql_connect
    from services.copy_pg_mysql import _mysql_create_sql, _mysql_ident
    from services.copy_sqlite_mysql import copy_sqlite_to_mysql
    from services.copy_upsert import staging_table_name

    mode = (sync_mode or "").strip().lower()
    if mode not in COPY_INCREMENTAL_MODES:
        raise FastPathUnavailable(f"incremental COPY does not cover {sync_mode!r}")
    src_cursor, dest_cursor, _src_pk, dest_pk_col = _require_mapped_cursor(
        pairs, cursor_column, pk_column
    )
    target_cols = [p[1] for p in pairs]
    source_where = _sqlite_source_where(
        source_cfg, source_table, src_cursor, watermark, pk_column
    )
    dest_pk = _sqlite_mapped_dest_pk(source_cfg, source_table, pairs)

    dest_q = _mysql_ident(dest_table)
    staging = staging_table_name(dest_table)
    staging_q = _mysql_ident(staging)
    dest_conn = _mysql_connect(dest_cfg)
    created_dest = False
    dest_count_before = 0
    try:
        with dest_conn.cursor() as dst_cur:
            dst_cur.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = DATABASE() AND table_name = %s LIMIT 1",
                (dest_table,),
            )
            if dst_cur.fetchone() is None:
                dst_cur.execute(
                    _mysql_create_sql(dest_table, pairs, mysql_ddls, create_key_for_mode(mode, dest_pk))
                )
                settle_fast_path_create_on(
                    dst_cur, dest_dialect="mysql", dest_table=dest_table
                )
                dest_conn.commit()
                created_dest = True
            else:
                dst_cur.execute(f"SELECT COUNT(*) FROM {dest_q}")  # nosec B608
                dest_count_before = int(dst_cur.fetchone()[0])
    finally:
        try:
            dest_conn.close()
        except Exception:
            logger.debug("sqlite→mysql incremental dest probe close skipped", exc_info=True)

    dest_conn = None
    try:
        result = copy_sqlite_to_mysql(
            source_cfg=source_cfg,
            source_table=source_table,
            dest_cfg=dest_cfg,
            dest_table=staging,
            pairs=pairs,
            mysql_ddls=mysql_ddls,
            replace_destination=True,
            source_where=source_where,
        )
        dest_conn = _mysql_connect(dest_cfg)
        with dest_conn.cursor() as dst_cur:
            out = _apply_staging_to_mysql(
                dst_cur,
                dest_q=dest_q,
                staging_q=staging_q,
                staging_name=staging,
                dest_table=dest_table,
                target_cols=target_cols,
                dest_pk=dest_pk,
                dest_cursor=dest_cursor,
                dest_pk_col=dest_pk_col,
                dest_count_before=dest_count_before,
            mode=mode,
                result=result,
                watermark=watermark,
                quote=_mysql_ident,
            )
            dest_conn.commit()
            return out
    except Exception:
        cleanup = dest_conn or _mysql_connect(dest_cfg)
        try:
            with cleanup.cursor() as dst_cur:
                dst_cur.execute(f"DROP TABLE IF EXISTS {staging_q}")  # nosec B608
                if created_dest:
                    dst_cur.execute(f"DROP TABLE IF EXISTS {dest_q}")  # nosec B608
            cleanup.commit()
        except Exception:
            logger.debug("sqlite→mysql incremental cleanup skipped", exc_info=True)
        if cleanup is not dest_conn:
            try:
                cleanup.close()
            except Exception:
                logger.debug("sqlite→mysql incremental cleanup close skipped", exc_info=True)
        raise
    finally:
        if dest_conn is not None:
            try:
                dest_conn.close()
            except Exception:
                logger.debug("sqlite→mysql incremental dest close skipped", exc_info=True)
