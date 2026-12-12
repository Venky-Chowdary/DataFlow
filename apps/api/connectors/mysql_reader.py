"""MySQL table reader — batched extraction for DB→DB migration."""

from __future__ import annotations

import logging
import re
import sys
from pathlib import Path
from typing import Any

from connectors.base import ReadBatch
from connectors.mysql_conn import get_connection
from connectors.sql_identifiers import (
    quote_sql_identifier,
    quote_table_ref,
    require_safe_identifier,
)

logger = logging.getLogger(__name__)

_api_root = Path(__file__).resolve().parents[1]
if str(_api_root) not in sys.path:
    sys.path.insert(0, str(_api_root))

from services import reflection_cache
from services.json_polarity import is_json_catalog_type
from services.timezone_policy import (
    is_mysql_timestamp_data_type,
    mysql_timestamp_instant_wire,
)
from services.value_serializer import driver_cell_to_string


def _cell(value: Any, *, instant: bool = False) -> str:
    if instant:
        value = mysql_timestamp_instant_wire(value)
    return driver_cell_to_string(value)  # CDC-LIT-1


def _mysql_column_types(cur, table: str) -> list[tuple[str, str]]:
    """Ordered (name, data_type) from the session's own database."""
    cur.execute(
        "SELECT COLUMN_NAME, DATA_TYPE, NUMERIC_PRECISION FROM information_schema.COLUMNS "
        "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s "
        "ORDER BY ORDINAL_POSITION",
        (table,),
    )
    out: list[tuple[str, str]] = []
    for row in cur.fetchall():
        name, data_type = row[0], row[1]
        precision = row[2] if len(row) > 2 else None
        dtype = str(data_type or "").lower()
        if dtype == "bit":
            # The width decides the bitstring wire (``_mysql_select_list``).
            dtype = f"bit({int(precision or 1)})"
        out.append((str(name), dtype))
    return out


def _column_types(cur, table: str, *, identity: str = "") -> list[tuple[str, str]]:
    if identity:
        return reflection_cache.get_or_load_by_identity(
            identity,
            "",
            table,
            "column_data_types",
            lambda: _mysql_column_types(cur, table),
        )
    return _mysql_column_types(cur, table)


def _instant_set_from_types(types: list[tuple[str, str]]) -> frozenset[str]:
    return frozenset(
        name for name, data_type in types if is_mysql_timestamp_data_type(data_type)
    )


def _json_names_from_types(types: list[tuple[str, str]]) -> frozenset[str]:
    return frozenset(
        name for name, data_type in types if is_json_catalog_type(data_type)
    )


def _bit_widths_from_types(types: list[tuple[str, str]]) -> dict[str, int]:
    widths: dict[str, int] = {}
    for name, data_type in types:
        m = re.match(r"^bit\((\d+)\)$", data_type or "")
        if m:
            widths[name] = int(m.group(1))
    return widths


def _mysql_select_list(
    columns: list[str] | None, types: list[tuple[str, str]]
) -> str | None:
    """Project JSON as CHAR so the engine spelling (not a decoded tree) is the wire.

    TIME too: it is a signed interval (-838:59:59 .. 838:59:59) and MySQL's own
    text (``-01:02:03.000000`` for TIME(6)) is the exact value; the driver's
    ``timedelta`` re-rendered it without the declared fraction.
    """
    json_cols = _json_names_from_types(types) | frozenset(
        name for name, data_type in types if data_type == "time"
    )
    bit_widths = _bit_widths_from_types(types)
    if not json_cols and not bit_widths and not columns:
        return None
    names = list(columns) if columns else [name for name, _ in types]
    parts: list[str] = []
    for name in names:
        q = quote_sql_identifier(require_safe_identifier(name, preserve_case=True), "`")
        if name in bit_widths:
            # BIT(n) is a bit string, not opaque bytes: the driver's bytes
            # became base64 text no BOOLEAN / BIT(n) destination could bind
            # ("Invalid boolean: 'AQ=='"). MSB-first 0/1 digits, width kept.
            parts.append(
                f"CASE WHEN {q} IS NULL THEN NULL ELSE "
                f"LPAD(BIN({q} + 0), {bit_widths[name]}, '0') END AS {q}"
            )
        elif name in json_cols:
            parts.append(
                f"CASE WHEN {q} IS NULL THEN NULL ELSE "
                f"CAST({q} AS CHAR CHARACTER SET utf8mb4) END AS {q}"
            )
        else:
            parts.append(q)
    return ", ".join(parts)


def _wire_rows(fetched, headers: list[str], instant_cols: frozenset[str]) -> list[list[str]]:
    return [
        [
            _cell(v, instant=headers[i] in instant_cols) if i < len(headers) else _cell(v)
            for i, v in enumerate(row)
        ]
        for row in fetched
    ]


def _primary_key_columns(cur, table: str) -> list[str] | None:
    """Return the ordered list of PRIMARY KEY columns for ``table`` if one exists.

    Scoped to the session's own database. Without that predicate a table name
    that also exists in another schema on the same server returns both primary
    keys interleaved by ordinal position, which yields a bogus ORDER BY — and a
    non-deterministic ORDER BY is how LIMIT/OFFSET pagination silently drops
    and duplicates rows between chunks.
    """
    try:
        cur.execute(
            "SELECT COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE "
            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s "
            "AND CONSTRAINT_NAME = 'PRIMARY' "
            "ORDER BY ORDINAL_POSITION",
            (table,),
        )
        rows = cur.fetchall()
        if rows:
            return [r[0] for r in rows]
    except Exception as exc:
        logger.warning("Exception suppressed: %s", exc, exc_info=exc)
    return None


def _order_by_columns(
    cur, table: str, columns: list[str] | None, identity: str = ""
) -> list[str]:
    """Columns a stable page/scan orders by: the primary key, else the first column.

    The primary key lookup is cached per table: a chunked read calls this once
    per chunk and a table's key does not change underneath a running transfer.
    """
    if identity:
        pk = reflection_cache.get_or_load_by_identity(
            identity, "", table, "pk_columns", lambda: _primary_key_columns(cur, table)
        )
    else:
        pk = _primary_key_columns(cur, table)
    if pk:
        return list(pk)
    if columns:
        return [columns[0]]
    return []


def _order_by_sql(order_cols: list[str]) -> str:
    if not order_cols:
        return "1"
    return ", ".join(
        quote_sql_identifier(require_safe_identifier(c, preserve_case=True), "`")
        for c in order_cols
    )


def _order_by_clause(cur, table: str, columns: list[str] | None, identity: str = "") -> str:
    """Build a deterministic ORDER BY clause for stable pagination.

    Uses the primary key when available; otherwise falls back to the first column
    so LIMIT/OFFSET batches are reproducible and do not drop or duplicate rows.
    """
    return _order_by_sql(_order_by_columns(cur, table, columns, identity=identity))


def read_table_batch(
    *,
    host: str,
    port: int,
    database: str,
    username: str,
    password: str,
    schema: str,
    connection_string: str,
    ssl: bool,
    table: str,
    columns: list[str] | None = None,
    offset: int = 0,
    limit: int = 500,
    known_total_rows: int | None = None,
    conn: Any | None = None,
) -> ReadBatch:
    from connectors.sql_identifiers import split_qualified_table

    _schema, table = split_qualified_table(table, schema)
    del schema, _schema
    table_ref = quote_table_ref(table, dialect="mysql")
    safe_table = require_safe_identifier(table, preserve_case=True)
    close_conn = conn is None
    if conn is None:
        conn = get_connection(
            host=host,
            port=port,
            database=database,
            username=username,
            password=password,
            connection_string=connection_string,
            ssl=ssl,
            purpose="read",
        )
    try:
        with conn.cursor() as cur:
            if known_total_rows is not None:
                total = known_total_rows
            else:
                cur.execute(f"SELECT COUNT(*) FROM {table_ref}")  # nosec B608
                total = int(cur.fetchone()[0])
            identity = reflection_cache.dsn_identity(
                driver="mysql",
                host=host,
                port=port,
                database=database,
                username=username,
                connection_string=connection_string,
            )
            order_by = _order_by_clause(
                cur,
                safe_table,
                columns,
                identity=identity,
            )
            types = _column_types(cur, safe_table, identity=identity)
            col_list = _mysql_select_list(columns, types)
            if col_list is None:
                query = f"SELECT * FROM {table_ref} ORDER BY {order_by} LIMIT %s OFFSET %s"  # nosec B608
            else:
                query = f"SELECT {col_list} FROM {table_ref} ORDER BY {order_by} LIMIT %s OFFSET %s"  # nosec B608
            cur.execute(query, (limit, offset))
            fetched = cur.fetchall()
            headers = [desc[0] for desc in cur.description] if cur.description else (columns or [])
            instant_cols = _instant_set_from_types(types)
            rows = _wire_rows(fetched, headers, instant_cols)
            return ReadBatch(headers=headers, rows=rows, offset=offset, total_rows=total)
    finally:
        if close_conn:
            conn.close()


def read_table_scan_batch(
    *,
    host: str,
    port: int,
    database: str,
    username: str,
    password: str,
    schema: str,
    connection_string: str,
    ssl: bool,
    table: str,
    columns: list[str] | None = None,
    offset: int = 0,
    limit: int = 500,
    known_total_rows: int | None = None,
    scan_state: dict[str, Any],
    conn: Any | None = None,
    filter_column: str = "",
    filter_after: str | None = None,
    order_columns: list[str] | None = None,
) -> ReadBatch:
    """Page one ``SELECT … ORDER BY`` with ``fetchmany`` — no OFFSET, one login.

    ``filter_column`` / ``filter_after`` bound the scan to ``cursor > watermark``
    (COUNT and SELECT alike) and order it by the cursor first — the incremental
    read for a table with no unique tie-break to seek on.
    ``order_columns`` overrides the catalog-derived ordering when a caller must
    resume against a particular key.
    """
    from connectors.sql_snapshot_scan import (
        close_table_scan,
        publish_scan_order,
        scan_filter_value,
    )
    from connectors.sql_identifiers import split_qualified_table

    _schema, table = split_qualified_table(table, schema)
    del schema, _schema
    filter_value = scan_filter_value(filter_column, filter_after)
    where_sql = ""
    params: tuple[Any, ...] = ()
    filter_q = ""
    if filter_value is not None:
        filter_q = quote_sql_identifier(
            require_safe_identifier(filter_column, preserve_case=True), "`"
        )
        where_sql = f" WHERE {filter_q} >= %s"
        params = (filter_value,)
    if not scan_state.get("started"):
        table_ref = quote_table_ref(table, dialect="mysql")
        safe_table = require_safe_identifier(table, preserve_case=True)
        close_conn = conn is None
        if conn is None:
            conn = get_connection(
                host=host,
                port=port,
                database=database,
                username=username,
                password=password,
                connection_string=connection_string,
                ssl=ssl,
                purpose="read",
            )
        cur = conn.cursor()
        try:
            if known_total_rows is not None:
                total = known_total_rows
            else:
                cur.execute(f"SELECT COUNT(*) FROM {table_ref}{where_sql}", params)  # nosec B608
                total = int(cur.fetchone()[0])
            identity = reflection_cache.dsn_identity(
                driver="mysql",
                host=host,
                port=port,
                database=database,
                username=username,
                connection_string=connection_string,
            )
            order_cols = (
                list(order_columns)
                if order_columns is not None
                else _order_by_columns(cur, safe_table, columns, identity=identity)
            )
            if order_columns is not None and not order_cols:
                raise ValueError("MySQL snapshot scan requires at least one ordering column")
            order_by = _order_by_sql(order_cols)
            if filter_q:
                order_by = f"{filter_q}, {order_by}"
                order_cols = [filter_column] + order_cols
            types = _column_types(cur, safe_table, identity=identity)
            col_list = _mysql_select_list(columns, types)
            if col_list is None:
                cur.execute(
                    f"SELECT * FROM {table_ref}{where_sql} ORDER BY {order_by}",  # nosec B608
                    params,
                )
            else:
                cur.execute(
                    f"SELECT {col_list} FROM {table_ref}{where_sql} ORDER BY {order_by}",  # nosec B608
                    params,
                )
            headers = [desc[0] for desc in cur.description] if cur.description else (columns or [])
        except Exception:
            try:
                cur.close()
            except Exception:
                pass
            try:
                if close_conn:
                    conn.close()
            except Exception:
                pass
            raise
        scan_state.update(
            started=True,
            conn=conn if close_conn else None,
            cur=cur,
            headers=headers,
            total=total,
            types=types,
        )
        publish_scan_order(scan_state, order_cols)
    cur = scan_state["cur"]
    raw = cur.fetchmany(max(1, int(limit)))
    headers = list(scan_state.get("headers") or [])
    total = scan_state.get("total")
    if not raw:
        close_table_scan(scan_state)
        return ReadBatch(headers=headers, rows=[], offset=offset, total_rows=total)
    types = list(scan_state.get("types") or [])
    instant_cols = _instant_set_from_types(types)
    rows = _wire_rows(raw, headers, instant_cols)
    return ReadBatch(headers=headers, rows=rows, offset=offset, total_rows=total)


def read_table_cursor_batch(
    *,
    host: str,
    port: int,
    database: str,
    username: str,
    password: str,
    schema: str,
    connection_string: str,
    ssl: bool,
    table: str,
    cursor_column: str,
    cursor_after: str | None = None,
    columns: list[str] | None = None,
    limit: int = 500,
    cursor_primary_key: str | None = None,
    cursor_inclusive: bool = False,
    conn: Any | None = None,
) -> ReadBatch:
    """Read rows where cursor_column > watermark — for incremental sync.

    Optional ``cursor_primary_key`` enables lexicographic ``(cursor, pk)`` so
    timestamp ties are not skipped forever. Optional ``conn`` reuses a locked
    CDC snapshot session (LOCK TABLES is connection-scoped).
    """
    from connectors.sql_identifiers import split_qualified_table
    from services.keyset_pagination import present_cursor_bookmark, split_cursor_bookmark

    _schema, table = split_qualified_table(table, schema)
    del schema, _schema
    table_ref = quote_table_ref(table, dialect="mysql")
    cursor_q = quote_sql_identifier(require_safe_identifier(cursor_column, preserve_case=True), "`")
    close_conn = conn is None
    if conn is None:
        conn = get_connection(
            host=host,
            port=port,
            database=database,
            username=username,
            password=password,
            connection_string=connection_string,
            ssl=ssl,
            purpose="read",
        )
    try:
        with conn.cursor() as cur:
            identity = reflection_cache.dsn_identity(
                driver="mysql",
                host=host,
                port=port,
                database=database,
                username=username,
                connection_string=connection_string,
            )
            types = _column_types(
                cur, require_safe_identifier(table, preserve_case=True), identity=identity
            )
            col_list = _mysql_select_list(columns, types)
            if col_list is None:
                base = f"SELECT * FROM {table_ref}"  # nosec B608
            else:
                base = f"SELECT {col_list} FROM {table_ref}"  # nosec B608
            pk = (cursor_primary_key or "").strip()
            pk_q = (
                quote_sql_identifier(require_safe_identifier(pk, preserve_case=True), "`")
                if pk and pk != cursor_column
                else ""
            )
            bookmark = present_cursor_bookmark(cursor_after)
            if bookmark is not None:
                if cursor_inclusive:
                    # D60/D98 — run-seed watermark: re-read the whole tie group
                    # (cursor >= watermark); page edges still seek with > below.
                    cur_val, _ = split_cursor_bookmark(bookmark, has_tiebreak=True)
                    if pk_q:
                        query = (
                            f"{base} WHERE {cursor_q} >= %s "
                            f"ORDER BY {cursor_q}, {pk_q} LIMIT %s"
                        )
                    else:
                        query = (
                            f"{base} WHERE {cursor_q} >= %s "
                            f"ORDER BY {cursor_q} LIMIT %s"
                        )
                    cur.execute(query, (cur_val, limit))
                elif pk_q:
                    cur_val, pk_val = split_cursor_bookmark(
                        bookmark, has_tiebreak=True
                    )
                    if pk_val == "":
                        # Cursor-only watermark with a tie-break: seek on the
                        # cursor, order on both for a deterministic page edge.
                        query = (
                            f"{base} WHERE {cursor_q} > %s "
                            f"ORDER BY {cursor_q}, {pk_q} LIMIT %s"
                        )
                        cur.execute(query, (cur_val, limit))
                    else:
                        query = (
                            f"{base} WHERE ({cursor_q}, {pk_q}) > (%s, %s) "
                            f"ORDER BY {cursor_q}, {pk_q} LIMIT %s"
                        )
                        cur.execute(query, (cur_val, pk_val, limit))
                else:
                    query = f"{base} WHERE {cursor_q} > %s ORDER BY {cursor_q} LIMIT %s"
                    cur_val, _ = split_cursor_bookmark(bookmark, has_tiebreak=False)
                    cur.execute(query, (cur_val, limit))
            else:
                if pk_q:
                    query = f"{base} ORDER BY {cursor_q}, {pk_q} LIMIT %s"
                else:
                    query = f"{base} ORDER BY {cursor_q} LIMIT %s"
                cur.execute(query, (limit,))
            fetched = cur.fetchall()
            headers = [desc[0] for desc in cur.description] if cur.description else (columns or [])
            instant_cols = _instant_set_from_types(types)
            rows = _wire_rows(fetched, headers, instant_cols)
            # Keyset pages are not a cardinality bound — page length must never
            # trip stream early-stop (fetch_offset >= total_rows).
            return ReadBatch(headers=headers, rows=rows, offset=0, total_rows=None)
    finally:
        if close_conn:
            conn.close()
