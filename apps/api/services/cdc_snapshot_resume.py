"""CDC initial-snapshot resume — Debezium-class PK seek (not OFFSET).

Fresh dumps keep one SELECT + fetchmany. A crash mid-dump must not restart
from row 0 (duplicates + skipped tail under concurrent writes) and must not
page with ``OFFSET`` / ``ROW_NUMBER`` (O(n²), insert/delete drift).

Resume classification is shared so MySQL binlog, SQL Server CT/native, Oracle
flashback, and PostgreSQL logical decoding cannot disagree:

* ``last_pk`` present → lexicographic keyset successor (F2 SSOT)
* else legacy ``offset > 0`` → OFFSET / ROW_NUMBER (old tokens only)
* else → held cursor scan

Streaming watermarks (binlog file/pos/GTID, LSN, SCN, CT version) stay on the
token. ``last_pk`` is snapshot progress only and is cleared on streaming handoff.
"""

from __future__ import annotations

from typing import Any, Literal, Sequence

from services.keyset_pagination import (
    keyset_successor_predicate,
    max_keyset_bookmark,
)

SnapshotResumeMode = Literal["keyset", "offset", "scan"]


def classify_snapshot_resume(*, last_pk: str = "", offset: int = 0) -> SnapshotResumeMode:
    """Pick the snapshot page algorithm from the persisted resume token."""
    if last_pk is not None and str(last_pk) != "":
        return "keyset"
    if int(offset or 0) > 0:
        return "offset"
    return "scan"


def resolve_pk_headers(headers: Sequence[str], pk_columns: Sequence[str]) -> list[str]:
    """Map declared PK names onto result headers (Oracle-style case fold)."""
    lower = {str(h).lower(): h for h in headers}
    resolved: list[str] = []
    for pk in pk_columns:
        hit = lower.get(str(pk).lower())
        if hit is None:
            return []
        resolved.append(hit)
    return resolved


def last_pk_from_records(
    records: list[dict[str, Any]],
    pk_columns: Sequence[str],
) -> str:
    """Column-order page maximum — never last-row or text-max (``99`` < ``200``)."""
    if not records or not pk_columns:
        return ""
    headers = [str(h) for h in records[0].keys()]
    resolved = resolve_pk_headers(headers, pk_columns)
    if not resolved:
        return ""
    rows = [[rec.get(h) for h in headers] for rec in records]
    return max_keyset_bookmark(rows, headers, resolved) or ""


def last_pk_from_ordered_records(
    records: list[dict[str, Any]],
    pk_columns: Sequence[str],
) -> str:
    """Use the source-ordered page boundary without guessing the key's type."""
    if not records:
        return ""
    from services.cdc_snapshot_window import _pk_value

    key = _pk_value(records[-1], pk_columns)
    if key is None or key == "":
        raise ValueError("CDC snapshot page has no usable primary-key boundary")
    return key


def quoted_pk_columns(pk_columns: Sequence[str], quote_char: str) -> list[str]:
    """Quote declared PK columns for a keyset predicate / ORDER BY.

    A source PK name is data the customer controls. Sanitizing it to underscores
    (``id" --`` → ``id___``) built an ``ORDER BY`` against a column that does not
    exist, and — worse for a hostile name carrying the dialect's own closing
    quote — could terminate the identifier early. The real object name is kept
    verbatim (``allow_raw=True`` still refuses ``;``/NUL/newline) and made safe
    by doubling the closing quote in :func:`quote_sql_identifier`, never by
    rewriting it.
    """
    from connectors.sql_identifiers import quote_sql_identifier, require_safe_identifier

    return [
        quote_sql_identifier(
            require_safe_identifier(str(c), allow_raw=True, max_len=128), quote_char
        )
        for c in pk_columns
        if str(c).strip()
    ]


def _oracle_named_binds(
    where: str, params: list[Any], extra: dict[str, Any] | None = None
) -> tuple[str, dict[str, Any]]:
    named: dict[str, Any] = {}
    pieces: list[str] = []
    parts = where.split("%s")
    for i, part in enumerate(parts):
        pieces.append(part)
        if i < len(params):
            key = f"k{i}"
            named[key] = params[i]
            pieces.append(f":{key}")
    named.update(extra or {})
    return "".join(pieces), named


def snapshot_keyset_sql(
    *,
    table_ref: str,
    quoted_pk_columns: Sequence[str],
    last_pk: str,
    limit: int,
    dialect: str,
    select_list: str = "*",
    filter_sql: str = "",
    filter_params: Sequence[Any] | None = None,
) -> tuple[str, list[Any] | dict[str, Any]]:
    """``(sql, params)`` for one PK-seek snapshot page.

    Identifiers must already be quoted. ``last_pk`` and ``limit`` are binds
    (except SQL Server ``TOP (n)`` / Oracle ``ROWNUM``, which take ``int(limit)``).
    An empty ``last_pk`` reads the first page. ``filter_sql`` (``%s`` binds, from
    :func:`services.cdc_snapshot_filter.compile_snapshot_filter_sql`) is ANDed in.
    """
    cols = list(quoted_pk_columns)
    if not cols:
        raise ValueError("snapshot keyset SQL requires quoted primary-key columns")
    n = max(1, int(limit))
    order_sql = ", ".join(cols)
    dialect = (dialect or "").strip().lower()
    clauses: list[str] = []
    params: list[Any] = []
    if last_pk:
        keyset, keyset_params = keyset_successor_predicate(cols, last_pk, placeholder="%s")
        clauses.append(f"({keyset})")
        params.extend(keyset_params)
    if filter_sql:
        clauses.append(f"({filter_sql})")
        params.extend(filter_params or [])
    where = " AND ".join(clauses)
    if dialect == "oracle":
        where_sql, binds = _oracle_named_binds(where, params, extra={"lim": n})
        where_clause = f" WHERE {where_sql}" if where_sql else ""
        sql = (
            f"SELECT * FROM ("  # nosec B608
            f"SELECT {select_list} FROM {table_ref}{where_clause} "
            f"ORDER BY {order_sql}"
            f") WHERE ROWNUM <= :lim"
        )
        return sql, binds
    where_clause = f" WHERE {where}" if where else ""
    if dialect in {"sqlserver", "mssql"}:
        sql = (
            f"SELECT TOP ({n}) {select_list} FROM {table_ref}"  # nosec B608
            f"{where_clause} ORDER BY {order_sql}"
        )
        return sql, params
    sql = (
        f"SELECT {select_list} FROM {table_ref}{where_clause} "  # nosec B608
        f"ORDER BY {order_sql} LIMIT %s"
    )
    return sql, [*params, n]


def streaming_handoff_fields(token: dict[str, Any] | None) -> dict[str, Any]:
    """Copy stream watermarks off a mid-snapshot token. Never invent a new tip."""
    if not isinstance(token, dict):
        return {}
    out: dict[str, Any] = {}
    for key in ("file", "pos", "gtid", "lsn", "seqval", "capture_instance", "scn", "version"):
        if token.get(key) not in (None, ""):
            out[key] = token[key]
    return out
