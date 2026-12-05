"""Was a landed row kept by the declared filter when it was written? (round 12, finding 6)

A row on the destination that the source's re-read under the declared filter
no longer keeps is explained as "left the filter after the write" only on
positive evidence (round 11): every filter cell is carried, one of them
changed at the source, and the destination's own copy passes the filter. That
last check ran the writer's own Python evaluator. A writer that misjudged the
filter (a leak) and a source cell that also changed afterwards then explained
each other: the leaked copy "passed" by the very evaluator that leaked it.

The written copy is now judged by the source database itself where the
declared filter has a source WHERE (:func:`proof_source_reader.source_where`):
on PostgreSQL each filter cell of the copy is cast to its column's declared
type (a domain to its base type, so a NOT NULL or CHECK domain elsewhere in
the table, or on the filter column itself, is never evaluated) and the same
compiled predicate runs over them (round 13: typing the whole row built every
other column as NULL and a NOT NULL domain anywhere in the table raised).
Where the source takes no WHERE, or is not PostgreSQL (Redshift has no
PostgreSQL row constructors and no engine here to prove a cast path on), the
writer's evaluator is still the only judge; the callable says so
(``by = "writer_evaluator"``) and the verdict names that assumption.

A judge that raised (as opposed to answering False) is counted on
:attr:`KeptWhenWritten.raised`: the source could not judge the written copy,
so the row is neither explained nor a leak — the ladder reports it unproven.

Round 14: the judge's own session runs in UTC, and a zone-less cell of a
``timestamptz`` column is given ``+00:00``. The writer stores an instant as UTC
on a destination without zones and the typed filter reads a zone-less bound as
UTC, so a source role set to another zone (``Asia/Tokyo``) shifted every such
cell by its offset: east of UTC a legitimate drift failed as a leak, west of it
a real leak could be excused. An array cell is passed as the column's own
array literal (``{1,2}``), and a JSON or binary cell as its own text, never as
Python's ``repr`` of it, which the column's input function refuses.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

_PG = {"postgresql", "postgres"}


class KeptWhenWritten:
    """``kept(dest_row) -> bool | None`` (None: cannot tell, never an explanation).

    ``raised`` counts the rows the judge could not answer at all (an error,
    not a False): those are unproven, never a writer leak.
    """

    def __init__(self, judge: Callable[[dict[str, Any]], bool | None], by: str, close: Callable[[], None] | None = None):
        self._judge, self.by, self._close = judge, by, close
        self.raised = 0
        self.error = ""

    def __call__(self, row: dict[str, Any]) -> bool | None:
        try:
            return self._judge(row)
        except Exception as exc:  # noqa: BLE001 - cannot tell is never an explanation
            self.raised += 1
            self.error = self.error or type(exc).__name__
            logging.getLogger(__name__).info("the source could not judge a written copy: %s", type(exc).__name__)
            return None

    def close(self) -> None:
        if self._close is not None:
            self._close()
            self._close = None


def kept_when_written(
    dest_summary: dict[str, Any], fpairs: list[tuple[str, str]], engine: str,
    source: tuple[str, dict[str, Any], str] | None = None,
) -> KeptWhenWritten | None:
    """The judge of a written copy; ``source`` is ``(type, config, table)`` of the source when known."""
    if not fpairs:
        return None
    sql_judge = _source_sql_judge(dest_summary, fpairs, source) if source else None
    if sql_judge is not None:
        return sql_judge
    from .filtered_reread_account import _get
    from .proof_source_reader import apply_declared_source_filter

    def python(row: dict[str, Any]) -> bool | None:
        return bool(apply_declared_source_filter([{s: _get(row, t) for s, t in fpairs}], dest_summary, engine=engine))

    return KeptWhenWritten(python, "writer_evaluator")


def _source_sql_judge(
    dest_summary: dict[str, Any], fpairs: list[tuple[str, str]], source: tuple[str, dict[str, Any], str],
) -> KeptWhenWritten | None:
    src_type, cfg, table = source
    if str(src_type or "").strip().lower() not in _PG or not table or not isinstance(cfg, dict):
        return None
    from .proof_source_reader import source_where

    where = source_where(dest_summary, src_type)
    if where is None:
        return None
    from psycopg2 import sql

    from .filtered_reread_account import _get

    schema = str(cfg.get("schema") or "public")
    columns = list(dict.fromkeys(s for s, _ in fpairs))
    held: dict[str, Any] = {}

    def conn() -> Any:
        if "conn" not in held:
            from connectors.postgresql_conn import get_connection

            held["conn"] = get_connection(
                host=str(cfg.get("host") or ""), port=int(cfg.get("port") or 5432),
                database=str(cfg.get("database") or ""), username=str(cfg.get("username") or ""),
                password=str(cfg.get("password") or ""), connection_string=str(cfg.get("connection_string") or ""),
                ssl=bool(cfg.get("ssl", False)),
            )
            held["conn"].autocommit = True
            with held["conn"].cursor() as cur:
                # Zone-less instants are UTC to the writer and the typed filter:
                # never to whatever zone the source role or server sets.
                cur.execute("SET TIME ZONE 'UTC'")
        return held["conn"]

    def statement() -> Any:
        if "stmt" not in held:
            types = held["types"] = _filter_column_types(conn(), schema, table, columns)
            cells = sql.SQL(", ").join(
                sql.SQL("CAST(%s AS {}) AS {}").format(sql.SQL(types[c]), sql.Identifier(c)) for c in columns
            )
            held["stmt"] = sql.SQL("SELECT 1 FROM (SELECT {}) AS _df_kept WHERE ").format(cells) + sql.SQL(where[0])
        return held["stmt"]

    def judge(row: dict[str, Any]) -> bool | None:
        by_source = {s: _get(row, t) for s, t in fpairs}
        stmt = statement()
        params = [_cell(by_source.get(c), held["types"][c]) for c in columns]
        with conn().cursor() as cur:
            cur.execute(stmt, (*params, *where[1]))
            return cur.fetchone() is not None

    def close() -> None:
        c = held.pop("conn", None)
        if c is not None:
            try:
                c.close()
            except Exception:  # noqa: BLE001 - closing a read-only probe connection
                logging.getLogger(__name__).debug("kept-when-written probe close failed", exc_info=True)

    return KeptWhenWritten(judge, "source_sql", close)


#: Each filter column's declared type, a domain resolved to its base type (and
#: that base's type modifier), so the cast never evaluates a domain constraint.
_COLUMN_TYPES = """
WITH RECURSIVE t(attname, typ, typmod, depth) AS (
    SELECT a.attname, a.atttypid, a.atttypmod, 0
    FROM pg_catalog.pg_attribute a
    WHERE a.attrelid = to_regclass(quote_ident(%s) || '.' || quote_ident(%s))
      AND a.attnum > 0 AND NOT a.attisdropped AND a.attname = ANY(%s)
    UNION ALL
    SELECT t.attname, y.typbasetype, y.typtypmod, t.depth + 1
    FROM t JOIN pg_catalog.pg_type y ON y.oid = t.typ
    WHERE y.typtype = 'd'
)
SELECT DISTINCT ON (attname) attname, pg_catalog.format_type(typ, NULLIF(typmod, -1))
FROM t ORDER BY attname, depth DESC
"""


def _filter_column_types(conn: Any, schema: str, table: str, columns: list[str]) -> dict[str, str]:
    """``{column: SQL type}`` from the source catalog; raises when a column is not there."""
    names = [(schema, table)]
    if "." in table:  # a table named with its schema
        names.append(tuple(table.split(".", 1)))  # type: ignore[arg-type]
    found: dict[str, str] = {}
    with conn.cursor() as cur:
        for sch, tbl in names:
            cur.execute(_COLUMN_TYPES, (sch, tbl, columns))
            found = {str(n): str(t) for n, t in cur.fetchall()}
            if found:
                break
    missing = [c for c in columns if c not in found]
    if missing:
        raise LookupError("filter column not in the source catalog")
    return found


def _cell(value: Any, sql_type: str = "") -> Any:
    """A destination cell as the text the source column's own input function reads."""
    from services.value_serializer import is_reader_null_cell

    if value is None or is_reader_null_cell(value):
        return None
    if sql_type.endswith("[]"):
        return _array_cell(value, sql_type[:-2])
    if isinstance(value, bool):
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        from psycopg2 import Binary

        return Binary(bytes(value))
    return _text(value, sql_type)


def _text(value: Any, sql_type: str) -> Any:
    """One scalar cell's text; a zone-less instant of a zoned column is UTC."""
    from services.value_serializer import unescape_wire_text

    if isinstance(value, str):
        value = unescape_wire_text(value)
    zoned = sql_type.startswith("timestamp") and sql_type.endswith("with time zone")
    if zoned and isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.strip())
        except ValueError:
            return value  # not ISO: the UTC session reads it
        return value if parsed.tzinfo is not None else parsed.replace(tzinfo=timezone.utc).isoformat()
    if zoned and isinstance(value, datetime) and value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc).isoformat()
    if isinstance(value, str):
        return value
    if isinstance(value, (dict, list, tuple)):
        import json

        return json.dumps(value, default=str)  # a json / jsonb cell
    if isinstance(value, timedelta):
        return f"{value.total_seconds()} seconds"
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)


def _array_cell(value: Any, element_type: str) -> Any:
    """An array cell as the array's own literal: a list, its JSON text, or the literal itself."""
    if isinstance(value, str):
        text = value.strip()
        if not text.startswith("["):
            return value  # already ``{...}``: the array input function reads it
        import json

        try:
            value = json.loads(text)
        except ValueError:
            return value
    if not isinstance(value, (list, tuple)):
        return value
    return _array_literal(value, element_type)


def _array_literal(items: Any, element_type: str) -> str:
    parts = []
    for item in items:
        if isinstance(item, (list, tuple)):
            parts.append(_array_literal(item, element_type))
        elif item is None:
            parts.append("NULL")
        else:
            text = ("t" if item else "f") if isinstance(item, bool) else str(_text(item, element_type))
            parts.append('"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"')
    return "{" + ",".join(parts) + "}"
