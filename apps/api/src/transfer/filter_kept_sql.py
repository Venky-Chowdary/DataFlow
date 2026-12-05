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
PostgreSQL types the copy's cells exactly as the source table declares them
(``json_populate_record(NULL::<table>, ...)``) and runs the same compiled
predicate over them. Where the source takes no WHERE, the writer's evaluator
is still the only judge; the callable says so (``by = "writer_evaluator"``)
and the verdict names that assumption.
"""

from __future__ import annotations

import json
import logging
from typing import Any, Callable

_PG = {"postgresql", "postgres", "redshift"}


class KeptWhenWritten:
    """``kept(dest_row) -> bool | None`` (None: cannot tell, never an explanation)."""

    def __init__(self, judge: Callable[[dict[str, Any]], bool | None], by: str, close: Callable[[], None] | None = None):
        self._judge, self.by, self._close = judge, by, close

    def __call__(self, row: dict[str, Any]) -> bool | None:
        try:
            return self._judge(row)
        except Exception:  # noqa: BLE001 - cannot tell is never an explanation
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
    stmt = sql.SQL("SELECT 1 FROM json_populate_record(NULL::{}.{}, %s::json) AS _df_kept WHERE ").format(
        sql.Identifier(schema), sql.Identifier(table)
    ) + sql.SQL(where[0])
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
        return held["conn"]

    def judge(row: dict[str, Any]) -> bool | None:
        cells = {s: _json_cell(_get(row, t)) for s, t in fpairs}
        with conn().cursor() as cur:
            cur.execute(stmt, (json.dumps(cells), *where[1]))
            return cur.fetchone() is not None

    def close() -> None:
        c = held.pop("conn", None)
        if c is not None:
            try:
                c.close()
            except Exception:  # noqa: BLE001 - closing a read-only probe connection
                logging.getLogger(__name__).debug("kept-when-written probe close failed", exc_info=True)

    return KeptWhenWritten(judge, "source_sql", close)


def _json_cell(value: Any) -> Any:
    """A destination cell as the JSON text the source's own input function reads."""
    from services.value_serializer import is_reader_null_cell, unescape_wire_text

    if value is None or is_reader_null_cell(value):
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return unescape_wire_text(value)
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)
