"""5c on the incremental COPY route: the tie group at the stored mark, in SQL.

``copy_incremental.boundary_append_insert_stmt`` leaves out a staged row at the
mark when the destination holds its key there. On a keyed append that alone
dropped an edit made at the watermark instant without moving the cursor.
Before the insert, :func:`check_staged_tie_group` asks the run's bound check
(``src.transfer.copy_boundary_tie``) to compare each such row with the
destination's copies — the rule of the row path (``_keyed_landed``).

The SQL here only narrows the work: a staged row whose copy is byte-identical
on every value column (text form, binary collation) cannot differ under any
comparison, so only the others are read back and compared in Python with the
row path's own fingerprints. Nothing is bound outside a streaming run (a
direct caller keeps the old behaviour).
"""

from __future__ import annotations

from contextvars import ContextVar
from typing import Any, Callable, Iterator

_CHECK: ContextVar[Callable[..., None] | None] = ContextVar("copy_boundary_tie_check", default=None)

CHUNK = 500


def bind_tie_check(check: Callable[..., None] | None) -> Any:
    return _CHECK.set(check)


def reset_tie_check(token: Any) -> None:
    _CHECK.reset(token)


def tie_mark(watermark: Any) -> str:
    """The cursor value of the tie group, as the staged insert reads it."""
    from services.copy_incremental import boundary_mark

    return boundary_mark(watermark)


def check_staged_tie_group(dst_cur: Any, *, mode: str, watermark: Any, key_col: str, **kw: Any) -> None:
    """Run the bound check over the staged tie group of a keyed append."""
    check = _CHECK.get()
    mark = tie_mark(watermark)
    if check is None or mode != "incremental_append" or not mark or not key_col:
        return
    check(TieGroupSql(dst_cur, mark=mark, key_col=key_col, **kw))


class TieGroupSql:
    """The staged tie group and its destination copies, read on the apply's cursor.

    Every value is bound (the mark, the keys); identifiers arrive quoted by
    the route. A staged row at the mark has a cursor and its key is the
    mapped primary key, so the join to its destination copies is plain ``=``
    on both — the destination's key index serves it. NULL-safe equality is
    kept for the value columns, where NULL is a value.
    """

    def __init__(self, dst_cur: Any, *, dialect: str, dest_ref: str, staging_ref: str, quote,
                 cursor_col: str, key_col: str, columns: list[str], mark: str) -> None:
        from services.copy_incremental import _sql_mark_eq

        self.cur, self.dialect, self.mark = dst_cur, dialect, mark
        self.dest_ref, self.staging_ref, self.q = dest_ref, staging_ref, quote
        self.cursor_col, self.key_col, self.columns = cursor_col, key_col, list(columns)
        self.at_mark, self.at_mark_values = _sql_mark_eq(dialect, f"s.{quote(cursor_col)}", mark)
        self.same_version = (
            f"d.{quote(cursor_col)} = s.{quote(cursor_col)} AND d.{quote(key_col)} = s.{quote(key_col)}"
        )

    def _identical(self, col: str) -> str:
        d, s = f"d.{self.q(col)}", f"s.{self.q(col)}"
        if self.dialect == "mysql":
            return f"CAST({d} AS BINARY) <=> CAST({s} AS BINARY)"
        if self.dialect == "sqlite":
            return f"(typeof({d}) = typeof({s}) AND CAST({d} AS BLOB) IS CAST({s} AS BLOB))"
        return f'({d})::text COLLATE "C" IS NOT DISTINCT FROM ({s})::text COLLATE "C"'

    def _execute(self, sql: str, values: list[Any]) -> None:
        from services.copy_incremental import bind_statement

        self.cur.execute(*bind_statement(self.dialect, sql, values))

    def group(self, value_cols: list[str]) -> list[tuple[Any, int, bool]]:
        """``(key, copies at the mark, every copy differs byte-wise)`` per staged key at the mark.

        One join of the staged tie group to the destination (not a probe per
        row), read in chunks.
        """
        k = self.q(self.key_col)
        ident = " AND ".join(self._identical(c) for c in value_cols) or "1=1"
        sql = (
            f"SELECT s.{k}, COUNT(d.{k}), "  # nosec B608 - identifiers quoted by the route; values bound
            f"MAX(CASE WHEN d.{k} IS NOT NULL AND {ident} THEN 1 ELSE 0 END) "
            f"FROM {self.staging_ref} s LEFT JOIN {self.dest_ref} d ON {self.same_version} "
            f"WHERE {self.at_mark} GROUP BY s.{k}"
        )
        self._execute(sql, self.at_mark_values)
        out: list[tuple[Any, int, bool]] = []
        while True:
            batch = self.cur.fetchmany(CHUNK)
            if not batch:
                return out
            out.extend((r[0], int(r[1] or 0), not int(r[2] or 0)) for r in batch)

    def rows(self, keys: list[Any], value_cols: list[str]) -> Iterator[tuple[list[tuple], list[tuple]]]:
        """Per chunk of keys: the staged rows and their destination copies, ``(key, *values)``."""
        from services.copy_incremental import BIND

        k = self.q(self.key_col)
        sel_s = ", ".join([f"s.{k}", *(f"s.{self.q(c)}" for c in value_cols)])
        sel_d = ", ".join([f"s.{k}", *(f"d.{self.q(c)}" for c in value_cols)])
        for start in range(0, len(keys), CHUNK):
            chunk = list(keys[start : start + CHUNK])
            where = f"WHERE {self.at_mark} AND s.{k} IN ({', '.join([BIND] * len(chunk))})"
            values = [*self.at_mark_values, *chunk]
            staged_sql = f"SELECT {sel_s} FROM {self.staging_ref} s {where}"  # nosec B608 - values bound
            self._execute(staged_sql, values)
            staged = [tuple(r) for r in self.cur.fetchall()]
            copies_sql = (  # nosec B608 - values bound
                f"SELECT {sel_d} FROM {self.staging_ref} s JOIN {self.dest_ref} d ON {self.same_version} {where}"
            )
            self._execute(copies_sql, values)
            yield staged, [tuple(r) for r in self.cur.fetchall()]
