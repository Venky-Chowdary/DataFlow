"""5c on the incremental COPY route: the tie group at the stored mark, in SQL.

``copy_incremental.boundary_append_insert_sql`` leaves out a staged row at the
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
    """The cursor value of the tie group, as ``boundary_append_insert_sql`` reads it."""
    from services.keyset_pagination import split_cursor_bookmark

    if watermark is None or str(watermark) == "":
        return ""
    cur_val, _tb = split_cursor_bookmark(str(watermark), has_tiebreak=True)
    return str(getattr(watermark, "replay_through", "") or cur_val)


def check_staged_tie_group(dst_cur: Any, *, mode: str, watermark: Any, key_col: str, **kw: Any) -> None:
    """Run the bound check over the staged tie group of a keyed append."""
    check = _CHECK.get()
    mark = tie_mark(watermark)
    if check is None or mode != "incremental_append" or not mark or not key_col:
        return
    check(TieGroupSql(dst_cur, mark=mark, key_col=key_col, **kw))


class TieGroupSql:
    """The staged tie group and its destination copies, read on the apply's cursor."""

    def __init__(self, dst_cur: Any, *, dialect: str, dest_ref: str, staging_ref: str, quote,
                 cursor_col: str, key_col: str, columns: list[str], mark: str) -> None:
        from services.copy_incremental import _sql_null_safe_eq, _sql_text_eq

        self.cur, self.dialect, self.mark = dst_cur, dialect, mark
        self.dest_ref, self.staging_ref, self.q = dest_ref, staging_ref, quote
        self.cursor_col, self.key_col, self.columns = cursor_col, key_col, list(columns)
        s_cur = f"s.{quote(cursor_col)}"
        self.at_mark = _sql_text_eq(dialect, s_cur, mark)
        # The same predicate in a statement that also binds parameters.
        self.at_mark_bound = self.at_mark if dialect == "sqlite" else self.at_mark.replace("%", "%%")
        self.same_version = (
            f"{_sql_null_safe_eq(dialect, f'd.{quote(cursor_col)}', s_cur)} AND "
            f"{_sql_null_safe_eq(dialect, f'd.{quote(key_col)}', f's.{quote(key_col)}')}"
        )

    def _identical(self, col: str) -> str:
        d, s = f"d.{self.q(col)}", f"s.{self.q(col)}"
        if self.dialect == "mysql":
            return f"CAST({d} AS BINARY) <=> CAST({s} AS BINARY)"
        if self.dialect == "sqlite":
            return f"(typeof({d}) = typeof({s}) AND CAST({d} AS BLOB) IS CAST({s} AS BLOB))"
        return f'({d})::text COLLATE "C" IS NOT DISTINCT FROM ({s})::text COLLATE "C"'

    def group(self, value_cols: list[str]) -> list[tuple[Any, int, bool]]:
        """``(key, copies at the mark, every copy differs byte-wise)`` per staged row at the mark."""
        k = self.q(self.key_col)
        ident = " AND ".join(self._identical(c) for c in value_cols) or "1=1"
        sql = (
            f"SELECT s.{k}, "  # nosec B608 - identifiers quoted by the route
            f"(SELECT COUNT(*) FROM {self.dest_ref} d WHERE {self.same_version}), "
            f"CASE WHEN EXISTS (SELECT 1 FROM {self.dest_ref} d WHERE {self.same_version} AND {ident}) "
            "THEN 0 ELSE 1 END "
            f"FROM {self.staging_ref} s WHERE {self.at_mark}"
        )
        self.cur.execute(sql)
        return [(r[0], int(r[1] or 0), bool(int(r[2] or 0))) for r in self.cur.fetchall()]

    def rows(self, keys: list[Any], value_cols: list[str]) -> Iterator[tuple[list[tuple], list[tuple]]]:
        """Per chunk of keys: the staged rows and their destination copies, ``(key, *values)``."""
        ph = "?" if self.dialect == "sqlite" else "%s"
        k = self.q(self.key_col)
        sel_s = ", ".join([f"s.{k}", *(f"s.{self.q(c)}" for c in value_cols)])
        sel_d = ", ".join([f"s.{k}", *(f"d.{self.q(c)}" for c in value_cols)])
        for start in range(0, len(keys), CHUNK):
            chunk = keys[start : start + CHUNK]
            # Identifiers are quoted by the route; the keys are bound.
            where = f"WHERE {self.at_mark_bound} AND s.{k} IN ({', '.join([ph] * len(chunk))})"
            staged_sql = f"SELECT {sel_s} FROM {self.staging_ref} s {where}"  # nosec B608
            copies_sql = (
                f"SELECT {sel_d} FROM {self.staging_ref} s JOIN {self.dest_ref} d "  # nosec B608
                f"ON {self.same_version} {where}"
            )
            self.cur.execute(staged_sql, tuple(chunk))
            staged = [tuple(r) for r in self.cur.fetchall()]
            self.cur.execute(copies_sql, tuple(chunk))
            yield staged, [tuple(r) for r in self.cur.fetchall()]
