"""D407: a SQL Server upsert batch costs a few round trips, not one per row.

QA (PG 40k rows -> SQL Server, upsert, retry after a cancel): the retry
crawled to 2,048 of 40,000 rows in 13 minutes ("waiting for the source")
while the only source session sat idle in transaction. The source was not
the wait. Every upsert batch staged its 1,024 rows into ``#df_mrg_*`` with one
``execute`` per row, so a batch cost 1,024 round trips: about 150 ms each
over QA's link, 2-3 minutes per batch, with the source session idle while the
engine wrote.

SQL Server is not available locally. These tests drive the real
``_mssql_merge_upsert`` through a real SQLAlchemy connection with the
``mssql+pymssql`` dialect over a recording DBAPI, so the statement count is
what the server would receive. The live leg (CI cdc-sqlserver) is
``test_d407_sqlserver_upsert_round_trips_live.py``.
"""

from __future__ import annotations

import datetime as dt
import decimal

import pytest
import sqlalchemy as sa
from sqlalchemy.pool import StaticPool

_VERSION = "Microsoft SQL Server 2022 (RTM) - 16.0.1000.6 (X64)"


class _Cursor:
    def __init__(self, log: list) -> None:
        self._log = log
        self.description = [("v", None, None, None, None, None, None)]
        self.rowcount = 1
        self._rows: list = []

    def execute(self, sql, params=None):
        self._log.append((sql, params))
        low = str(sql).lower()
        if "@@version" in low or "productversion" in low:
            self._rows = [(_VERSION,)]
        elif "schema_name()" in low:
            self._rows = [("dbo",)]
        else:
            self._rows = [("READ COMMITTED",)]

    def executemany(self, sql, seq):
        # pymssql's executemany is a loop of execute: one round trip per row.
        for params in seq:
            self.execute(sql, params)

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)

    def close(self):
        pass


class _Conn:
    def __init__(self, log: list) -> None:
        self._log = log

    def cursor(self):
        return _Cursor(self._log)

    def commit(self):
        pass

    def rollback(self):
        pass

    def close(self):
        pass


def _engine(log: list):
    return sa.create_engine(
        "mssql+pymssql://", creator=lambda: _Conn(log), poolclass=StaticPool
    )


def _target() -> sa.Table:
    md = sa.MetaData()
    return sa.Table(
        "r50_big", md,
        sa.Column("id", sa.Integer, primary_key=True),
        sa.Column("name", sa.String(40)),
        sa.Column("qty", sa.Numeric(18, 2)),
        sa.Column("seen_at", sa.DateTime(timezone=True)),
        schema="dbo",
    )


_IST = dt.timezone(dt.timedelta(hours=5, minutes=30))


def _rows(n: int) -> list[dict]:
    return [
        {
            "id": i, "name": f"n{i}", "qty": decimal.Decimal(f"{i}.25"),
            "seen_at": dt.datetime(2021, 3, 14, 1, 59, 29, 123456, tzinfo=_IST),
        }
        for i in range(1, n + 1)
    ]


def _stage_statements(log: list) -> list:
    return [(sql, p) for sql, p in log if str(sql).lstrip().upper().startswith("INSERT INTO [#DF_MRG_")
            or str(sql).lstrip().upper().startswith("INSERT INTO #DF_MRG_")]


def test_a_1024_row_upsert_batch_takes_a_handful_of_round_trips():
    from connectors.merge_dialects import _mssql_merge_upsert

    log: list = []
    table = _target()
    cols = ["id", "name", "qty", "seen_at"]
    with _engine(log).connect() as conn:
        log.clear()
        written = _mssql_merge_upsert(
            conn, table, _rows(1024), ["id"], cols, ["name", "qty", "seen_at"],
        )
    assert written == 1024
    stage = _stage_statements(log)
    staged_rows = sum(len(params) // len(cols) for _sql, params in stage)
    assert staged_rows == 1024, staged_rows
    # SELECT TOP 0 INTO, the stage load (2,099 // 4 = 524 rows per statement:
    # 524 + 500), MERGE, DROP.
    assert len(stage) == 2, f"{len(stage)} stage INSERT round trips for one batch"
    assert len(log) <= 5, [str(s)[:60] for s, _ in log]
    merge = [s for s, _ in log if str(s).lstrip().upper().startswith("MERGE ")]
    assert len(merge) == 1 and "WITH (HOLDLOCK)" in merge[0]


def test_the_stage_binds_keep_the_target_column_types():
    """The packed stage binds each value exactly as the typed per-row insert did."""
    from connectors.merge_dialects import _mssql_merge_upsert, _stage_insert

    table = _target()
    cols = ["id", "name", "qty", "seen_at"]
    rows = _rows(3)

    per_row: list = []
    with _engine(per_row).connect() as conn:
        per_row.clear()
        stmt = _stage_insert(
            table,
            "INSERT INTO #df_mrg_1 ([id], [name], [qty], [seen_at]) "
            "VALUES (:id, :name, :qty, :seen_at)",
            cols,
        )
        for row in rows:
            conn.execute(stmt, row)
    expected = [dict(p) for _sql, p in per_row]

    packed: list = []
    with _engine(packed).connect() as conn:
        packed.clear()
        _mssql_merge_upsert(conn, table, rows, ["id"], cols, ["name", "qty", "seen_at"])
    (sql, params), = _stage_statements(packed)
    for i, want in enumerate(expected):
        got = {c: params[f"{c}__{i}"] for c in cols}
        assert got == {c: want[c] for c in cols}, (i, got, want)


def test_column_names_with_spaces_and_dashes_stage():
    """The typed ``text()`` stage could not bind ``:Order Id``; the Core stage quotes it."""
    from connectors.merge_dialects import _mssql_merge_upsert

    md = sa.MetaData()
    table = sa.Table(
        "odd", md,
        sa.Column("Order Id", sa.Integer, primary_key=True),
        sa.Column("unit-price", sa.Numeric(10, 2)),
        schema="dbo",
    )
    log: list = []
    rows = [{"Order Id": i, "unit-price": decimal.Decimal("1.50")} for i in range(1, 6)]
    with _engine(log).connect() as conn:
        log.clear()
        _mssql_merge_upsert(conn, table, rows, ["Order Id"], ["Order Id", "unit-price"], ["unit-price"])
    (sql, params), = _stage_statements(log)
    assert "[Order Id]" in sql and "[unit-price]" in sql, sql
    assert sorted(v for k, v in params.items() if k.startswith("Order")) == [1, 2, 3, 4, 5]


@pytest.mark.parametrize("ncols", [2, 4, 40])
def test_rows_per_statement_is_2099_over_the_column_count(ncols):
    """The documented packing (2,099 // columns rows, at most 1,000) is what is sent."""
    import math

    from connectors.merge_dialects import _mssql_merge_upsert, mssql_stage_rows_per_statement

    md = sa.MetaData()
    cols = ["id"] + [f"c{i}" for i in range(1, ncols)]
    table = sa.Table(
        "wide", md, sa.Column("id", sa.Integer, primary_key=True),
        *(sa.Column(c, sa.Integer) for c in cols[1:]), schema="dbo",
    )
    rows = [{c: i for c in cols} for i in range(1, 1025)]
    log: list = []
    with _engine(log).connect() as conn:
        log.clear()
        _mssql_merge_upsert(conn, table, rows, ["id"], cols, cols[1:])
    per = mssql_stage_rows_per_statement(ncols)
    assert per == min(1000, 2099 // ncols)
    assert len(_stage_statements(log)) == math.ceil(1024 / per)


def test_a_column_mixing_python_types_is_staged_row_by_row():
    """A multi-row VALUES list is typed like UNION ALL on SQL Server: a column
    mixing types would convert through a type the server picked, so that batch
    is staged one row at a time (each value converts on its own)."""
    from connectors.merge_dialects import _mssql_merge_upsert

    table = _target()
    cols = ["id", "name", "qty", "seen_at"]
    rows = _rows(6)
    rows[3]["name"] = 4  # an int among strings
    log: list = []
    with _engine(log).connect() as conn:
        log.clear()
        _mssql_merge_upsert(conn, table, rows, ["id"], cols, ["name", "qty", "seen_at"])
    stage = _stage_statements(log)
    assert len(stage) == 6, [str(s)[:50] for s, _ in stage]
    assert [p["name"] for _s, p in stage] == ["n1", "n2", "n3", 4, "n5", "n6"]


class _AseConn:
    """A connection on a dialect other than SQL Server (SAP ASE)."""

    class dialect:  # noqa: N801 - attribute shape of a SQLAlchemy connection
        name = "sybase"

    def __init__(self) -> None:
        self.statements: list[tuple[str, object]] = []

    def execute(self, stmt, params=None):
        self.statements.append((str(stmt), params))


def test_sap_ase_keeps_its_own_stage_statement():
    """ASE stages into ``#df_mrg_*`` too. A Core INSERT renders ``"#df_mrg_1"``
    there, which ASE with quoted_identifier off reads as a string literal: the
    MERGE failed and fell back. The packed stage is SQL Server's only."""
    from connectors.merge_dialects import _sybase_merge_upsert

    conn = _AseConn()
    rows = [{"id": i, "name": f"n{i}"} for i in range(1, 4)]
    table = sa.Table(
        "t", sa.MetaData(), sa.Column("id", sa.Integer, primary_key=True),
        sa.Column("name", sa.String(20)),
    )
    _sybase_merge_upsert(conn, table, rows, ["id"], ["id", "name"], ["name"])
    stage = [(sql, p) for sql, p in conn.statements if sql.lstrip().upper().startswith("INSERT INTO")]
    assert len(stage) == 3, stage
    for sql, params in stage:
        assert sql.startswith("INSERT INTO #df_mrg_"), sql
        assert '"#' not in sql, sql
        assert isinstance(params, dict), params
