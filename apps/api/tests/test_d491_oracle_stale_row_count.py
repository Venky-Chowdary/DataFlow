"""DW-D491: the Oracle stale-row count compiles, and a failed count stays plain.

An Oracle incremental propagate_columns run failed closed with
``the count failed in the source (CompileError)``. Oracle identity lookup
returned column names and no types, so the cursor bind compiled as
``CAST(:seed AS NULL)``. The count now reads the catalog types, quotes the
stored names, binds the timestamp watermark, and applies the schedule filter.
A count that still fails is reported without the driver exception class.
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import patch

import pytest
import sqlalchemy as sa
from sqlalchemy.dialects import mssql, mysql, oracle, postgresql
from sqlalchemy.exc import CompileError

from services.added_column_stale_rows import Unmeasured, count_statement, measure
from services.sql_object_identity import _oracle_identity


class _Result:
    def __init__(self, rows):
        self._rows = rows

    def fetchall(self):
        return self._rows


class _OracleConn:
    def execute(self, stmt, params=None):
        sql = str(stmt).upper()
        if "ALL_TAB_COLUMNS" in sql:
            return _Result([
                ("ID", "NUMBER", 10, 0),
                ("UPDATED_AT", "TIMESTAMP(6)", None, 6),
                ("TIER", "NUMBER", 10, 0),
            ])
        if "ALL_TABLES" in sql or "ALL_VIEWS" in sql:
            return _Result([("APP", "R96_SE_SRC")])
        return _Result([])

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class _OracleEngine:
    dialect = oracle.dialect()
    url = "oracle://d491"

    def connect(self):
        return _OracleConn()


def test_name_only_oracle_column_rows_still_resolve_the_table():
    """A catalog row that carries only the column name must not hide the table."""

    class _NameOnlyConn(_OracleConn):
        def execute(self, stmt, params=None):
            sql = str(stmt).upper()
            if "ALL_TAB_COLUMNS" in sql:
                return _Result([("ID",), ("UPDATED_AT",), ("TIER",)])
            return super().execute(stmt, params)

    class _NameOnlyEngine(_OracleEngine):
        def connect(self):
            return _NameOnlyConn()

    ident = _oracle_identity(
        _NameOnlyEngine(), "R96_SE_SRC", "APP", ["UPDATED_AT", "TIER", "ID"]
    )
    assert ident.resolved is True
    assert ident.exists is True
    assert ident.table == "R96_SE_SRC"
    assert ident.columns == {"UPDATED_AT": "UPDATED_AT", "TIER": "TIER", "ID": "ID"}
    assert ident.column_types == {}


def test_oracle_identity_returns_cursor_types_for_quoted_columns():
    ident = _oracle_identity(_OracleEngine(), "R96_SE_SRC", "APP", ["UPDATED_AT", "TIER", "ID"])
    assert ident.exists
    assert ident.columns["UPDATED_AT"] == "UPDATED_AT"
    assert ident.column_types["UPDATED_AT"] is not None
    assert "NULL" not in str(ident.column_types["UPDATED_AT"]).upper()


def test_oracle_stale_count_compiles_with_quoted_timestamp_and_filter():
    engine = _OracleEngine()
    ident = _oracle_identity(engine, "r96_se_src", "app", ["UPDATED_AT", "TIER", "ID"])
    cols = [
        sa.column(sa.sql.quoted_name(ident.columns[name], True), ident.column_types[name])
        for name in ("UPDATED_AT", "TIER")
    ]
    filt = {
        "ID": sa.column(
            sa.sql.quoted_name(ident.columns["ID"], True), ident.column_types["ID"]
        )
    }
    tbl = sa.table(
        sa.sql.quoted_name(ident.table, True),
        schema=sa.sql.quoted_name(ident.schema, True),
    )
    stmt = count_statement(
        engine, tbl, cols, "2026-03-01T12:30:00", True,
        source_filter={"column": "ID", "op": "ne", "value": 7},
        filter_cols=filt,
    )
    compiled = stmt.compile(dialect=oracle.dialect())
    sql = str(compiled)
    assert '"UPDATED_AT"' in sql
    assert '"TIER"' in sql
    assert '"ID"' in sql
    assert "AS NULL" not in sql.upper()
    assert "CAST(" not in sql.upper() or "TIMESTAMP" in sql.upper()


@pytest.mark.parametrize("dialect", [postgresql.dialect(), mysql.dialect(), mssql.dialect()])
def test_stale_count_still_compiles_on_pg_mysql_and_sqlserver(dialect):
    engine = SimpleNamespace(dialect=dialect)
    cols = [
        sa.column(sa.sql.quoted_name("updated_at", True), sa.DateTime()),
        sa.column(sa.sql.quoted_name("tier", True), sa.Integer()),
    ]
    filt = {"id": sa.column(sa.sql.quoted_name("id", True), sa.Integer())}
    stmt = count_statement(
        engine, sa.table("src"), cols, "2026-03-01T12:30:00", True,
        source_filter={"column": "id", "op": "ne", "value": 7},
        filter_cols=filt,
    )
    sql = str(stmt.compile(dialect=dialect))
    assert "tier" in sql.lower()
    assert "AS NULL" not in sql.upper()


def test_a_compile_failure_is_reported_without_the_exception_class():
    with patch(
        "services.added_column_stale_rows._target_sql",
        side_effect=CompileError("Can't generate DDL for NullType()"),
    ):
        with pytest.raises(Unmeasured) as caught:
            measure(
                source_cfg={"type": "oracle", "host": "h"},
                source_table="R96_SE_SRC",
                cursor="UPDATED_AT",
                watermark="2026-03-01T12:30:00",
                added_sources=["TIER"],
                keyed=True,
            )
    reason = str(caught.value)
    assert "CompileError" not in reason
    assert "OperationalError" not in reason
    assert "could not be read" in reason or "count failed" in reason
