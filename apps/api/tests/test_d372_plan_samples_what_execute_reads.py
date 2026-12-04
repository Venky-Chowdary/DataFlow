"""D372: a green plan predicts Execute for SQL Server datetime2(7).

QA R78-R81 (SQL Server ``datetime2(7)`` holding ``.1234567`` into MySQL
``DATETIME(6)`` / PostgreSQL ``TIMESTAMP(6)``): plan_transfer said
safe_to_start, Execute blocked "Lossy / fidelity collapse ... TIMESTAMP_NTZ(7)".

Both call the same predicate; they judged different rows. Execute's reader
keeps the seventh digit (``connectors.sqlserver_tick``). The plan sampled SQL
Server through the query preview, whose ``SELECT *`` under pymssql reads six
digits and whose JSON cells (``isoformat``) dropped the digit pyodbc carried.
So the plan measured ``.123456`` and Execute ``.1234567``.

The plan keeps the bounded ``TOP n`` preview (the reader sorts a heap and
counts the table); the preview now reads DATETIME2(7) as the reader does
(pymssql: style-121 text; pyodbc: the converter's digit, spelled by its JSON
cells), and Map's evidence text keeps the digit.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from connectors.sqlserver_tick import with_tick

_CARRIERS = (("postgresql", "TIMESTAMP(6)"), ("mysql", "DATETIME(6)"))


def _reader_rows() -> list[dict]:
    """What Execute's reader yields for .1234567 and .0000001 (AC-1)."""
    return [
        {"id": 1, "dt": with_tick(datetime(2026, 1, 1, 0, 0, 0, 123456), 7)},
        {"id": 2, "dt": with_tick(datetime(2026, 1, 1, 0, 0, 0, 0), 1)},
    ]


def _fidelity_blockers(rows: list[dict], dest: str, carrier: str) -> list[str]:
    from services.preflight_service import run_file_preflight

    result = run_file_preflight(
        columns=["id", "dt"],
        column_types={"id": "int", "dt": "datetime2(7)"},
        mappings=[
            {"source": "id", "target": "id", "confidence": 1.0, "target_type": "INTEGER"},
            {"source": "dt", "target": "dt", "confidence": 1.0, "target_type": carrier},
        ],
        destination_connected=True,
        destination_column_types={"id": "INTEGER", "dt": carrier},
        destination_db_type=dest,
        estimated_bytes=4096,
        sample_rows=rows,
        row_count=len(rows),
        rows_are_population=True,
        source_kind="database",
    )
    return [
        str(b.get("id") or "")
        for b in result.get("blockers") or []
        if "fidelity" in str(b.get("id") or "")
    ]


@pytest.mark.parametrize(("dest", "carrier"), _CARRIERS)
def test_the_preview_rows_a_plan_judges_block_as_execute_does(dest: str, carrier: str) -> None:
    """The same preflight over Execute's rows and over the preview's JSON cells."""
    from src.routers.query_router import _jsonify_value

    reader = _reader_rows()
    preview = [{k: _jsonify_value(v) for k, v in row.items()} for row in reader]
    assert preview[0]["dt"] == "2026-01-01T00:00:00.1234567"
    assert preview[1]["dt"] == "2026-01-01T00:00:00.0000001"
    execute_verdict = _fidelity_blockers(reader, dest, carrier)
    assert execute_verdict, "Execute's rows carry a used 7th digit: a Risk Contract item"
    assert _fidelity_blockers(preview, dest, carrier) == execute_verdict


def test_a_seventh_digit_of_zero_is_not_a_loss_on_either_side() -> None:
    """AC-2: .1234560 loses nothing at plan or Execute."""
    from src.routers.query_router import _jsonify_value

    rows = [{"id": 1, "dt": datetime(2026, 1, 1, 0, 0, 0, 123456)}]
    preview = [{k: _jsonify_value(v) for k, v in row.items()} for row in rows]
    for dest, carrier in _CARRIERS:
        assert _fidelity_blockers(rows, dest, carrier) == []
        assert _fidelity_blockers(preview, dest, carrier) == []


def test_map_evidence_text_keeps_the_seventh_digit() -> None:
    """Map's per-column samples are evidence_text; str() dropped the digit."""
    from services.value_serializer import evidence_text

    assert evidence_text(_reader_rows()[0]["dt"]) == "2026-01-01 00:00:00.1234567"
    aware = with_tick(datetime(2026, 1, 1, 10, 0, 0, 1, tzinfo=timezone(timedelta(hours=2))), 3)
    assert evidence_text(aware) == "2026-01-01 10:00:00.0000013+02:00"
    # A value without the digit reads exactly as before.
    plain = datetime(2026, 1, 1, 0, 0, 0, 123456)
    assert evidence_text(plain) == str(plain)


def test_plan_samples_sql_server_through_the_bounded_preview(monkeypatch) -> None:
    """The plan's SQL Server sample is the TOP-n preview, never the reader.

    The reader orders a heap by its first column (a full sort) and counts the
    table: no plan budget holds that on a large table (review of D372).
    """
    import services.preflight_sample as preflight_sample
    import src.ai.copilot.query_tools as query_tools
    from src.ai.copilot.transfer_tools import _sample_rows

    calls: list[str] = []

    def _engine(**_kw):
        calls.append("reader")
        raise AssertionError("the reader sorts and counts the table")

    class _Res:
        success = True
        error = ""
        output = {"rows": [{"id": 1, "dt": "2026-01-01T00:00:00.1234567"}]}

    def _preview(**kw):
        calls.append(f"preview:{kw.get('limit')}")
        return _Res()

    monkeypatch.setattr(preflight_sample, "engine_sample_rows", _engine)
    monkeypatch.setattr(query_tools, "sample_connector_object", _preview)
    for ctype in ("sqlserver", "mssql", "azure_sql"):
        calls.clear()
        rows = _sample_rows({"id": "c1", "type": ctype}, "dbo.q3_tiny")
        assert rows == _Res.output["rows"]
        assert calls == ["preview:50"]


class _Cursor:
    def __init__(self, catalog: list[tuple], seen: list[str]):
        self.catalog, self.seen = catalog, seen

    def execute(self, sql: str) -> None:
        self.seen.append(sql)

    def fetchall(self) -> list[tuple]:
        return self.catalog

    def close(self) -> None:
        pass


class _Conn:
    def __init__(self, driver: str, catalog: list[tuple], seen: list[str]):
        from types import SimpleNamespace

        self.dialect = SimpleNamespace(name="mssql", driver=driver)
        self.connection = SimpleNamespace(cursor=lambda: _Cursor(catalog, seen))


_CATALOG = [("id", "int", 0), ("dt", "datetime2", 7), ("d6", "datetime2", 6)]


def test_pymssql_preview_reads_datetime2_7_as_the_readers_text() -> None:
    """pymssql: the TOP-n preview projects the reader's own style-121 text.

    Execute's reader (``seven_digit_projection``) reads a DATETIME2(7) column as
    ``CONVERT(varchar(27), col, 121)``; the preview now reads the same
    expression, so the plan sees the cell Execute writes from. One sys.columns
    lookup; no ORDER BY, no COUNT(*).
    """
    import sqlalchemy as sa
    from sqlalchemy.dialects import mssql

    from connectors.sqlserver_tick import seven_digit_projection, seven_digit_sample_sql

    seen: list[str] = []
    sql = seven_digit_sample_sql(_Conn("pymssql", _CATALOG, seen), "SELECT TOP 50 * FROM [dbo].[q3_tiny]")
    assert sql == (
        "SELECT TOP 50 [id], CONVERT(varchar(27), [dt], 121) AS [dt], [d6] FROM [dbo].[q3_tiny]"
    )
    assert len(seen) == 1 and "sys.columns" in seen[0]
    assert not any("COUNT(" in s.upper() or "FROM [dbo].[q3_tiny]" in s for s in seen)

    table = sa.Table("q3_tiny", sa.MetaData(), sa.Column("dt", mssql.DATETIME2(precision=7)))
    engine = type("E", (), {"dialect": type("D", (), {"name": "mssql", "driver": "pymssql"})()})()
    reader = str(seven_digit_projection([table.c.dt], engine)[0].compile(dialect=mssql.dialect()))
    assert "convert(varchar(27), q3_tiny.dt, 121)" in reader.lower()


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT TOP 50 * FROM [dbo].[t] WHERE x = 1",
        "SELECT * FROM [t]",
        "SELECT TOP 50 a FROM [t]",
        "SELECT TOP 5 * FROM [t]; DROP TABLE [t]",
    ],
)
def test_preview_projection_leaves_any_other_statement_alone(sql: str) -> None:
    from connectors.sqlserver_tick import seven_digit_sample_sql

    seen: list[str] = []
    assert seven_digit_sample_sql(_Conn("pymssql", _CATALOG, seen), sql) == sql
    assert seen == []


def test_pyodbc_preview_keeps_select_star() -> None:
    """pyodbc's converter carries the digit; sanitize_json_value spells it."""
    from connectors.sqlserver_tick import seven_digit_sample_sql

    seen: list[str] = []
    sql = "SELECT TOP 50 * FROM [dbo].[q3_tiny]"
    assert seven_digit_sample_sql(_Conn("pyodbc", _CATALOG, seen), sql) == sql
    assert seen == []
