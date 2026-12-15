"""D368: a widen never narrows, and never emits an unsized character type.

SQL Server treats ``VARCHAR`` with no length as ``VARCHAR(1)`` in a data
definition. NVARCHAR → VARCHAR drops Unicode. INT → BIGINT is not applied
when the source is still a 32-bit integer.
"""

from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

_API = Path(__file__).resolve().parents[1]
if str(_API) not in sys.path:
    sys.path.insert(0, str(_API))

from connectors.schema_drift import (  # noqa: E402
    _build_widen_ddl,
    character_ddl_is_unsized,
    existing_carrier_holds_source,
    is_wider_type,
)
from services.schema_drift import dest_widen_proposal, widened_dest_carrier  # noqa: E402


_UNSIZED_IN_SQL = __import__("re").compile(
    r"\b(?:N?VARCHAR2?|N?CHAR|CHARACTER(?:\s+VARYING)?|NVARCHAR2)\b(?!\s*\()",
    __import__("re").I,
)


@pytest.mark.parametrize(
    "dialect",
    ["sqlserver", "mssql", "mysql", "mariadb", "postgresql", "oracle", "duckdb"],
)
@pytest.mark.parametrize("bare", ["VARCHAR", "CHAR", "NVARCHAR", "NCHAR"])
def test_no_dialect_emits_an_unsized_character_alter(dialect: str, bare: str) -> None:
    """Refuse, or materialize to a sized / LOB carrier. Never emit bare VARCHAR."""
    try:
        ddl = _build_widen_ddl(dialect, "dbo", "q3_ms_up", "name", bare, "VARCHAR(40)")
    except ValueError as exc:
        assert "unsized character" in str(exc) or "drops Unicode" in str(exc)
        return
    assert _UNSIZED_IN_SQL.search(ddl) is None, ddl


def test_nvarchar_to_varchar_is_not_a_widen() -> None:
    assert is_wider_type("NVARCHAR(400)", "VARCHAR", dest_db="sqlserver") is False
    # A code-page VARCHAR never holds a national column, however long. A longer
    # source is only a width witness; the carrier keeps NVARCHAR.
    assert is_wider_type("NVARCHAR(400)", "VARCHAR(800)", dest_db="sqlserver") is False
    from services.schema_drift import family_widen

    assert family_widen("NVARCHAR(400)", "VARCHAR(800)", dest_db="sqlserver").upper() == "NVARCHAR(800)"
    assert is_wider_type("NVARCHAR(400)", "NVARCHAR(800)", dest_db="sqlserver") is True
    assert character_ddl_is_unsized("VARCHAR") is True
    assert character_ddl_is_unsized("NVARCHAR(MAX)") is False
    assert character_ddl_is_unsized("TEXT") is False
    with pytest.raises(ValueError, match="drops Unicode"):
        _build_widen_ddl(
            "sqlserver", "dbo", "q3_ms_up", "name", "VARCHAR(800)", "NVARCHAR(400)"
        )


def test_unsized_varchar_does_not_propose_a_widen_of_nvarchar() -> None:
    proposal = dest_widen_proposal(
        {},
        "name",
        "name",
        "VARCHAR",
        "NVARCHAR(400)",
        dest_db="sqlserver",
    )
    assert proposal is None
    assert widened_dest_carrier("NVARCHAR(400)", "VARCHAR") == "NVARCHAR(400)"


def test_real_varchar_widen_keeps_the_national_family() -> None:
    assert widened_dest_carrier("NVARCHAR(400)", "VARCHAR(800)") == "NVARCHAR(800)"
    proposal = dest_widen_proposal(
        {},
        "name",
        "name",
        "VARCHAR(800)",
        "NVARCHAR(400)",
        dest_db="sqlserver",
    )
    assert proposal is not None
    assert proposal["new_type"] == "NVARCHAR(800)"
    ddl = _build_widen_ddl(
        "sqlserver", "dbo", "q3_ms_up", "name", proposal["new_type"], "NVARCHAR(400)"
    )
    assert "NVARCHAR(800)" in ddl.upper().replace(" ", "")
    assert " VARCHAR" not in f" {ddl.upper()}"


def test_int_is_not_widened_to_bigint_when_the_source_is_32_bit() -> None:
    assert existing_carrier_holds_source("INTEGER", "INT", dest_db="sqlserver") is True
    assert existing_carrier_holds_source("INT4", "INTEGER", dest_db="sqlserver") is True
    assert existing_carrier_holds_source("BIGINT", "INT", dest_db="sqlserver") is False
    assert is_wider_type("INT", "BIGINT", dest_db="sqlserver") is True


def test_sa_widen_leaves_nvarchar_and_int_alone(monkeypatch) -> None:
    from connectors import generic_sql as gs

    executed: list[str] = []

    class _Type:
        def __init__(self, spelling: str) -> None:
            self.spelling = spelling

        def compile(self, dialect=None):  # noqa: ARG002
            return self.spelling

    class _Conn:
        def execute(self, stmt):
            executed.append(str(stmt))
            return MagicMock()

        def commit(self):
            return None

    class _Inspector:
        def get_columns(self, table_name, schema=None):  # noqa: ARG002
            return [
                {"name": "name", "type": _Type("NVARCHAR(400)")},
                {"name": "qty", "type": _Type("INT")},
            ]

    monkeypatch.setattr(
        "connectors.column_widen_restore.sa.inspect", lambda _conn: _Inspector()
    )
    engine = SimpleNamespace(dialect=SimpleNamespace(name="mssql"))
    restore: list[str] = []
    log = gs._widen_existing_columns_sa(
        _Conn(),
        engine,
        "sqlserver",
        "dbo",
        "q3_ms_up",
        ["name", "qty"],
        {"name": "VARCHAR", "qty": "BIGINT"},
        source_types={"name": "VARCHAR", "qty": "INTEGER"},
        restore_out=restore,
    )
    assert log == []
    assert executed == []
    assert restore == []


def _nvarchar_and_int_columns():
    class _Type:
        def __init__(self, spelling: str) -> None:
            self.spelling = spelling

        def compile(self, dialect=None):  # noqa: ARG002
            return self.spelling

    return [
        {"name": "name", "type": _Type("NVARCHAR(400)")},
        {"name": "qty", "type": _Type("INT")},
    ]


def _run_nvarchar_and_qty_widen(monkeypatch, **kwargs):
    from connectors import generic_sql as gs

    class _Conn:
        def execute(self, stmt):
            return MagicMock()

        def commit(self):
            return None

    class _Inspector:
        def get_columns(self, table_name, schema=None):  # noqa: ARG002
            return _nvarchar_and_int_columns()

    monkeypatch.setattr(
        "connectors.column_widen_restore.sa.inspect", lambda _conn: _Inspector()
    )
    source_types = kwargs.pop(
        "source_types", {"name": "NVARCHAR(MAX)", "qty": "BIGINT"}
    )
    return gs._widen_existing_columns_sa(
        _Conn(),
        SimpleNamespace(dialect=SimpleNamespace(name="mssql")),
        "sqlserver",
        "dbo",
        "q3_ms_up",
        ["name", "qty"],
        {"name": "NVARCHAR(MAX)", "qty": "BIGINT"},
        source_types=source_types,
        restore_out=[],
        **kwargs,
    )


def test_real_bigint_source_next_to_a_string_widen_still_widens(monkeypatch) -> None:
    """A catalog BIGINT into a live INT still widens beside an NVARCHAR change."""
    log = _run_nvarchar_and_qty_widen(monkeypatch)
    text = "\n".join(log).upper()
    assert "NVARCHAR(MAX)" in text, log
    assert "QTY" in text and "BIGINT" in text, log


def test_inferred_bigint_beside_a_string_widen_does_not_alter_int(monkeypatch) -> None:
    """An inferred BIGINT whose samples fit in int32 is not a reason to ALTER INT."""
    log = _run_nvarchar_and_qty_widen(
        monkeypatch,
        source_type_authority={"name": "declared", "qty": "sampled"},
        source_samples={"qty": ["1", "2", "42"]},
    )
    text = "\n".join(log)
    assert "NVARCHAR(MAX)" in text, log
    assert not any("qty" in stmt.lower() for stmt in log), log


def test_sampled_value_past_int32_beside_a_string_widen_still_widens(monkeypatch) -> None:
    log = _run_nvarchar_and_qty_widen(
        monkeypatch,
        source_type_authority={"qty": "sampled"},
        source_samples={"qty": ["1", "3000000000"]},
    )
    text = "\n".join(log).upper()
    assert "QTY" in text and "BIGINT" in text, log


def test_a_real_bigint_widen_records_a_restore(monkeypatch) -> None:
    from connectors import generic_sql as gs

    executed: list[str] = []

    class _Type:
        def compile(self, dialect=None):  # noqa: ARG002
            return "INT"

    class _Conn:
        def execute(self, stmt):
            executed.append(str(stmt))
            return MagicMock()

        def commit(self):
            return None

    class _Inspector:
        def get_columns(self, table_name, schema=None):  # noqa: ARG002
            return [{"name": "qty", "type": _Type()}]

    monkeypatch.setattr(
        "connectors.column_widen_restore.sa.inspect", lambda _conn: _Inspector()
    )
    engine = SimpleNamespace(dialect=SimpleNamespace(name="mssql"))
    restore: list[str] = []
    log = gs._widen_existing_columns_sa(
        _Conn(),
        engine,
        "sqlserver",
        "dbo",
        "q3_ms_up",
        ["qty"],
        {"qty": "BIGINT"},
        source_types={"qty": "BIGINT"},
        restore_out=restore,
    )
    assert len(log) == 1
    assert "BIGINT" in log[0].upper()
    assert restore and "INT" in restore[0].upper()


def test_pg_query_cursor_keeps_varchar_length() -> None:
    from services.decimal_observe import cursor_declared_carriers

    description = (
        ("name", 1043, None, 400, None, None, None),
        ("qty", 23, None, 4, None, None, None),
        ("note", 25, None, -1, None, None, None),
    )
    declared = cursor_declared_carriers(
        ["name", "qty", "note"], description, dialect="postgresql"
    )
    assert declared["name"] == "VARCHAR(400)"
    assert declared["qty"] == "INTEGER"
    assert declared["note"] == "VARCHAR"


def test_failed_write_restore_replays_the_original_type() -> None:
    from connectors.generic_sql import _apply_widen_restore

    executed: list[str] = []

    class _Conn:
        def execute(self, stmt):
            executed.append(str(stmt))

        def commit(self):
            executed.append("COMMIT")

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    class _Engine:
        def connect(self):
            return _Conn()

    _apply_widen_restore(
        _Engine(),
        ["ALTER TABLE [dbo].[q3_ms_up] ALTER COLUMN [name] NVARCHAR(400)"],
    )
    assert any("NVARCHAR(400)" in stmt for stmt in executed)
    assert "COMMIT" in executed


def test_sqlserver_restore_restates_nullability_and_collation() -> None:
    from connectors.column_widen_restore import restate_column_ddl

    sql = restate_column_ddl(
        "sqlserver",
        "dbo",
        "orders",
        "name",
        "NVARCHAR(400)",
        nullable=False,
        collation="Latin1_General_CI_AS",
        existing_type="NVARCHAR(400)",
    )
    assert "NVARCHAR(400)" in sql
    assert "NOT NULL" in sql
    assert "COLLATE Latin1_General_CI_AS" in sql
    assert "NULL" in sql.split("NOT NULL")[0] or sql.endswith("NOT NULL")


def test_plan_and_execute_agree_on_national_widen(monkeypatch) -> None:
    from connectors import generic_sql as gs
    from services.schema_drift import widened_dest_carrier

    assert widened_dest_carrier("NVARCHAR(400)", "VARCHAR(800)") == "NVARCHAR(800)"
    assert widened_dest_carrier("NVARCHAR(400)", "VARCHAR(5000)") == "NVARCHAR(MAX)"
    assert widened_dest_carrier("NVARCHAR(400)", "VARCHAR(MAX)") == "NVARCHAR(MAX)"
    assert "NVARCHAR(5000)" not in widened_dest_carrier("NVARCHAR(100)", "VARCHAR(5000)")

    executed: list[str] = []

    class _Type:
        def __init__(self) -> None:
            self.collation = "Latin1_General_CI_AS"

        def compile(self, dialect=None):  # noqa: ARG002
            return "NVARCHAR(400)"

    class _Conn:
        def execute(self, stmt):
            executed.append(str(stmt))
            return MagicMock()

        def commit(self):
            return None

    class _Inspector:
        def get_columns(self, table_name, schema=None):  # noqa: ARG002
            return [{"name": "name", "type": _Type(), "nullable": False}]

    monkeypatch.setattr(
        "connectors.column_widen_restore.sa.inspect", lambda _conn: _Inspector()
    )
    engine = SimpleNamespace(dialect=SimpleNamespace(name="mssql"))
    restore: list[str] = []
    log = gs._widen_existing_columns_sa(
        _Conn(),
        engine,
        "sqlserver",
        "dbo",
        "orders",
        ["name"],
        {"name": "VARCHAR(800)"},
        source_types={"name": "VARCHAR(800)"},
        restore_out=restore,
    )
    assert log and "NVARCHAR(800)" in log[0].upper()
    assert "NOT NULL" in log[0].upper()
    assert "COLLATE Latin1_General_CI_AS" in log[0]
    assert restore and "NVARCHAR(400)" in restore[0].upper()
    assert "NOT NULL" in restore[0].upper()
    assert "COLLATE Latin1_General_CI_AS" in restore[0]


def test_oracle_byte_length_is_not_a_character_widen() -> None:
    from connectors.schema_drift import is_wider_type

    assert is_wider_type(
        "VARCHAR2(400 CHAR)", "VARCHAR2(800 BYTE)", dest_db="oracle"
    ) is False
    assert is_wider_type(
        "VARCHAR2(400 CHAR)", "VARCHAR2(2000 CHAR)", dest_db="oracle"
    ) is True


def test_sqlalchemy_nvarchar_collation_is_restated_once() -> None:
    """Real mssql dialect compilation already emits COLLATE. Do not append it again."""
    import sqlalchemy as sa
    from sqlalchemy.dialects.mssql import NVARCHAR

    from connectors.column_widen_restore import restate_column_ddl
    from services.schema_drift import widened_dest_carrier

    dialect = sa.create_engine("mssql+pyodbc://").dialect
    compiled = str(NVARCHAR(400, collation="Latin1_General_CI_AS").compile(dialect=dialect))
    assert compiled.upper().count("COLLATE") == 1
    proposed = widened_dest_carrier(compiled, "VARCHAR(800)")
    sql = restate_column_ddl(
        "sqlserver",
        "dbo",
        "orders",
        "name",
        proposed,
        nullable=False,
        collation="Latin1_General_CI_AS",
        existing_type=compiled,
    )
    assert sql.upper().count("COLLATE") == 1, sql
    assert "NOT NULL" in sql.upper()
    assert "NVARCHAR(800)" in sql.upper()


def test_mysql_restore_keeps_default_on_update_and_auto_increment() -> None:
    from connectors.schema_drift import _note_native_restore

    class _Cursor:
        def execute(self, _sql, _params=None):
            return None

        def fetchall(self):
            return [(
                "NO",
                "CURRENT_TIMESTAMP",
                "DEFAULT_GENERATED on update CURRENT_TIMESTAMP auto_increment",
                "utf8mb4",
                "utf8mb4_bin",
            )]

    sql = _note_native_restore(_Cursor(), "mysql", "app", "t", "note", "VARCHAR(40)")
    upper = sql.upper()
    assert "NOT NULL" in upper
    assert "COLLATE UTF8MB4_BIN" in upper
    assert "DEFAULT CURRENT_TIMESTAMP" in upper
    assert "ON UPDATE CURRENT_TIMESTAMP" in upper
    assert "AUTO_INCREMENT" in upper


def test_failed_restore_uses_a_live_connection_and_chains_the_write_error() -> None:
    from connectors.column_widen_restore import (
        WidenRestoreError,
        _RESTORE_BUCKET,
        settle_widen_restore,
    )

    executed: list[str] = []

    class _Cursor:
        def execute(self, stmt):
            executed.append(str(stmt))

        def close(self):
            return None

    class _Conn:
        def cursor(self):
            return _Cursor()

        def commit(self):
            executed.append("COMMIT")

    token = _RESTORE_BUCKET.set(["ALTER TABLE t ALTER COLUMN c TYPE varchar(10)"])
    try:
        original = RuntimeError("write failed")
        with pytest.raises(WidenRestoreError) as raised:
            class _Bad(_Conn):
                def cursor(self):
                    raise RuntimeError("restore refused")

            settle_widen_restore(_Bad(), rows_written=0, failed=True, original=original)
        assert raised.value.__cause__ is original
        kept: list[str] = []
        token2 = _RESTORE_BUCKET.set(["ALTER TABLE t ALTER COLUMN c TYPE varchar(40)"])
        try:
            settle_widen_restore(_Conn(), rows_written=3, failed=True, original=original)
        finally:
            _RESTORE_BUCKET.reset(token2)
        assert executed == []
    finally:
        _RESTORE_BUCKET.reset(token)


def test_failed_restore_is_audited_and_raises(monkeypatch) -> None:
    from connectors.column_widen_restore import WidenRestoreError, apply_column_restores

    events: list[dict] = []

    def _audit(**kwargs):
        events.append(kwargs)
        return {}

    monkeypatch.setattr("services.audit_log.append_audit_event", _audit)

    class _Engine:
        def connect(self):
            raise RuntimeError("ddl refused")

    with pytest.raises(WidenRestoreError):
        apply_column_restores(_Engine(), ["ALTER TABLE t ALTER COLUMN c TYPE TEXT"])
    assert events
    assert events[0]["outcome"] == "failed"
    assert events[0]["reason_code"] == "widen_restore_failed"


def test_int32_edge_and_integral_decimal_text() -> None:
    from connectors.column_widen_restore import _outside_int32, _samples_exceed_int32

    assert _outside_int32(-2147483648) is False
    assert _outside_int32(2147483647) is False
    assert _outside_int32(-2147483649) is True
    assert _outside_int32("3000000000.0") is True
    assert _outside_int32("1.5") is False
    assert _samples_exceed_int32({"qty": ["1", "3000000000.0"]}, "qty") is True
    assert _samples_exceed_int32({"qty": ["-2147483648"]}, "qty") is False


def _declared_and_carrier(qty: str) -> tuple[dict[str, str], dict[str, str]]:
    """Schema before ddl_carrier_type, and the column_types the writer receives."""
    from services.type_system import ddl_carrier_type

    declared = {"id": "BIGINT", "name": "NVARCHAR(MAX)", "qty": qty}
    return declared, {c: ddl_carrier_type(t) for c, t in declared.items()}


def _capture_writer_widen(tmp_path, monkeypatch, *, qty_declared: str, qty_values: list):
    """Run generic_sql.write_mapped_rows and return the widen kwargs it built."""
    import sqlite3

    from connectors.column_widen_restore import remember_declared_source_types
    from connectors.generic_sql import write_mapped_rows

    declared, carriers = _declared_and_carrier(qty_declared)
    mappings = [
        {"source": "id", "target": "id", "confidence": 0.95},
        {"source": "name", "target": "name", "confidence": 0.95},
        {"source": "qty", "target": "qty", "confidence": 0.95},
    ]
    remember_declared_source_types(mappings, declared)
    import connectors.column_widen_restore as cwr

    captured: dict = {}
    real = cwr.widen_existing_columns_sa

    def _capture(*_args, **kwargs):
        captured.update(kwargs)
        return []

    monkeypatch.setattr(cwr, "widen_existing_columns_sa", _capture)
    db = tmp_path / "q.sqlite"
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TABLE t (id INTEGER, name TEXT, qty INT)")
    result = write_mapped_rows(
        host="", port=0, database=str(db), username="", password="", schema="",
        connection_string=f"sqlite:///{db}", ssl=False, table_name="t",
        headers=["id", "name", "qty"],
        data_rows=[["1", "n", v] for v in qty_values],
        mappings=mappings,
        column_types=carriers,
        write_mode="insert",
        backfill_new_fields=True,
        type="generic_sql",
    )
    monkeypatch.setattr(cwr, "widen_existing_columns_sa", real)
    assert captured, result.error
    return captured


def _widen_with_writer_evidence(monkeypatch, captured) -> list[str]:
    """SQL Server NVARCHAR+INT shape, using the types the writer just computed."""
    return _run_nvarchar_and_qty_widen(
        monkeypatch,
        source_types=captured["source_types"],
        source_type_authority=captured["source_type_authority"],
        source_data_rows=captured.get("source_data_rows"),
        source_row_index=captured.get("source_row_index"),
    )


def test_write_mapped_rows_query_integer_keeps_qty_int(tmp_path, monkeypatch) -> None:
    """A query INTEGER arrives as BIGINT via ddl_carrier_type and must not ALTER qty."""
    from services.type_system import ddl_carrier_type

    assert ddl_carrier_type("INTEGER") == "BIGINT"
    captured = _capture_writer_widen(
        tmp_path, monkeypatch, qty_declared="INTEGER", qty_values=["1", "2", "5"]
    )
    assert captured["source_type_authority"]["qty"] == "inferred", captured["source_type_authority"]
    assert captured["source_types"]["qty"] == "BIGINT"
    log = _widen_with_writer_evidence(monkeypatch, captured)
    text = "\n".join(log)
    assert "NVARCHAR(MAX)" in text, log
    assert not any("qty" in stmt.lower() for stmt in log), log


def test_write_mapped_rows_catalog_bigint_still_widens_qty(tmp_path, monkeypatch) -> None:
    captured = _capture_writer_widen(
        tmp_path, monkeypatch, qty_declared="BIGINT", qty_values=["1", "2", "5"]
    )
    assert captured["source_type_authority"]["qty"] == "catalog", captured["source_type_authority"]
    log = _widen_with_writer_evidence(monkeypatch, captured)
    text = "\n".join(log).upper()
    assert "NVARCHAR(MAX)" in text, log
    assert "QTY" in text and "BIGINT" in text, log


def test_write_mapped_rows_integral_past_int32_still_widens_qty(tmp_path, monkeypatch) -> None:
    captured = _capture_writer_widen(
        tmp_path, monkeypatch, qty_declared="INTEGER", qty_values=["1", "3000000000.0"]
    )
    assert captured["source_type_authority"]["qty"] == "inferred"
    log = _widen_with_writer_evidence(monkeypatch, captured)
    text = "\n".join(log).upper()
    assert "QTY" in text and "BIGINT" in text, log


def test_duckdb_widen_is_one_alter_action() -> None:
    """DuckDB rejects a second ALTER action; its type change keeps NOT NULL."""
    import duckdb

    from connectors.column_widen_restore import restate_column_ddl

    con = duckdb.connect()
    con.execute("CREATE TABLE w (amount DECIMAL(6,2) NOT NULL, note VARCHAR(5))")
    for col, typ, nullable in (("amount", "DECIMAL(12,2)", False), ("note", "VARCHAR(40)", True)):
        sql = restate_column_ddl(
            "duckdb", "main", "w", col, typ, nullable=nullable, collation="", existing_type=typ
        )
        assert sql.upper().count("ALTER COLUMN") == 1, sql
        con.execute(sql)
    cols = dict(con.execute(
        "SELECT column_name, is_nullable FROM information_schema.columns WHERE table_name = 'w'"
    ).fetchall())
    assert cols == {"amount": "NO", "note": "YES"}
