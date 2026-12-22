"""DW-D453: SQL Server NVARCHAR(MAX) stays an Oracle NCLOB on later runs.

Run 1 creates NCLOB. Oracle introspection used to report that column as TEXT,
and run 2 then blocked "fidelity collapse long_txt NVARCHAR(MAX)" against the
type Datawrap had just chosen. The read-back keeps NCLOB, and that pair is
preserving. A plain CLOB is not: its character set is the database character
set, and an unmeasured one decides nothing. A sized NVARCHAR into a short
VARCHAR2 still collapses. A code-page VARCHAR into the existing NCLOB widens.
"""

from __future__ import annotations

from sqlalchemy.dialects import oracle

from connectors.generic_sql import _sa_type_for_logical
from services.reversibility_types import type_pair
from services.schema_drift import widened_dest_carrier
from services.schema_introspect_enterprise import (
    _oracle_clob_carrier,
    _oracle_database_charset,
    _oracle_to_logical,
)
from services.type_coercion import is_lossy_coercion
from services.type_system import create_new_mapping_target_type


def _oracle_lossy(source: str, target: str) -> bool:
    return is_lossy_coercion(
        source,
        target,
        source_db="sqlserver",
        dest_db="oracle",
        dest_table_exists=True,
    )


def _oracle_ddl(carrier: str) -> str:
    return str(
        _sa_type_for_logical(carrier, "oracle", "oracle").compile(dialect=oracle.dialect())
    )


def test_nvarchar_max_is_created_as_nclob():
    assert create_new_mapping_target_type("NVARCHAR(MAX)", "oracle") == "NCLOB"
    # The plan stamp is not the CREATE. sa.UnicodeText compiles to CLOB on
    # Oracle, which is what rounds 96-98 wrote for NVARCHAR(MAX).
    assert _oracle_ddl("NVARCHAR(MAX)") == "NCLOB"
    assert _oracle_ddl("NCLOB") == "NCLOB"
    assert _oracle_ddl("CLOB") == "CLOB"
    assert _oracle_ddl("TEXT") == "CLOB"


def test_oracle_lob_readback_keeps_clob_and_nclob():
    assert _oracle_to_logical("NCLOB") == "NCLOB"
    assert _oracle_to_logical("CLOB") == "CLOB"
    assert _oracle_to_logical("nclob") == "NCLOB"


def test_run2_does_not_collapse_nvarchar_max_onto_the_nclob_it_created():
    read_back = _oracle_to_logical("NCLOB")
    assert read_back == "NCLOB"
    assert not _oracle_lossy("NVARCHAR(MAX)", read_back)
    assert not _oracle_lossy("NVARCHAR(MAX)", read_back)


class _CharsetConn:
    def __init__(self, value: str | None, *, fail: bool = False):
        self.value = value
        self.fail = fail

    def execute(self, _statement):
        if self.fail:
            from sqlalchemy.exc import SQLAlchemyError

            raise SQLAlchemyError("ORA-00942: table or view does not exist")
        return self

    def fetchone(self):
        if self.value is None:
            return None
        return (self.value,)


def test_unmeasured_clob_and_bounded_varchar2_still_collapse():
    assert _oracle_lossy("NVARCHAR(MAX)", "CLOB")
    assert type_pair("NVARCHAR(MAX)", "CLOB", dest_db="oracle", source_db="sqlserver")[1] == "charset"
    assert _oracle_lossy("NVARCHAR(MAX)", "VARCHAR2(100)")
    assert _oracle_lossy("NVARCHAR(MAX)", "VARCHAR2(4000 CHAR)")
    # A declared full-Unicode database character set is a measurement.
    assert not _oracle_lossy("NVARCHAR(MAX)", "CLOB CHARACTER SET AL32UTF8")


def test_measured_al32utf8_clob_passes_and_a_code_page_clob_still_blocks():
    measured = _oracle_database_charset(_CharsetConn("AL32UTF8"))
    assert measured == "AL32UTF8"
    live = _oracle_clob_carrier(_oracle_to_logical("CLOB"), measured)
    assert live == "CLOB CHARACTER SET AL32UTF8"
    assert _oracle_to_logical(live) == live
    assert not _oracle_lossy("NVARCHAR(MAX)", live)

    code_page = _oracle_clob_carrier("CLOB", _oracle_database_charset(_CharsetConn("WE8MSWIN1252")))
    assert code_page == "CLOB CHARACTER SET WE8MSWIN1252"
    assert _oracle_lossy("NVARCHAR(MAX)", code_page)

    # Oracle UTF8 is CESU-8, not AL32UTF8. It does not hold every scalar.
    cesu = _oracle_clob_carrier("CLOB", _oracle_database_charset(_CharsetConn("UTF8")))
    assert _oracle_lossy("NVARCHAR(MAX)", cesu)

    unread = _oracle_database_charset(_CharsetConn(None, fail=True))
    assert unread == ""
    assert _oracle_clob_carrier("CLOB", unread) == "CLOB"
    assert _oracle_lossy("NVARCHAR(MAX)", "CLOB")
    # NCLOB is already the national LOB. The database character set is not its.
    assert _oracle_clob_carrier("NCLOB", "AL32UTF8") == "NCLOB"


def test_charset_read_failure_leaves_oracle_introspection_ok_with_plain_clob():
    """A non-SQLAlchemy NLS failure must not fail the Oracle catalog read."""
    from types import SimpleNamespace
    from unittest.mock import MagicMock, patch

    from services.schema_introspect_enterprise import _introspect_oracle

    class _Rows:
        def __init__(self, rows):
            self._rows = rows

        def fetchall(self):
            return self._rows

    def execute(stmt, params=None):
        sql = str(stmt).upper()
        if "NLS_CHARACTERSET" in sql or "NLS_DATABASE_PARAMETERS" in sql:
            raise RuntimeError("NLS_DATABASE_PARAMETERS is not readable")
        if "FROM ALL_TAB_COL" in sql:
            return _Rows([
                ("ID", "NUMBER", 10, 0, "N", None, None, "NO", "NO", None, None),
                ("LONG_TXT", "CLOB", None, None, "Y", None, None, "NO", "NO", None, None),
            ])
        return _Rows([])

    conn = MagicMock()
    conn.execute.side_effect = execute
    engine = MagicMock()
    engine.connect.return_value.__enter__.return_value = conn
    with (
        patch("connectors.generic_sql._engine", return_value=engine),
        patch(
            "services.sql_object_identity.resolve_object_identity",
            return_value=SimpleNamespace(exists=True, table="JOBS", schema="APP"),
        ),
        patch(
            "services.schema_introspect_enterprise._oracle_fetch_unique_keys",
            return_value={
                "primary_key_columns": ["ID"],
                "unique_keys": [],
                "primary_key_observed": True,
            },
        ),
    ):
        result = _introspect_oracle(
            host="h", port=1521, database="ORCL", username="APP", password="p",
            schema="APP", connection_string="", table="JOBS", strict_namespace=True,
        )
    assert result["ok"] is True
    types = {col["name"]: col["inferred_type"] for col in result["columns"]}
    assert types["LONG_TXT"] == "CLOB"
    assert _oracle_lossy("NVARCHAR(MAX)", types["LONG_TXT"])


def test_single_byte_varchar_into_an_existing_nclob_is_a_widen():
    for source in ("VARCHAR(MAX)", "VARCHAR(8000)"):
        assert not _oracle_lossy(source, "NCLOB"), source
        assert type_pair(source, "NCLOB", dest_db="oracle", source_db="sqlserver")[1] == "widen"
    # The live NCLOB stays NCLOB. The widen does not rewrite it as VARCHAR.
    assert widened_dest_carrier("NCLOB", "VARCHAR(MAX)") == "NCLOB"
    assert widened_dest_carrier("NCLOB", "VARCHAR(8000)") == "NCLOB"
