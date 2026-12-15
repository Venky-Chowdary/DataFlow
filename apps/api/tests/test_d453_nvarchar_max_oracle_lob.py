"""DW-D453: SQL Server NVARCHAR(MAX) stays an Oracle NCLOB on later runs.

Run 1 creates NCLOB. Oracle introspection used to report that column as TEXT,
and run 2 then blocked "fidelity collapse long_txt NVARCHAR(MAX)" against the
type Datawrap had just chosen. The read-back keeps NCLOB, and that pair is
preserving. A plain CLOB is not: its character set is the database character
set, and an unmeasured one decides nothing. A sized NVARCHAR into a short
VARCHAR2 still collapses. A code-page VARCHAR into the existing NCLOB widens.
"""

from __future__ import annotations

from services.reversibility_types import type_pair
from services.schema_drift import widened_dest_carrier
from services.schema_introspect_enterprise import _oracle_to_logical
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


def test_nvarchar_max_is_created_as_nclob():
    assert create_new_mapping_target_type("NVARCHAR(MAX)", "oracle") == "NCLOB"


def test_oracle_lob_readback_keeps_clob_and_nclob():
    assert _oracle_to_logical("NCLOB") == "NCLOB"
    assert _oracle_to_logical("CLOB") == "CLOB"
    assert _oracle_to_logical("nclob") == "NCLOB"


def test_run2_does_not_collapse_nvarchar_max_onto_the_nclob_it_created():
    read_back = _oracle_to_logical("NCLOB")
    assert read_back == "NCLOB"
    assert not _oracle_lossy("NVARCHAR(MAX)", read_back)
    assert not _oracle_lossy("NVARCHAR(MAX)", read_back)


def test_unmeasured_clob_and_bounded_varchar2_still_collapse():
    assert _oracle_lossy("NVARCHAR(MAX)", "CLOB")
    assert type_pair("NVARCHAR(MAX)", "CLOB", dest_db="oracle", source_db="sqlserver")[1] == "charset"
    assert _oracle_lossy("NVARCHAR(MAX)", "VARCHAR2(100)")
    assert _oracle_lossy("NVARCHAR(MAX)", "VARCHAR2(4000 CHAR)")
    # A declared full-Unicode database character set is a measurement.
    assert not _oracle_lossy("NVARCHAR(MAX)", "CLOB CHARACTER SET AL32UTF8")


def test_single_byte_varchar_into_an_existing_nclob_is_a_widen():
    for source in ("VARCHAR(MAX)", "VARCHAR(8000)"):
        assert not _oracle_lossy(source, "NCLOB"), source
        assert type_pair(source, "NCLOB", dest_db="oracle", source_db="sqlserver")[1] == "widen"
    # The live NCLOB stays NCLOB. The widen does not rewrite it as VARCHAR.
    assert widened_dest_carrier("NCLOB", "VARCHAR(MAX)") == "NCLOB"
    assert widened_dest_carrier("NCLOB", "VARCHAR(8000)") == "NCLOB"
