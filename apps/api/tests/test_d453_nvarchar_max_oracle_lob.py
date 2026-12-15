"""DW-D453: SQL Server NVARCHAR(MAX) stays an Oracle LOB on later runs.

Run 1 creates NCLOB. Oracle introspection used to report that column as TEXT,
and run 2 then blocked "fidelity collapse long_txt NVARCHAR(MAX)" against the
type Datawrap had just chosen. The read-back keeps CLOB/NCLOB, and neither
pair is a charset collapse. A sized NVARCHAR into a short VARCHAR2 still is.
"""

from __future__ import annotations

from services.schema_introspect_enterprise import _oracle_to_logical
from services.type_coercion import is_lossy_coercion
from services.type_system import create_new_mapping_target_type


def test_nvarchar_max_is_created_as_nclob():
    assert create_new_mapping_target_type("NVARCHAR(MAX)", "oracle") == "NCLOB"


def test_oracle_lob_readback_keeps_clob_and_nclob():
    assert _oracle_to_logical("NCLOB") == "NCLOB"
    assert _oracle_to_logical("CLOB") == "CLOB"
    assert _oracle_to_logical("nclob") == "NCLOB"


def test_run2_does_not_collapse_nvarchar_max_onto_the_lob_it_created():
    """The type run 2 reads is the type run 1 created, and it is preserving."""
    for physical in ("NCLOB", "CLOB"):
        read_back = _oracle_to_logical(physical)
        assert not is_lossy_coercion(
            "NVARCHAR(MAX)",
            read_back,
            source_db="sqlserver",
            dest_db="oracle",
            dest_table_exists=True,
        ), read_back
        # A second grading, the same inputs, stays preserving.
        assert not is_lossy_coercion(
            "NVARCHAR(MAX)",
            read_back,
            source_db="sqlserver",
            dest_db="oracle",
            dest_table_exists=True,
        )


def test_sized_nvarchar_into_a_short_oracle_string_still_collapses():
    assert is_lossy_coercion(
        "NVARCHAR(4000)",
        "VARCHAR2(100 CHAR)",
        source_db="sqlserver",
        dest_db="oracle",
        dest_table_exists=True,
    )
