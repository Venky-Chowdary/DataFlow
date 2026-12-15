"""DW-D468: a recurring SQL Server → MySQL sync must see DATETIME(6).

Run 1 creates MySQL ``DATETIME(6)`` for ``datetime2(7)`` and loads. Run 2
reflects that column. MySQL's ``fsp`` was dropped, so the column read as bare
``DATETIME`` (fractional seconds 0) and the sync blocked on a non-zero 7th
digit. PostgreSQL's reflected timestamp is already microseconds, so the same
loss is not a whole-second narrowing.
"""

from __future__ import annotations

from sqlalchemy.dialects import mssql, mysql, postgresql

from connectors.generic_sql import _logical_type_from_sa
from services.decision_kernel.type_invent import temporal_precision_would_narrow

_SEVENTH = "2024-01-02 03:04:05.1234567"


def test_mysql_datetime_fsp_survives_reflection():
    assert _logical_type_from_sa(mysql.DATETIME(fsp=6)) == "DATETIME(6)"
    assert _logical_type_from_sa(mysql.TIMESTAMP(fsp=6)) == "timestamp_ntz(6)"
    assert _logical_type_from_sa(mysql.TIME(fsp=6)) == "TIME(6)"
    # Legacy SQL Server DATETIME and a bare DateTime keep their old spelling.
    assert _logical_type_from_sa(mssql.DATETIME()) == "DATETIME"
    assert _logical_type_from_sa(mysql.DATETIME()) == "DATETIME"
    import sqlalchemy as sa

    assert _logical_type_from_sa(sa.DateTime(timezone=False)) == "timestamp_ntz"
    assert _logical_type_from_sa(sa.DateTime(timezone=True)) == "timestamptz"


def test_reread_datetime6_matches_postgres_on_a_seventh_digit():
    """Unmeasured, neither engine blocks. A real 7th digit is the same verdict."""
    mysql_live = _logical_type_from_sa(mysql.DATETIME(fsp=6))
    pg_live = _logical_type_from_sa(postgresql.TIMESTAMP(precision=6))
    assert mysql_live == "DATETIME(6)"
    assert pg_live == "timestamp_ntz(6)"
    assert temporal_precision_would_narrow(
        "DATETIME2(7)", mysql_live, dest_db="mysql"
    ) is False
    assert temporal_precision_would_narrow(
        "DATETIME2(7)", pg_live, dest_db="postgresql"
    ) is False
    # The old reflection (bare DATETIME) blocked even with no sample.
    assert temporal_precision_would_narrow(
        "DATETIME2(7)", "DATETIME", dest_db="mysql"
    ) is True
    measured = [_SEVENTH]
    mysql_narrow = temporal_precision_would_narrow(
        "DATETIME2(7)", mysql_live, dest_db="mysql", population=measured
    )
    pg_narrow = temporal_precision_would_narrow(
        "DATETIME2(7)", "TIMESTAMP(6)", dest_db="postgresql", population=measured
    )
    assert mysql_narrow is False and pg_narrow is False
