"""Enterprise introspect fidelity for specialty + parametric types.

Proves INTERVAL / GEOGRAPHY / VECTOR / DECIMAL(p,s) survive logical mapping
from PostgreSQL ``format_type``, MySQL ``column_type``, and Snowflake DDL —
never silently collapsed to TEXT when the engine declared a richer type.
"""

from __future__ import annotations

from services.schema_introspect import _mysql_to_logical, _pg_to_logical, _sf_to_logical


def test_pg_preserves_interval_geography_vector_dims():
    assert _pg_to_logical("interval") == "INTERVAL"
    assert _pg_to_logical("interval day to second") == "INTERVAL DAY TO SECOND"
    assert _pg_to_logical("interval year to month") == "INTERVAL YEAR TO MONTH"
    assert _pg_to_logical("geometry") == "GEOMETRY"
    assert _pg_to_logical("geography(Point,4326)") == "GEOGRAPHY(Point,4326)"
    assert _pg_to_logical("geometry(Point,4326)") == "GEOMETRY(Point,4326)"
    assert _pg_to_logical("vector(1536)") == "VECTOR(1536)"
    assert _pg_to_logical("halfvec(768)") == "VECTOR(768)"
    assert _pg_to_logical("vector") == "VECTOR"


def test_pg_redshift_super_varbyte_not_collapsed_to_text():
    assert _pg_to_logical("super") == "JSON"
    assert _pg_to_logical("varbyte") == "BINARY"
    assert _pg_to_logical("varbyte(65535)") == "BINARY"


def test_pg_preserves_decimal_precision_scale():
    assert _pg_to_logical("numeric(38,18)") == "DECIMAL(38,18)"
    assert _pg_to_logical("decimal(20,4)") == "DECIMAL(20,4)"
    assert _pg_to_logical("numeric") == "DECIMAL"


def test_pg_mysql_bq_sf_preserve_ieee_float():
    from services.schema_introspect import _bq_to_logical, _sample_logical_type

    # Width-preserving IEEE carriers (never collapse DOUBLE→bare FLOAT).
    assert _pg_to_logical("double precision") == "DOUBLE PRECISION"
    assert _pg_to_logical("real") == "REAL"
    assert _pg_to_logical("float8") == "DOUBLE PRECISION"
    assert _pg_to_logical("numeric") == "DECIMAL"
    assert _mysql_to_logical("double") == "DOUBLE"
    # MySQL FLOAT is IEEE-32; the bare FLOAT keyword means IEEE-64 on
    # PostgreSQL/SQL Server/Snowflake, so the width is named explicitly.
    assert _mysql_to_logical("float") == "FLOAT32"
    assert _mysql_to_logical("decimal(10,2)") == "DECIMAL(10,2)"
    assert _bq_to_logical("FLOAT64") == "FLOAT64"
    # BIGNUMERIC stays distinct from NUMERIC/DECIMAL (76,38 vs 38,9 contract).
    assert _bq_to_logical("BIGNUMERIC") == "BIGNUMERIC"
    # Snowflake FLOAT / FLOAT8 / DOUBLE are one IEEE-64 type — naming the width
    # keeps a 32-bit destination from being invented from the spelling.
    assert _sf_to_logical("FLOAT") == "DOUBLE"
    assert _sf_to_logical("FLOAT8") == "DOUBLE"
    assert _sf_to_logical("NUMBER(38,10)") == "DECIMAL(38,10)"
    assert _sample_logical_type(1.5) == "DOUBLE"
    assert _sample_logical_type(3) == "INTEGER"
    assert _sample_logical_type(5_000_000_000) == "BIGINT"


def test_pg_does_not_classify_interval_as_text():
    assert _pg_to_logical("interval") != "TEXT"
    assert _pg_to_logical("user-defined") == "TEXT"  # unknown UDT stays text


def test_mysql_preserves_decimal_and_geometry():
    assert _mysql_to_logical("decimal(28,12)") == "DECIMAL(28,12)"
    assert _mysql_to_logical("numeric(10,2)") == "DECIMAL(10,2)"
    assert _mysql_to_logical("geometry") == "GEOGRAPHY"
    assert _mysql_to_logical("point") == "GEOGRAPHY"
    assert _mysql_to_logical("tinyint(1)") == "BOOLEAN"


def test_snowflake_preserves_vector_and_number():
    assert _sf_to_logical("VECTOR(FLOAT, 768)") == "VECTOR(FLOAT, 768)"
    assert _sf_to_logical("GEOGRAPHY") == "GEOGRAPHY"
    # Wide zero-scale stays DECIMAL — never signed BIGINT overflow.
    assert _sf_to_logical("NUMBER(38,0)") == "DECIMAL(38,0)"
    assert _sf_to_logical("NUMBER(38,18)") == "DECIMAL(38,18)"


def test_oracle_preserves_number_scale_and_ieee_float():
    from services.schema_introspect import _oracle_to_logical

    assert _oracle_to_logical("NUMBER(12,4)") == "DECIMAL(12,4)"
    assert _oracle_to_logical("NUMBER(38,0)") == "DECIMAL(38,0)"
    # Zero-scale ≤18 digits → BIGINT carrier (never INT32 invent).
    assert _oracle_to_logical("NUMBER(10,0)") == "BIGINT"
    assert _oracle_to_logical("BINARY_DOUBLE") == "BINARY_DOUBLE"
    assert _oracle_to_logical("BINARY_FLOAT") == "BINARY_FLOAT"
    assert _oracle_to_logical("FLOAT") == "FLOAT"
    assert _oracle_to_logical("DATE") == "TIMESTAMP"  # Oracle DATE is datetime
    assert _oracle_to_logical("INTERVAL DAY TO SECOND") == "INTERVAL DAY TO SECOND"
    assert _oracle_to_logical("INTERVAL YEAR TO MONTH") == "INTERVAL YEAR TO MONTH"
    assert _oracle_to_logical("SDO_GEOMETRY") == "SDO_GEOMETRY"
    assert _oracle_to_logical("VARCHAR2") == "TEXT"


def test_sqlserver_preserves_decimal_and_float():
    from services.schema_introspect import _sqlserver_to_logical

    assert _sqlserver_to_logical("decimal(18,4)") == "DECIMAL(18,4)"
    assert _sqlserver_to_logical("numeric(10,0)") == "BIGINT"
    # SQL Server FLOAT is IEEE-64 — stamp DOUBLE polarity (never pretend FLOAT32).
    assert _sqlserver_to_logical("float") == "DOUBLE"
    assert _sqlserver_to_logical("real") == "REAL"
    assert _sqlserver_to_logical("money") == "MONEY"
    assert _sqlserver_to_logical("smallmoney") == "SMALLMONEY"
    assert _sqlserver_to_logical("bit") == "BOOLEAN"
    assert _sqlserver_to_logical("uniqueidentifier") == "UUID"
    assert _sqlserver_to_logical("datetime2") == "TIMESTAMP_NTZ"
    assert _sqlserver_to_logical("geography") == "GEOGRAPHY"
    assert _sqlserver_to_logical("geometry") == "GEOMETRY"
    assert _sqlserver_to_logical("varbinary") == "BINARY"
    assert _sqlserver_to_logical("json") == "JSON"


def test_mysql_bigint_unsigned_not_signed_integer():
    """UNSIGNED BIGINT exceeds signed 64-bit — DECIMAL carrier (Airbyte-class fidelity)."""
    from services.type_system import ddl_type, normalize_logical_type

    for raw in ("bigint unsigned", "bigint(20) unsigned", "BIGINT UNSIGNED"):
        logical = _mysql_to_logical(raw)
        assert logical == "BIGINT UNSIGNED", raw
        assert normalize_logical_type(logical) == "decimal"
        pg_ddl = ddl_type("postgresql", logical).upper()
        assert "NUMERIC" in pg_ddl or "DECIMAL" in pg_ddl
        assert ddl_type("snowflake", logical).upper().startswith("NUMBER")


def test_bq_sf_specialty_carriers_not_text():
    from services.schema_introspect import _bq_to_logical

    assert _bq_to_logical("BYTES") == "BINARY"
    assert _bq_to_logical("JSON") == "JSON"
    assert _bq_to_logical("GEOGRAPHY") == "GEOGRAPHY"
    assert _bq_to_logical("TIME") == "TIME"
    assert _bq_to_logical("DATETIME") == "TIMESTAMP_NTZ"
    assert _bq_to_logical("TIMESTAMP") == "TIMESTAMPTZ"
    assert _bq_to_logical("RECORD") == "STRUCT"
    assert _bq_to_logical("NUMERIC", precision=38, scale=9) == "DECIMAL(38,9)"
    assert _sf_to_logical("VARIANT") == "JSON"
    assert _sf_to_logical("OBJECT") == "JSON"
    assert _sf_to_logical("ARRAY") == "ARRAY"
    assert _sf_to_logical("BINARY") == "BINARY"
    assert _sf_to_logical("BINARY", character_maximum_length=16) == "BINARY(16)"
    assert _sf_to_logical("BINARY(16)") == "BINARY(16)"
    assert _sf_to_logical("TIME") == "TIME"
    assert _sf_to_logical("TIME", datetime_precision=3) == "TIME(3)"
    assert _sf_to_logical("TEXT", character_maximum_length=50) == "VARCHAR(50)"
    assert _sf_to_logical("NUMBER", numeric_precision=10, numeric_scale=2) == "DECIMAL(10,2)"
    # Wave 71: keep Snowflake LTZ/TZ carriers (do not collapse to TIMESTAMPTZ).
    assert _sf_to_logical("TIMESTAMP_TZ") == "TIMESTAMP_TZ"
    assert _sf_to_logical("TIMESTAMP_LTZ") == "TIMESTAMP_LTZ"
    assert _sf_to_logical("TIMESTAMP_NTZ") == "TIMESTAMP_NTZ"


def test_tz_polarity_introspect_and_ddl():
    """TIMESTAMPTZ vs TIMESTAMP must survive introspect → create-new DDL."""
    from services.schema_introspect import (
        _mysql_to_logical,
        _oracle_to_logical,
        _pg_to_logical,
        _sqlserver_to_logical,
    )
    from services.type_system import ddl_type

    assert _pg_to_logical("timestamp with time zone") == "TIMESTAMPTZ"
    assert _pg_to_logical("timestamp without time zone") == "TIMESTAMP_NTZ"
    assert _pg_to_logical("timestamptz") == "TIMESTAMPTZ"
    # Bare MySQL DATETIME/TIMESTAMP are fsp 0, not the create-new DATETIME(6).
    assert _mysql_to_logical("timestamp") == "TIMESTAMPTZ(0)"
    assert _mysql_to_logical("datetime") == "TIMESTAMP_NTZ(0)"
    assert _mysql_to_logical("datetime(6)") == "TIMESTAMP_NTZ(6)"
    assert _sqlserver_to_logical("datetimeoffset") == "TIMESTAMP_TZ"
    assert _sqlserver_to_logical("datetime2") == "TIMESTAMP_NTZ"
    assert _oracle_to_logical("TIMESTAMP WITH TIME ZONE") == "TIMESTAMP_TZ"
    assert _oracle_to_logical("TIMESTAMP WITH LOCAL TIME ZONE") == "TIMESTAMP_LTZ"
    assert _oracle_to_logical("TIMESTAMP(6)") == "TIMESTAMP_NTZ(6)"
    assert _oracle_to_logical("TIMESTAMP(7) WITH TIME ZONE") == "TIMESTAMP_TZ(7)"
    assert _oracle_to_logical("TIMESTAMP(7) WITH LOCAL TIME ZONE") == "TIMESTAMP_LTZ(7)"

    assert ddl_type("postgresql", "TIMESTAMPTZ") == "TIMESTAMPTZ"
    assert ddl_type("postgresql", "TIMESTAMP_NTZ") == "TIMESTAMP"
    # Bare TIMESTAMP is wall-clock NTZ — never invent TIMESTAMPTZ on create-new.
    assert ddl_type("postgresql", "TIMESTAMP") == "TIMESTAMP"
    # PG TIMESTAMPTZ ≈ Snowflake TIMESTAMP_LTZ (Openflow / Airbyte #80914).
    assert ddl_type("snowflake", "TIMESTAMPTZ") == "TIMESTAMP_LTZ"
    assert ddl_type("snowflake", "TIMESTAMP_TZ") == "TIMESTAMP_TZ"
    assert ddl_type("snowflake", "TIMESTAMP_NTZ") == "TIMESTAMP_NTZ"
    # Cross-engine TIMESTAMPTZ does not fit MySQL TIMESTAMP's 1970..2038 window.
    assert ddl_type("mysql", "TIMESTAMPTZ").upper().startswith("DATETIME")
    from services.source_engine_scope import bind_source_engine

    # MySQL introspect reads its own timestamp as aware, so a same-engine
    # copy keeps TIMESTAMP(6).
    with bind_source_engine("mysql"):
        assert ddl_type("mysql", "TIMESTAMPTZ").upper().startswith("TIMESTAMP")
    assert ddl_type("mysql", "TIMESTAMP_NTZ").upper().startswith("DATETIME")
    assert ddl_type("redshift", "TIMESTAMPTZ") == "TIMESTAMPTZ"
    assert ddl_type("redshift", "TIMESTAMP_NTZ") == "TIMESTAMP"
    assert ddl_type("bigquery", "TIMESTAMPTZ") == "TIMESTAMP"
    assert ddl_type("bigquery", "TIMESTAMP_NTZ") == "DATETIME"
    assert ddl_type("sqlserver", "TIMESTAMPTZ") == "DATETIMEOFFSET"
    assert ddl_type("sqlserver", "TIMESTAMP_NTZ") == "DATETIME2(7)"


def test_pg_hstore_point_not_text():
    assert _pg_to_logical("hstore") == "HSTORE"
    assert _pg_to_logical("point") == "POINT"
    assert _pg_to_logical("inet") == "INET"
    assert _pg_to_logical("pg_lsn") == "PG_LSN"
    assert _pg_to_logical("oid") == "OID"
    assert _pg_to_logical("lseg") == "LSEG"
    assert _pg_to_logical("jsonb") == "JSONB"


def test_elasticsearch_decimal_ddl_is_honest_keyword():
    """scaled_float without scaling_factor is invalid — keyword preserves decimal strings."""
    from services.type_system import ddl_type

    assert ddl_type("elasticsearch", "DECIMAL") == "keyword"
    assert ddl_type("elasticsearch", "FLOAT") == "double"


def test_sqlalchemy_float_not_collapsed_to_decimal():
    """generic_sql reflection must not rewrite IEEE float as decimal."""
    import sqlalchemy as sa

    from connectors.generic_sql import _logical_type_from_sa

    assert _logical_type_from_sa(sa.Float()) == "float"
    assert _logical_type_from_sa(sa.Double()) == "float"
    assert _logical_type_from_sa(sa.Numeric(12, 4)) == "DECIMAL(12,4)"


def test_mysql_datetime_stamps_declared_physical_not_lattice():
    """Dest Map must restore DATETIME(6), not ship TIMESTAMP_NTZ(6)."""
    from services.schema_introspect import (
        _mysql_catalog_physical,
        _mysql_to_logical,
        attach_declared_catalog_type,
    )
    from src.transfer.adapters_introspect import _columns_schema_meta

    logical = _mysql_to_logical("datetime(6)")
    assert logical == "TIMESTAMP_NTZ(6)"
    col = {"name": "ts_utc", "inferred_type": logical}
    attach_declared_catalog_type(
        col, _mysql_catalog_physical("datetime(6)"), dest_db="mysql"
    )
    assert col["declared_type"].upper().startswith("DATETIME(6)")
    assert col.get("logical_translated") is True

    types, *_ = _columns_schema_meta([col], physical_carriers=True)
    assert types["ts_utc"].upper().startswith("DATETIME(6)")
    source_types, *_ = _columns_schema_meta([col], physical_carriers=False)
    assert source_types["ts_utc"] == "TIMESTAMP_NTZ(6)"


def test_mysql_tinyint1_does_not_flip_dest_to_physical():
    from services.schema_introspect import (
        _mysql_catalog_physical,
        _mysql_to_logical,
        attach_declared_catalog_type,
    )
    from src.transfer.adapters_introspect import _columns_schema_meta

    logical = _mysql_to_logical("tinyint(1)")
    col = {"name": "flag", "inferred_type": logical}
    attach_declared_catalog_type(
        col, _mysql_catalog_physical("tinyint(1)"), dest_db="mysql"
    )
    types, *_ = _columns_schema_meta([col], physical_carriers=True)
    assert types["flag"] == logical


def test_pg_and_sqlserver_temporal_lattice_restore_physical():
    from services.schema_introspect import attach_declared_catalog_type
    from src.transfer.adapters_introspect import _columns_schema_meta

    pg = {"name": "ts", "inferred_type": "TIMESTAMP_NTZ(6)"}
    attach_declared_catalog_type(
        pg, "timestamp(6) without time zone", dest_db="postgresql"
    )
    pg_types, *_ = _columns_schema_meta([pg], physical_carriers=True)
    assert "TIMESTAMP" in pg_types["ts"].upper()
    assert "TIMESTAMP_NTZ" not in pg_types["ts"].upper()

    mssql = {"name": "ts", "inferred_type": "TIMESTAMP_NTZ(6)"}
    attach_declared_catalog_type(mssql, "datetime2(6)", dest_db="sqlserver")
    ms_types, *_ = _columns_schema_meta([mssql], physical_carriers=True)
    assert "DATETIME2" in ms_types["ts"].upper()