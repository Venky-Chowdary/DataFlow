"""DW-D451: document and key-value floats auto-create as IEEE, not fixed decimal.

A Qdrant / DynamoDB / Redis ``ratio`` is a JSON number or a DynamoDB ``N``.
The sample page used to type it as bare ``DECIMAL``, and create-new then
landed MySQL/MariaDB ``DECIMAL(38,15)``, SQL Server ``DECIMAL(38,10)`` and
Oracle ``NUMBER(38,10)``. A binary64 expansion needs more scale than that
floor, so the writer quarantined the row (``decimal does not fit``) even
though ``DOUBLE`` / ``FLOAT`` / ``BINARY_DOUBLE`` would have held it.

BR-05: no silent precision loss. A written scale, a fraction a double cannot
spell, or an integer past ±2^53 stays DECIMAL and is never joined up to FLOAT.
BR-06: scale is preserved or disclosed. ``1000.00`` does not become ``1000.0``.
Every source row is written, quarantined with a reason, or explicitly filtered.
An existing destination ``DECIMAL`` column is not retyped.
"""

from __future__ import annotations

import json
import sys
from decimal import Decimal
from pathlib import Path

import pytest

_API = Path(__file__).resolve().parents[1]
if str(_API) not in sys.path:
    sys.path.insert(0, str(_API))

from connectors.dynamodb_reader import infer_logical_from_native  # noqa: E402
from connectors.writer_common import fits_decimal  # noqa: E402
from services.type_coercion import is_lossy_coercion  # noqa: E402
from services.type_system import create_new_mapping_target_type  # noqa: E402

# Thirty ratios the way a document store holds them: JSON numbers, including
# short values, a reciprocal, and a tiny power of ten. Several need more than
# 10 or 15 fractional digits when written as decimal text.
_RATIOS = [i / 7 for i in range(30)]
_RATIO_TEXT = [str(v) for v in _RATIOS]
# Exact decimal binary64 cannot spell back. Rule 11: do not pass it through float.
_EXACT = Decimal("99999999999.999999")
_WIDE = Decimal("1.123456789012345678901234567890")


def _float_stamp(source_type: str, dest: str, source_db: str) -> str:
    return create_new_mapping_target_type(
        source_type, dest, source_db=source_db
    ).upper().replace(" ", "")


_CREATE_NEW = {
    "mysql": "DOUBLE",
    "mariadb": "DOUBLE",
    "sqlserver": "FLOAT",
    "oracle": "BINARY_DOUBLE",
}


def test_float_expansion_does_not_fit_the_fixed_decimal_floor():
    """The rows QA saw quarantined are the ones this floor cannot store."""
    assert sum(fits_decimal(text, 38, 10) for text in _RATIO_TEXT) < 30
    assert sum(fits_decimal(text, 38, 15) for text in _RATIO_TEXT) < 30
    assert fits_decimal(str(_WIDE), 38, 10) is False


def test_dynamodb_fractional_n_that_a_float_spells_is_float():
    assert infer_logical_from_native(Decimal("1.5")) == "FLOAT"
    assert infer_logical_from_native(Decimal(str(_RATIOS[3]))) == "FLOAT"
    assert infer_logical_from_native(3.0) == "FLOAT"
    assert infer_logical_from_native(Decimal("3")) == "INTEGER"
    assert infer_logical_from_native(5) == "INTEGER"
    # A written scale stays decimal (BR-06). A double would drop the zeros.
    assert infer_logical_from_native(Decimal("1000.00")) == "DECIMAL"
    assert infer_logical_from_native(Decimal("2000.50")) == "DECIMAL"
    # A fraction binary64 cannot spell stays an exact decimal (BR-05).
    assert infer_logical_from_native(_EXACT) == "DECIMAL"
    assert infer_logical_from_native(_WIDE) == "DECIMAL"


def test_dynamodb_ratio_auto_create_is_ieee_on_every_fixed_decimal_engine():
    carrier = infer_logical_from_native(Decimal(str(_RATIOS[1])))
    assert carrier == "FLOAT"
    for dest, expected in _CREATE_NEW.items():
        assert _float_stamp(carrier, dest, "dynamodb") == expected
    # The exact decimal is not relabelled as float, so the scale-loss rule
    # still applies on the fixed floor.
    assert infer_logical_from_native(_WIDE) == "DECIMAL"
    mysql = create_new_mapping_target_type("DECIMAL", "mysql", source_db="dynamodb")
    assert "DECIMAL" in mysql.upper()


def _qdrant_collection(monkeypatch):
    body = {
        "result": {
            "points": [
                {
                    "id": i + 1,
                    "payload": {
                        "id": i + 1,
                        "ratio": _RATIOS[i],
                        "qty": i + 1,
                        "label": f"r{i}",
                    },
                }
                for i in range(30)
            ],
            "next_page_offset": None,
        }
    }
    # Inject the exact fraction as raw JSON so it is not rewritten by float.
    raw = json.dumps(body)
    raw = raw.replace(
        '"qty": 2,',
        '"qty": 2, "wide": 1.123456789012345678901234567890,',
        1,
    )
    info = {
        "result": {
            "points_count": 30,
            "payload_schema": {},
            "config": {"params": {"vectors": {"size": 4, "distance": "Cosine"}}},
        }
    }

    class _Resp:
        def __init__(self, status, text):
            self.status_code = status
            self.text = text
            self.content = text.encode()

        def json(self):
            return json.loads(self.text)

    class _Sess:
        def get(self, url, **_k):
            return _Resp(200, json.dumps(info))

        def post(self, url, **_k):
            return _Resp(200, raw)

    monkeypatch.setattr(
        "connectors.qdrant_reader.qdrant_rest",
        lambda _cfg: (_Sess(), "http://qdrant.test:6333", {}),
    )
    monkeypatch.setattr(
        "connectors.qdrant_writer.qdrant_rest",
        lambda _cfg: (_Sess(), "http://qdrant.test:6333", {}),
    )


def test_qdrant_ratio_scroll_types_float_and_auto_creates_ieee(monkeypatch):
    _qdrant_collection(monkeypatch)
    from connectors.qdrant_reader import read_points_batch
    from services.schema_introspect import _introspect_qdrant

    batch, _nxt = read_points_batch(
        cfg={"host": "qdrant.test"}, collection="docs", limit=50
    )
    native = (batch.meta or {}).get("native_types") or {}
    assert native.get("ratio") == "FLOAT"
    assert native.get("qty") == "INTEGER"
    assert str(native.get("wide") or "").upper().startswith("DECIMAL")
    assert len(batch.rows) == 30

    info = _introspect_qdrant(host="qdrant.test", table="docs")
    by_name = {c["name"]: c["inferred_type"] for c in info["columns"]}
    assert by_name["ratio"] == "FLOAT"
    assert by_name["qty"] == "INTEGER"
    assert str(by_name["wide"]).upper().startswith("DECIMAL")
    for dest, expected in _CREATE_NEW.items():
        assert _float_stamp(by_name["ratio"], dest, "qdrant") == expected


def test_redis_json_ratio_types_float(monkeypatch):
    docs = {
        f"k{i}": json.dumps({"id": i, "ratio": _RATIOS[i], "qty": i})
        for i in range(30)
    }
    # One key carries a fraction binary64 cannot spell.
    raw_wide = docs["k1"][:-1] + ', "wide": 1.123456789012345678901234567890}'
    docs["k1"] = raw_wide

    class _Client:
        def scan(self, cursor=0, match="*", count=100):
            return 0, [key.encode() for key in docs]

        def type(self, key):
            return b"string"

        def get(self, key):
            name = key.decode() if isinstance(key, bytes) else key
            return docs[name]

        def close(self):
            return None

    monkeypatch.setattr(
        "connectors.redis_reader._redis_client", lambda *_a, **_k: _Client()
    )
    from connectors.redis_reader import read_keys_batch

    batch, _state = read_keys_batch(
        cfg={"host": "127.0.0.1"}, pattern="k*", limit=50, known_total_rows=30
    )
    native = (batch.meta or {}).get("native_types") or {}
    assert native.get("ratio") == "FLOAT"
    assert native.get("qty") == "INTEGER"
    assert str(native.get("wide") or "").upper().startswith("DECIMAL")
    assert len(batch.rows) == 30
    for dest, expected in _CREATE_NEW.items():
        assert _float_stamp(native["ratio"], dest, "redis") == expected


def test_adapter_keeps_the_reader_number_over_its_decimal_text():
    """Preview and Map both read the batch. String inference must not win."""
    from src.transfer.adapters import _pack_source_read

    class _Batch:
        meta = {
            "document_number_carriers": True,
            "native_types": {
                "ratio": "FLOAT",
                "qty": "INTEGER",
                "wide": "DECIMAL",
            },
        }
        total_rows = 1

    _records, _headers, schema = _pack_source_read(
        [],
        ["ratio", "qty", "wide", "label"],
        {
            "ratio": "DECIMAL(8,6)",
            "qty": "DECIMAL",
            "wide": "DECIMAL(30,20)",
            "label": "VARCHAR",
        },
        batch=_Batch(),
    )
    assert schema["ratio"] == "FLOAT"
    assert schema["qty"] == "INTEGER"
    assert schema["wide"] == "DECIMAL"
    assert schema["label"] == "VARCHAR"


def test_existing_decimal_column_is_not_retyped_and_stays_lossy():
    """An operator's DECIMAL column keeps the scale-loss rule."""
    from services.mapping_pipeline import run_mapping_pipeline

    result = run_mapping_pipeline(
        ["ratio"],
        ["ratio"],
        source_schemas=[
            {"name": "ratio", "inferred_type": "FLOAT", "samples": _RATIO_TEXT[:8]}
        ],
        target_schemas=[{"name": "ratio", "inferred_type": "DECIMAL(10,2)"}],
        destination_db_type="mysql",
        source_db_type="qdrant",
        destination_table_exists=True,
        use_llm=False,
    )
    mapping = result["mappings"][0]
    assert "DECIMAL" in str(mapping["target_type"]).upper()
    assert "DOUBLE" not in str(mapping["target_type"]).upper()
    assert is_lossy_coercion(
        "FLOAT",
        "DECIMAL(10,2)",
        dest_db="mysql",
        source_db="qdrant",
        dest_table_exists=True,
    )


def test_exact_only_votes_do_not_resolve_to_float():
    """BR-05. Any exact-only value keeps DECIMAL. A double must not round it."""
    from services.type_lattice import document_field_carriers, decimal_envelope
    from services.type_system import parse_numeric_precision_scale

    cases = [
        [Decimal("1000.00"), Decimal("2000.50")],
        [Decimal("1.10"), Decimal("1.55")],
        [Decimal("99999999999.999999"), 1.5],
        [2**70, 1.5],
    ]
    for values in cases:
        carrier = document_field_carriers([{"v": v} for v in values])["v"]
        assert not carrier.upper().startswith("FLOAT"), (values, carrier)
        assert carrier.upper().startswith("DECIMAL"), (values, carrier)
        envelope = decimal_envelope(values)
        precision, scale = parse_numeric_precision_scale(envelope)
        assert precision is not None and scale is not None, envelope
        for value in values:
            assert fits_decimal(value, precision, scale), (value, envelope)


def test_whole_python_floats_stay_float_across_a_later_fraction():
    """Run 1 samples 3.0/4.0/6.0. Run 2 adds 2.5. The type does not flip to BIGINT."""
    from services.type_lattice import document_field_carriers

    run1 = [{"ratio": 3.0}, {"ratio": 4.0}, {"ratio": 6.0}]
    assert document_field_carriers(run1)["ratio"] == "FLOAT"
    run2 = run1 + [{"ratio": 2.5}]
    assert document_field_carriers(run2)["ratio"] == "FLOAT"
    from connectors.sql_bind import coerce_float_wire

    # The FLOAT column accepts the later fraction. It is not refused as an integer.
    assert coerce_float_wire(3.0, ddl_type="DOUBLE", engine="mysql") == 3.0
    assert coerce_float_wire(2.5, ddl_type="DOUBLE", engine="mysql") == 2.5
    # A declared payload schema is the type, not the sample.
    from services.type_lattice import apply_document_number_carriers

    stamped = apply_document_number_carriers(
        {"ratio": "FLOAT"}, {"ratio": "INTEGER"}
    )
    assert stamped["ratio"] == "INTEGER"


def test_json_number_text_uses_the_same_lattice():
    """Kafka JSON and JSON/JSONL text go through infer_column, not a second rule."""
    from services.schema_inference import infer_column

    # CSV text keeps the written decimal. SQL create-new is what becomes FLOAT.
    assert infer_column(["0.14285714285714285"])["logical_type"].startswith("DECIMAL")
    assert create_new_mapping_target_type(
        "DECIMAL(17,17)", "mysql", samples=["0.14285714285714285"], source_db="csv"
    ) == "DOUBLE"
    assert infer_column(["1.5"], json_numbers=True)["logical_type"] == "FLOAT"
    mixed = infer_column(
        ["99999999999.999999", "1.5"], json_numbers=True
    )["logical_type"]
    assert mixed.startswith("DECIMAL"), mixed
    assert fits_decimal("99999999999.999999", 17, 6)
    assert fits_decimal("1.5", 17, 6)


def test_nonfinite_floats_quarantine_where_the_engine_cannot_store_them():
    """MySQL, MariaDB, SQL Server, Oracle, Teradata and Sybase quarantine NaN."""
    from connectors.sql_bind import coerce_float_wire

    for engine, ddl in (
        ("mysql", "DOUBLE"),
        ("mariadb", "DOUBLE"),
        ("sqlserver", "FLOAT"),
        ("oracle", "BINARY_DOUBLE"),
        ("teradata", "FLOAT"),
        ("sybase", "FLOAT"),
    ):
        for value in (float("nan"), float("inf"), float("-inf"), "NaN", "Infinity"):
            with pytest.raises(ValueError, match="non-finite"):
                coerce_float_wire(value, ddl_type=ddl, engine=engine)


@pytest.mark.parametrize("source_db", ["qdrant", "dynamodb", "redis"])
def test_each_source_float_stamp_is_ieee(source_db):
    for dest, expected in _CREATE_NEW.items():
        assert _float_stamp("FLOAT", dest, source_db) == expected


def _sized(carrier: str) -> tuple[int, int]:
    from services.type_system import parse_numeric_precision_scale

    precision, scale = parse_numeric_precision_scale(carrier)
    assert precision is not None and scale is not None, carrier
    return precision, scale


def test_mixed_exact_and_float_decimal_holds_the_float_spelling():
    """A float beside ``1000.00`` is not the create-new DECIMAL floor.

    The floor (38,15) or (38,10) quarantines ``0.14285714285714285``. The
    sized DECIMAL holds the exact literal and that float's shortest spelling.
    """
    from services.type_lattice import decimal_envelope, document_field_notes

    values = [Decimal("1000.00"), 1.5, 0.14285714285714285]
    carrier = decimal_envelope(values)
    assert carrier.startswith("DECIMAL"), carrier
    precision, scale = _sized(carrier)
    for value in values:
        assert fits_decimal(value, precision, scale), (value, carrier)
    # Past the portable cap the column is TEXT and the plan says so.
    overflow = [Decimal("1e-300"), Decimal("99999999999.999999")]
    assert decimal_envelope(overflow) == "TEXT"
    notes = document_field_notes([{"amount": v} for v in overflow])
    assert "TEXT" in notes["amount"]
    assert "BR-05" in notes["amount"]


def test_dynamodb_mixed_page_sizes_the_decimal(monkeypatch):
    from connectors.dynamodb_reader import read_table_batch

    items = [
        {"amount": {"N": "1000.00"}},
        {"amount": {"N": "1.5"}},
        {"amount": {"N": "0.14285714285714285"}},
    ]

    class _Client:
        def scan(self, **_kwargs):
            return {"Items": items}

    monkeypatch.setattr(
        "connectors.dynamodb_reader.boto3_client", lambda *_a, **_k: _Client()
    )
    batch, _next = read_table_batch(cfg={}, table="t", limit=10)
    carrier = batch.meta["native_types"]["amount"]
    assert carrier.startswith("DECIMAL("), carrier
    precision, scale = _sized(carrier)
    for value in ("1000.00", "1.5", "0.14285714285714285"):
        assert fits_decimal(value, precision, scale), (value, carrier)


def test_decimal128_is_exact_even_when_a_double_spells_it():
    """A declared exact type never votes FLOAT (BR-05)."""
    from bson.decimal128 import Decimal128

    from services.schema_introspect import mongodb_bson_column_types
    from services.type_lattice import envelope_for, observed_number_carrier

    assert observed_number_carrier(Decimal128("1.5")) == "DECIMAL"
    assert observed_number_carrier(Decimal128("0.01")) == "DECIMAL"
    assert mongodb_bson_column_types(
        [{"amount": Decimal128("0.01")}, {"amount": Decimal128("12345.6789")}]
    )["amount"] == "DECIMAL"
    assert mongodb_bson_column_types([{"amount": Decimal128("1.5")}])["amount"] == "DECIMAL"
    # A float-spellable Dynamo N / plain Decimal is still FLOAT (DW-D451).
    # The written scale and an unspellable fraction stay exact.
    assert observed_number_carrier(Decimal("1.5")) == "FLOAT"
    assert observed_number_carrier(Decimal("1000.00")) == "DECIMAL"
    assert envelope_for([Decimal("99999999999.999999")]).carrier().startswith("DECIMAL")


def test_mongo_sentinel_does_not_leave_a_bare_decimal():
    """48 exact decimals, one float, and ``N/A`` size the DECIMAL to the float."""
    from bson.decimal128 import Decimal128

    from connectors.sql_bind import coerce_decimal_wire
    from services.schema_introspect import mongodb_bson_column_types

    docs = [{"amount": Decimal128("1000.00")} for _ in range(48)]
    docs.append({"amount": 0.14285714285714285})
    docs.append({"amount": "N/A"})
    carrier = mongodb_bson_column_types(docs)["amount"]
    assert carrier.startswith("DECIMAL("), carrier
    precision, scale = _sized(carrier)
    assert fits_decimal(Decimal("1000.00"), precision, scale)
    assert fits_decimal(0.14285714285714285, precision, scale)
    coerce_decimal_wire(0.14285714285714285, ddl_type=carrier, engine="mysql")
    with pytest.raises(ValueError):
        coerce_decimal_wire(
            0.14285714285714285, ddl_type="DECIMAL(38,15)", engine="mysql"
        )


def test_mongo_double_and_decimal128_share_one_sized_decimal():
    from services.schema_introspect import _mongodb_types_with_notes

    class Decimal128:
        def __init__(self, text: str):
            self._text = text

        def to_decimal(self):
            return Decimal(self._text)

    types, _notes = _mongodb_types_with_notes([
        {"amount": Decimal128("1000.00")},
        {"amount": 1.5},
        {"amount": 0.14285714285714285},
    ])
    carrier = types["amount"]
    assert carrier.startswith("DECIMAL("), carrier
    precision, scale = _sized(carrier)
    for value in (Decimal("1000.00"), 1.5, 0.14285714285714285):
        assert fits_decimal(value, precision, scale), (value, carrier)


def test_kafka_mixed_numbers_and_infer_topic_schema(monkeypatch):
    """``infer_topic_schema`` sees a float. A JSON string ``1.5`` is FLOAT."""
    from connectors.kafka_reader import (
        _kafka_column_types,
        _records_to_batch,
        infer_topic_schema,
    )
    from services.schema_inference import infer_column

    native, _decisions = _kafka_column_types([
        {"amount": Decimal("1000.00")},
        {"amount": 1.5},
        {"amount": 0.14285714285714285},
    ])
    carrier = native["amount"]
    assert carrier.startswith("DECIMAL("), carrier
    precision, scale = _sized(carrier)
    assert fits_decimal(Decimal("1000.00"), precision, scale)
    assert fits_decimal(1.5, precision, scale)
    assert fits_decimal(0.14285714285714285, precision, scale)
    pure, _ = _kafka_column_types([{"ratio": 1.5}, {"ratio": 2.5}])
    assert pure["ratio"] == "DOUBLE"

    # The string fallback runs only when the batch has no native types.
    from connectors.base import ReadBatch

    fallback = ReadBatch(
        headers=["ratio", "qty"],
        rows=[["1.5", "3"], ["2.5", "3e9"]],
        offset=0,
        total_rows=2,
        meta={},
    )

    def _sample(**_kwargs):
        return fallback

    monkeypatch.setattr("connectors.kafka_reader.sample_topic_batch", _sample)
    monkeypatch.setattr(
        "connectors.kafka_reader.read_topic_to_end",
        lambda **_kwargs: (fallback, True),
    )
    schema, native_out, _warning = infer_topic_schema(cfg={}, topic="t")
    # A Kafka JSON string ``1.5`` is FLOAT under json_numbers.
    assert schema["ratio"] == "FLOAT"
    assert native_out["ratio"] == "FLOAT"
    assert schema["qty"] == "BIGINT"
    assert infer_column(["1.5"], json_numbers=True)["logical_type"] == "FLOAT"


_REFUSED_TILES = [
    "azure_database_for_mysql",
    "amazon_rds_mysql",
    "aurora_mysql",
    "amazon_rds_mariadb",
    "sql_server",
    "azure_sql",
    "amazon_rds_sql_server",
    "tidb",
    "singlestore",
    "planetscale",
    "sybase",
    "oracle",
    "teradata",
    "db2",
]
_STORED_TILES = [
    "postgresql",
    "timescaledb",
    "alloydb",
    "amazon_rds_postgresql",
    "redshift",
    "snowflake",
    "bigquery",
    "clickhouse",
    "databricks",
    "duckdb",
]


@pytest.mark.parametrize("engine", _REFUSED_TILES)
def test_hosted_sql_tiles_refuse_nan(engine):
    from connectors.sql_bind import coerce_float_wire

    with pytest.raises(ValueError, match="NaN"):
        coerce_float_wire(float("nan"), ddl_type="DOUBLE", engine=engine)


@pytest.mark.parametrize("engine", _STORED_TILES)
def test_ieee_engines_keep_nan(engine):
    import math

    from connectors.sql_bind import coerce_float_wire

    bound = coerce_float_wire(float("nan"), ddl_type="DOUBLE", engine=engine)
    assert math.isnan(bound)
