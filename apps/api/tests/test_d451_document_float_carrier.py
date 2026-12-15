"""DW-D451: document and key-value floats auto-create as IEEE, not fixed decimal.

A Qdrant / DynamoDB / Redis ``ratio`` is a JSON number or a DynamoDB ``N``.
The sample page used to type it as bare ``DECIMAL``, and create-new then
landed MySQL/MariaDB ``DECIMAL(38,15)``, SQL Server ``DECIMAL(38,10)`` and
Oracle ``NUMBER(38,10)``. A binary64 expansion needs more scale than that
floor, so the writer quarantined the row (``decimal does not fit``) even
though ``DOUBLE`` / ``FLOAT`` / ``BINARY_DOUBLE`` would have held it.

Rules: docs/migration-rules.md §1 (the carrier must hold every source value)
and §11 (an exact decimal that binary64 cannot spell stays decimal; it is
not rounded through float). An existing destination ``DECIMAL`` column is
not retyped: float→decimal stays lossy and the scale-loss quarantine still
names the column.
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
    assert infer_logical_from_native(Decimal("2000.50")) == "FLOAT"
    assert infer_logical_from_native(Decimal("3")) == "INTEGER"
    assert infer_logical_from_native(5) == "INTEGER"
    # Integral value with a written scale is still a decimal (money scale).
    assert infer_logical_from_native(Decimal("1000.00")) == "DECIMAL"
    # A fraction binary64 cannot spell stays an exact decimal.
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
    assert native.get("wide") == "DECIMAL"
    assert len(batch.rows) == 30

    info = _introspect_qdrant(host="qdrant.test", table="docs")
    by_name = {c["name"]: c["inferred_type"] for c in info["columns"]}
    assert by_name["ratio"] == "FLOAT"
    assert by_name["qty"] == "INTEGER"
    assert by_name["wide"] == "DECIMAL"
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
    assert native.get("wide") == "DECIMAL"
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


@pytest.mark.parametrize("source_db", ["qdrant", "dynamodb", "redis"])
def test_each_source_float_stamp_is_ieee(source_db):
    for dest, expected in _CREATE_NEW.items():
        assert _float_stamp("FLOAT", dest, source_db) == expected
