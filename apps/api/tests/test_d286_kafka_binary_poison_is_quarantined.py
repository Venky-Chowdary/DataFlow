"""D286 — a non-UTF-8 Kafka message is poison, quarantined like ``{not json``.

Verify sweep (4871b9699): ``b"\\xff\\xfe\\x00binary"`` in a 14-message topic
landed as a row with id/name NULL and a new ``_kafka_value_b64`` column that
held *hex*, records_transferred=14, run green. ``decode_kafka_value`` turned
undecodable bytes into ``{"_kafka_value_b64": data.hex()}`` and
``kafka_value_to_row`` accepted any dict as a data row. The connector offers no
raw-bytes value mode, so the value is now flagged poison and takes the same
rejected-rows path as text poison: quarantined with its raw payload
(``_kafka_value``, base64 of the exact bytes, encoding stated in
``_kafka_value_encoding``), counted, never written as a row.

Engine e2e: the real reader, Debezium bridge, quarantine and offset commit
against ``tests.helpers.fake_kafka.FakeBroker`` into a SQLite destination.
"""

from __future__ import annotations

import base64
import json
import os
import sqlite3
import uuid

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

import src.transfer.engine as engine_mod  # noqa: E402
from connectors.kafka_debezium_bridge import kafka_value_to_row  # noqa: E402
from src.transfer.engine import UniversalTransferEngine  # noqa: E402
from src.transfer.models import EndpointConfig, TransferRequest  # noqa: E402
from tests.helpers.fake_kafka import FakeBroker  # noqa: E402
from tests.test_property2_golden_path_never_blocked import _FakeMongo  # noqa: E402

_BINARY = b"\xff\xfe\x00binary"
_TEXT = b"{not json at all"


class _Mongo(_FakeMongo):
    def update_job_fields(self, job_id, fields, **_kw):
        self.jobs.setdefault(job_id, {}).update(fields or {})
        return True


@pytest.fixture
def broker(monkeypatch):
    fake = FakeBroker().install(monkeypatch)
    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: _Mongo())
    return fake


def test_binary_value_decodes_to_a_poison_row_with_its_raw_bytes():
    meta = {"topic": "t", "partition": 0, "offset": 6, "key": None}
    row = kafka_value_to_row(_BINARY, meta=dict(meta))
    assert row["_kafka_poison"] == "non-UTF-8 Kafka message"
    assert base64.b64decode(row["_kafka_value"]) == _BINARY
    assert row["_kafka_value_encoding"] == "base64"
    assert "_kafka_value_b64" not in row and "id" not in row
    assert row["_kafka_offset"] == 6


def test_text_poison_row_is_unchanged():
    row = kafka_value_to_row(_TEXT, meta={"topic": "t", "partition": 0, "offset": 13, "key": None})
    assert row["_kafka_poison"] == "non-JSON Kafka message"
    assert row["_kafka_value"] == "{not json at all"
    assert "_kafka_value_encoding" not in row


def test_utf8_json_still_decodes_to_a_data_row():
    row = kafka_value_to_row(json.dumps({"id": 1, "name": "東京"}).encode())
    assert row == {"id": 1, "name": "東京"}


def _request(topic, dst_db, *, mode, mappings, validation_mode="lenient"):
    return TransferRequest(
        source=EndpointConfig(kind="database", format="kafka", host="127.0.0.1", port=9092,
                              table=topic, database=topic),
        destination=EndpointConfig(kind="database", format="sqlite", database=dst_db, table="dst"),
        mappings=mappings,
        sync_mode=mode,
        skip_preflight=True,
        validation_mode=validation_mode,
    )


@pytest.mark.parametrize("mode", ["full_refresh_append", "incremental_append"])
@pytest.mark.parametrize("poison", [_BINARY, _TEXT], ids=["non_utf8", "text"])
def test_poison_mid_topic_is_quarantined_and_13_rows_land(broker, tmp_path, mode, poison):
    from connectors.kafka_reader import infer_topic_schema
    from services.quarantine_dlq import quarantine_details_from_dlq

    topic = f"d286_{uuid.uuid4().hex[:8]}"
    for i in range(1, 7):
        broker.produce(topic, json.dumps({"id": i, "name": f"n{i}"}))
    broker.produce(topic, poison)
    for i in range(7, 14):
        broker.produce(topic, json.dumps({"id": i, "name": f"n{i}"}))

    schema, _native, _warn = infer_topic_schema({"host": "127.0.0.1", "port": 9092}, topic)
    assert not {c for c in schema if c.startswith("_kafka_value") or c == "_kafka_poison"}, schema
    dst = str(tmp_path / "dst.db")
    job_id = uuid.uuid4().hex[:24]
    res = UniversalTransferEngine().execute_tracked(
        _request(topic, dst, mode=mode, mappings=[{"source": k, "target": k} for k in sorted(schema)]),
        job_id,
    )

    assert res.success is True, res.error
    assert res.records_transferred == 13
    assert res.row_accounting.get("rows_quarantined") == 1, res.row_accounting
    assert res.row_accounting.get("balanced") is True, res.row_accounting
    with sqlite3.connect(dst) as conn:
        cols = [r[1] for r in conn.execute("PRAGMA table_info(dst)")]
        ids = sorted(int(r[0]) for r in conn.execute("SELECT id FROM dst"))
    assert ids == list(range(1, 14)), ids
    assert not [c for c in cols if c.startswith("_kafka_value") or c == "_kafka_poison"], cols

    q = [d for d in quarantine_details_from_dlq(job_id) if "poison" in str(d.get("reason"))]
    assert len(q) == 1, q
    raw = q[0]["row"]["_kafka_value"]
    if poison == _BINARY:
        assert base64.b64decode(raw) == poison
    else:
        assert raw == poison.decode()
    assert str(q[0]["row"]["_kafka_offset"]) == "6"
    # Accepted run: the group commits past all 14, the poison included (quarantined).
    assert broker.group_offsets(broker.only_group(topic)) == {(topic, 0): 14}
