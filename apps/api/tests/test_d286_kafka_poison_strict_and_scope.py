"""D286 review — strict mode refuses reader poison; the decode scope gaps.

Review of 720560bc4 (reviewer probes ``test_adv_d286.py``):

* strict: a binary poison message mid-topic finished green with 6 rows
  written, 1 quarantined and the group committed to offset 7. The reader's
  rejects never met the strict policy the writers use. Strict now fails the
  run before the page writes, records the poison in the quarantine ledger and
  commits no offset; lenient still quarantines and continues
  (``test_d286_kafka_binary_poison_is_quarantined`` covers lenient x both
  kinds).
* a non-UTF-8 value starting with 0x00 with no registry configured raised
  SchemaRegistryError in plan and run. It is poison now.
* a non-UTF-8 key landed lossily (``decode("utf-8", "replace")``). The record
  is poison now, its key kept exactly as base64 with ``_kafka_key_encoding``.
* a UTF-8 JSON object with a BOM was quarantined. The BOM is stripped.
* an all-poison topic failed "Source table is empty" and quarantined nothing;
  an incremental tick whose new messages were all poison passed as a green
  no-op with nothing quarantined and the group stuck behind them. Both now
  quarantine every message and fail naming them.
* a quarantined binary row keeps its exact bytes through the replay path.

Kafka message headers are not read by the connector at all (no support added
here). Engine e2e: real reader, bridge, quarantine and offset commit against
``tests.helpers.fake_kafka.FakeBroker`` into SQLite.
"""

from __future__ import annotations

import base64
import json
import sqlite3
import uuid
from collections import namedtuple

import pytest

from connectors.confluent_schema_registry import UndecodableKafkaValue, decode_kafka_value
from connectors.kafka_debezium_bridge import kafka_message_meta, kafka_value_to_row
from src.transfer.engine import UniversalTransferEngine
from tests.helpers.fake_kafka import FakeBroker
from tests.test_d286_kafka_binary_poison_is_quarantined import _request, broker  # noqa: F401

_BINARY = b"\xff\xfe\x00binary"
_TEXT = b"{not json at all"
_MAGIC = b"\x00\x00\x00\x00\x07\xff\xfebinary"
_BAD_KEY = b"\xff\xfekey"
_CFG = {"host": "127.0.0.1", "port": 9092}

_Msg = namedtuple("_Msg", "topic partition offset key")


def _good(i: int) -> str:
    return json.dumps({"id": i, "name": f"n{i}"})


def _topic(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:8]}"


def _maps(schema: dict) -> list[dict]:
    return [{"source": k, "target": k} for k in sorted(schema)]


def _run(topic, dst, schema, *, mode="full_refresh_append", validation_mode="lenient"):
    job_id = uuid.uuid4().hex[:24]
    res = UniversalTransferEngine().execute_tracked(
        _request(topic, dst, mode=mode, mappings=_maps(schema), validation_mode=validation_mode),
        job_id,
    )
    return res, job_id


def _dst_rows(dst: str) -> list[tuple]:
    try:
        with sqlite3.connect(dst) as conn:
            return conn.execute("SELECT * FROM dst").fetchall()
    except sqlite3.OperationalError:  # the table was never created
        return []


def _dst_ids(dst: str) -> list[int]:
    with sqlite3.connect(dst) as conn:
        return sorted(int(r[0]) for r in conn.execute("SELECT id FROM dst"))


def _poison(job_id: str) -> list[dict]:
    from services.quarantine_dlq import quarantine_details_from_dlq

    return [d for d in quarantine_details_from_dlq(job_id) if "poison" in str(d.get("reason"))]


def _committed(broker, topic) -> dict:  # noqa: F811
    return {
        (tp.topic, tp.partition): off
        for offs in broker.groups.values()
        for tp, off in offs.items()
        if tp.topic == topic
    }


# -- strict: poison fails the run, writes nothing, commits nothing ----------


@pytest.mark.parametrize("poison", [_BINARY, _TEXT], ids=["non_utf8", "text"])
@pytest.mark.parametrize("mode", ["full_refresh_append", "incremental_append"])
def test_strict_reader_poison_fails_writes_nothing_commits_nothing(broker, tmp_path, poison, mode):  # noqa: F811
    from connectors.kafka_reader import infer_topic_schema

    topic = _topic("d286s")
    for i in range(1, 4):
        broker.produce(topic, _good(i))
    broker.produce(topic, poison)
    for i in range(4, 7):
        broker.produce(topic, _good(i))
    schema, _n, _w = infer_topic_schema(_CFG, topic)
    dst = str(tmp_path / "dst.db")

    res, job_id = _run(topic, dst, schema, mode=mode, validation_mode="strict")

    assert res.success is False
    assert "Kafka reader rejected 1" in str(res.error), res.error
    assert "strict error policy blocks partial write" in str(res.error), res.error
    assert _dst_rows(dst) == []
    assert _committed(broker, topic) == {}
    # The poison is in the quarantine ledger, exactly, so it can be inspected.
    q = _poison(job_id)
    assert len(q) == 1, q
    raw = q[0]["row"]["_kafka_value"]
    assert (base64.b64decode(raw) if poison == _BINARY else raw.encode()) == poison
    assert str(q[0]["row"]["_kafka_offset"]) == "3"


def test_strict_refusal_is_the_writers_strict_policy():
    """The reader's rejects go through ``reject_on_strict_policy``: strict
    refuses, lenient (quarantine) lets the run continue."""
    from types import SimpleNamespace

    from src.transfer.stream_db_chunk import _refuse_kafka_poison_under_strict

    rejects = [{"row": {"_kafka_value": "{x", "_kafka_offset": "3"}, "reason": "kafka poison message: non-JSON"}]
    with pytest.raises(ValueError, match="strict error policy blocks partial write"):
        _refuse_kafka_poison_under_strict(SimpleNamespace(stream_error_policy="fail"), rejects)
    _refuse_kafka_poison_under_strict(SimpleNamespace(stream_error_policy="quarantine"), rejects)
    _refuse_kafka_poison_under_strict(SimpleNamespace(stream_error_policy="fail"), [])


# -- 0x00-led binary with no registry: poison, not a plan/run failure -------


def test_magic_byte_binary_without_registry_is_poison():
    out = decode_kafka_value(_MAGIC)
    assert isinstance(out, UndecodableKafkaValue) and bytes(out) == _MAGIC
    row = kafka_value_to_row(_MAGIC, meta={"topic": "t", "partition": 0, "offset": 3, "key": None})
    assert "schema id 7" in row["_kafka_poison"] and "no schema_registry_url" in row["_kafka_poison"]
    assert base64.b64decode(row["_kafka_value"]) == _MAGIC
    assert row["_kafka_value_encoding"] == "base64"


def test_magic_byte_binary_without_registry_is_quarantined_e2e(broker, tmp_path):  # noqa: F811
    from connectors.kafka_reader import infer_topic_schema

    topic = _topic("d286m")
    for i in range(1, 4):
        broker.produce(topic, _good(i))
    broker.produce(topic, _MAGIC)
    for i in range(4, 7):
        broker.produce(topic, _good(i))
    schema, _n, _w = infer_topic_schema(_CFG, topic)  # used to raise SchemaRegistryError
    dst = str(tmp_path / "dst.db")

    res, job_id = _run(topic, dst, schema)

    assert res.success is True, res.error
    assert _dst_ids(dst) == [1, 2, 3, 4, 5, 6]
    q = _poison(job_id)
    assert len(q) == 1 and base64.b64decode(q[0]["row"]["_kafka_value"]) == _MAGIC, q
    assert _committed(broker, topic) == {(topic, 0): 7}


# -- non-UTF-8 key: never lossy ---------------------------------------------


def test_non_utf8_key_is_kept_exactly_and_marks_the_record_poison():
    meta = kafka_message_meta(_Msg("t", 0, 4, _BAD_KEY))
    assert base64.b64decode(meta["key"]) == _BAD_KEY
    assert meta["key_encoding"] == "base64"
    row = kafka_value_to_row(_good(9).encode(), meta=meta)
    assert row["_kafka_poison"] == "non-UTF-8 Kafka key"
    assert row["_kafka_key_encoding"] == "base64"
    assert "�" not in json.dumps(row, ensure_ascii=False)
    # A UTF-8 key is unchanged and carries no marker.
    ok = kafka_message_meta(_Msg("t", 0, 5, "клю́ч".encode()))
    assert ok["key"] == "клю́ч" and "key_encoding" not in ok


def test_non_utf8_key_is_quarantined_not_landed_lossily(broker, tmp_path):  # noqa: F811
    from connectors.kafka_reader import infer_topic_schema

    topic = _topic("d286k")
    for i in range(1, 4):
        broker.produce(topic, _good(i), key=f"k{i}")
    broker.produce(topic, _good(9), key=_BAD_KEY)
    schema, _n, _w = infer_topic_schema(_CFG, topic)
    dst = str(tmp_path / "dst.db")

    res, job_id = _run(topic, dst, schema)

    assert res.success is True, res.error
    with sqlite3.connect(dst) as conn:
        keys = [r[0] for r in conn.execute("SELECT _kafka_key FROM dst ORDER BY id")]
    assert keys == ["k1", "k2", "k3"]
    q = _poison(job_id)
    assert len(q) == 1, q
    assert base64.b64decode(q[0]["row"]["_kafka_key"]) == _BAD_KEY
    assert q[0]["row"]["_kafka_key_encoding"] == "base64"
    assert q[0]["row"]["name"] == "n9"  # the value itself is kept with it


# -- UTF-8 BOM: an encoding signature, not poison ---------------------------


def test_bom_prefixed_json_object_decodes():
    assert decode_kafka_value(b'\xef\xbb\xbf{"id": 99, "name": "bom"}') == {"id": 99, "name": "bom"}
    assert decode_kafka_value('﻿{"id": 1}') == {"id": 1}


def test_bom_prefixed_json_object_lands(broker, tmp_path):  # noqa: F811
    from connectors.kafka_reader import infer_topic_schema

    topic = _topic("d286b")
    for i in range(1, 4):
        broker.produce(topic, _good(i))
    broker.produce(topic, b'\xef\xbb\xbf{"id": 99, "name": "bom"}')
    schema, _n, _w = infer_topic_schema(_CFG, topic)
    dst = str(tmp_path / "dst.db")

    res, job_id = _run(topic, dst, schema)

    assert res.success is True, res.error
    assert _dst_ids(dst) == [1, 2, 3, 99]
    assert _poison(job_id) == []


# -- all poison: quarantined and reported, never "empty" or a green no-op ---


def test_all_poison_topic_is_quarantined_and_named(broker, tmp_path):  # noqa: F811
    from connectors.kafka_reader import infer_topic_schema

    topic = _topic("d286a")
    for i in range(1, 5):
        broker.produce(topic, bytes([0xFF, i]) * 4)
    schema, _n, warning = infer_topic_schema(_CFG, topic)
    assert schema == {}
    assert "undecodable poison" in warning and "no samples yet" not in warning, warning
    dst = str(tmp_path / "dst.db")

    res, job_id = _run(topic, dst, schema)

    assert res.success is False
    assert "Source table is empty" not in str(res.error)
    assert "All 4 row(s) were quarantined" in str(res.error), res.error
    assert res.row_accounting.get("rows_read") == 4, res.row_accounting
    assert res.row_accounting.get("rows_quarantined") == 4, res.row_accounting
    assert len(_poison(job_id)) == 4
    assert _dst_rows(dst) == []
    assert _committed(broker, topic) == {}


def test_incremental_tick_of_only_poison_is_not_a_green_no_op(broker, tmp_path):  # noqa: F811
    from connectors.kafka_reader import infer_topic_schema

    topic = _topic("d286t")
    for i in range(1, 4):
        broker.produce(topic, _good(i))
    schema, _n, _w = infer_topic_schema(_CFG, topic)
    dst = str(tmp_path / "dst.db")
    first, _ = _run(topic, dst, schema, mode="incremental_append")
    assert first.success is True, first.error
    assert _committed(broker, topic) == {(topic, 0): 3}

    broker.produce(topic, _BINARY)
    broker.produce(topic, _TEXT)
    res, job_id = _run(topic, dst, schema, mode="incremental_append")

    assert res.success is False
    assert "All 2 row(s) were quarantined" in str(res.error), res.error
    assert res.row_accounting.get("rows_read") == 2, res.row_accounting
    assert len(_poison(job_id)) == 2
    assert _dst_ids(dst) == [1, 2, 3]
    assert _committed(broker, topic) == {(topic, 0): 3}


# -- replay: the exact bytes survive the quarantine round trip --------------


@pytest.fixture
def plain_broker(monkeypatch):
    """FakeBroker with the engine's real (memory) job store, which the
    quarantine routes read."""
    return FakeBroker().install(monkeypatch)


def test_quarantined_binary_row_round_trips_through_replay(plain_broker, tmp_path):
    from fastapi.testclient import TestClient

    from connectors.kafka_reader import infer_topic_schema
    from src.main import app

    topic = _topic("d286r")
    for i in range(1, 4):
        plain_broker.produce(topic, _good(i))
    plain_broker.produce(topic, _BINARY)
    schema, _n, _w = infer_topic_schema(_CFG, topic)
    dst = str(tmp_path / "dst.db")
    res = UniversalTransferEngine().execute(
        _request(topic, dst, mode="full_refresh_append", mappings=_maps(schema))
    )
    assert res.success is True, res.error

    client = TestClient(app)
    got = client.get(f"/api/v1/connectors/jobs/{res.job_id}/quarantine")
    assert got.status_code == 200, got.text
    body = got.json()
    (detail,) = body["quarantine"]
    row = detail["row"]
    assert base64.b64decode(row["_kafka_value"]) == _BINARY
    assert row["_kafka_value_encoding"] == "base64"
    assert row["_kafka_key"] is None  # NULL, not the text "None"
    assert body["dest_dlq"]["rows_written"] == 1
    with sqlite3.connect(dst) as conn:
        (stored,) = conn.execute("SELECT * FROM dst_df_quarantine").fetchall()
    assert "//4AYmluYXJ5" in "".join(str(c) for c in stored)

    # Replaying the stored payload as-is refuses: undecodable bytes have no
    # mapped column to land in, and an all-NULL row is the defect D286 closed.
    replay = client.post(
        f"/api/v1/connectors/jobs/{res.job_id}/quarantine/replay", json={"rows": [detail]}
    )
    assert replay.status_code == 409, replay.text
    assert "_kafka_value" in replay.json()["detail"]
    assert _dst_ids(dst) == [1, 2, 3]
    after = client.get(f"/api/v1/connectors/jobs/{res.job_id}/quarantine").json()
    assert after["open_count"] == 1
    (kept,) = after["quarantine"]
    assert base64.b64decode(kept["row"]["_kafka_value"]) == _BINARY
    assert kept["row"]["_kafka_value_encoding"] == "base64"
