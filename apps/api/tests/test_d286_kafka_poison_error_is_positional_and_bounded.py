"""D286 review — a strict Kafka poison error names the position, never the payload.

Reviewer probe: a 32 KB binary poison message under strict made the job error
quote the whole record (``row {'_kafka_value': '<base64 of the payload>' ...}``),
and redacting that text took 80 s, quadratic in its size and holding the GIL:
``_KEY_VALUE_ASSIGNMENT`` let every character of a base64/hex run start a key
match that scanned to the end of the run.

Now (a) a rejected record is named by broker position (topic, partition,
offset) or record id, never by content; (b) ``driver_sentence`` reads a bounded
slice of the driver text before any pattern runs; (c) every pattern in
``services.log_redaction`` starts only where its token starts or is bounded, so
redaction is linear; (d) end to end, a 300 KB poison message fails a strict run
quickly with a short error that holds none of the payload.
"""

from __future__ import annotations

import base64
import json
import os
import random
import sqlite3
import time
import uuid

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

from connectors.reject_row_ref import reject_row_ref  # noqa: E402
from connectors.writer_common import summarize_reject_findings  # noqa: E402
from services.error_taxonomy import driver_sentence  # noqa: E402
from services.log_redaction import redact_log_text  # noqa: E402
from src.transfer.engine import UniversalTransferEngine  # noqa: E402
from tests.test_d286_kafka_binary_poison_is_quarantined import _request, broker  # noqa: E402,F401

_MB = 1_000_000


def _shapes(n: int) -> dict[str, str]:
    raw = random.Random(7).randbytes(n)
    # The reviewer's payload: base64 of a repetitive binary message is one
    # unbroken alphanumeric run (random bytes are broken up by "+" and "/").
    run = base64.b64encode(b"\xff" + b"x" * n).decode()
    return {
        "base64": run[:n],
        "base64_random": base64.b64encode(raw).decode()[:n],
        "hex": raw.hex()[:n],
        "json": ('{"k%d": "v", ' * (n // 12 + 1))[:n],
        "kafka_row": ("row {'_kafka_value': '" + run)[:n],
        "kv_chain": ("a=" * (n // 2 + 1))[:n],
    }


def _seconds(text: str) -> float:
    start = time.perf_counter()
    redact_log_text(text)
    return time.perf_counter() - start


@pytest.mark.parametrize("shape", ["base64", "base64_random", "hex", "json", "kafka_row", "kv_chain"])
def test_redaction_is_linear_in_the_text(shape):
    # A quick probe first: the quadratic patterns took ~5 s on 16 KB of hex
    # and would take hours on 1 MB, so fail before the long measurement.
    assert _seconds(_shapes(16_000)[shape]) < 1.0
    small = min(_seconds(_shapes(_MB // 10)[shape]) for _ in range(2))
    large = _seconds(_shapes(_MB)[shape])
    # 10x the text: linear is ~10x; quadratic is ~100x. Generous for CI noise.
    assert large < 10.0, f"{shape}: {large:.2f}s for 1 MB"
    assert large < 30 * small + 0.5, f"{shape}: 100 KB {small:.3f}s, 1 MB {large:.3f}s"


def test_redaction_still_masks_secrets_next_to_a_long_run():
    blob = base64.b64encode(random.Random(1).randbytes(300_000)).decode()
    out = redact_log_text(f"{blob} password=hunter2 api_key: abcdef123456")
    assert "hunter2" not in out and "abcdef123456" not in out
    assert out.startswith(blob[:1000])


def test_driver_sentence_reads_a_bounded_slice():
    exc = RuntimeError("could not write row: " + "ab12" * (_MB // 4))
    start = time.perf_counter()
    sentence = driver_sentence(exc)
    assert time.perf_counter() - start < 2.0
    assert len(sentence) <= 221  # the limit plus its ellipsis


@pytest.mark.parametrize("row,expected", [
    ({"_kafka_topic": "orders", "_kafka_partition": 2, "_kafka_offset": 41, "_kafka_value": "x" * 9},
     "topic orders partition 2 offset 41"),
    ({"_kafka_topic": "orders", "_kafka_partition": 0, "_kafka_offset": 0}, "topic orders partition 0 offset 0"),
    ({"id": 7, "ssn": "123-45-6789"}, "id=7"),
    ({"ssn": "123-45-6789", "name": "Jane"}, "in the quarantine ledger"),
    (12, "12"),
    (None, None),
])
def test_reject_row_ref_names_position_or_id_only(row, expected):
    assert reject_row_ref(row) == expected


def test_a_long_scalar_row_ref_is_cut():
    ref = reject_row_ref("v" * 10_000)
    assert len(ref) <= 65


def test_summary_of_a_kafka_poison_reject_holds_no_payload():
    payload = base64.b64encode(b"\xff" + b"ssn=123-45-6789 " * 20_000).decode()
    details = [{
        "column": "_kafka_value", "reason": "kafka poison message: non-UTF-8 Kafka message",
        "row": {"_kafka_topic": "t", "_kafka_partition": 0, "_kafka_offset": 9,
                "_kafka_value": payload, "_kafka_poison": "non-UTF-8 Kafka message"},
    }]
    text = summarize_reject_findings(details)
    assert "topic t partition 0 offset 9" in text
    assert payload[:32] not in text and len(text) < 500


def test_strict_run_with_a_300kb_poison_fails_fast_with_no_payload(broker, tmp_path):  # noqa: F811
    topic = f"big_{uuid.uuid4().hex[:8]}"
    for i in range(1, 4):
        broker.produce(topic, json.dumps({"id": i, "name": f"n{i}"}))
    secret = b"\xff" + b"ssn=123-45-6789 " * 20_000  # 320 KB, not UTF-8
    broker.produce(topic, secret)
    dst = str(tmp_path / "dst.db")
    with sqlite3.connect(dst) as c:
        c.execute("CREATE TABLE dst (id INTEGER, name TEXT, _kafka_topic TEXT, "
                  "_kafka_partition INTEGER, _kafka_offset INTEGER, _kafka_key TEXT)")
    maps = [{"source": k, "target": k} for k in (
        "_kafka_key", "_kafka_offset", "_kafka_partition", "_kafka_topic", "id", "name")]
    start = time.monotonic()
    res = UniversalTransferEngine().execute_tracked(
        _request(topic, dst, mode="incremental_append", mappings=maps, validation_mode="strict"),
        uuid.uuid4().hex[:24],
    )
    elapsed = time.monotonic() - start
    err = str(res.error or "")
    assert res.success is False
    assert elapsed < 20.0, elapsed
    assert f"topic {topic} partition 0 offset 3" in err
    encoded = base64.b64encode(secret).decode()
    assert "123-45-6789" not in err
    assert encoded[:16] not in err and encoded[4000:4016] not in err
    assert len(err) < 2000, len(err)


# ------------------------------------------------- delta review (556af87d9) N1/N2


@pytest.mark.parametrize("key", ["x" * 125 + "_password", "y" * 190 + "_password", "z" * 300])
def test_a_key_past_the_length_cap_has_its_value_redacted(key):
    """N1: 556af87d9 bounded keys to 128 characters and leaked the value of a
    longer one; 50320da62 redacted it. Past the cap the name is not read, the
    value is redacted whatever it says."""
    out = redact_log_text(f"{key}=s3cr3tVALUE rest")
    assert "s3cr3tVALUE" not in out and out.endswith("=*** rest"), out[-40:]


def test_a_long_key_token_is_still_linear():
    small = min(_seconds("k" * 100_000 + "=v") for _ in range(2))
    large = _seconds("k" * _MB + "=v")
    assert large < 10.0 and large < 30 * small + 0.5, (small, large)


@pytest.mark.parametrize("row,expected,absent", [
    ({"id": 4}, "id=4", None),
    ({"id": "4"}, "id=4", None),
    ({"key": "ann.lee@example.com"}, "key=a***@e***.com", "ann.lee"),
    ({"id": "4111111111111111"}, "id=4***#", "4111111111111111"),
    ({"id": 4111111111111111}, "id=4***#", "4111111111111111"),
    ({"_id": "123-45-6789"}, "_id=1***#", "123-45-6789"),
    ({"pk": "ORD-77812"}, "pk=O***#", "ORD-77812"),
    ("doc-abc-1", "d***#", "doc-abc-1"),
    (12, "12", None),
])
def test_reject_row_ref_masks_ids_that_are_not_integer_keys(row, expected, absent):
    """N2: ids and keys were printed verbatim (``key=ann.lee@example.com``,
    ``id=4111111111111111``). An integer surrogate key stays; anything else is
    masked, and the same value always masks the same way."""
    ref = reject_row_ref(row)
    assert ref.startswith(expected), ref
    if absent:
        assert absent not in ref
    assert reject_row_ref(row) == ref


def test_a_reject_reason_masks_quoted_pii_values():
    details = [
        {"column": "ssn", "row": 3, "reason": "Invalid integer: '123-45-6789…'"},
        {"column": "email", "row": 4, "reason": 'value "ann.lee@example.com" too long for VARCHAR(8)'},
        {"column": "qty", "row": 5, "reason": "Invalid integer: 'abc' for 'INTEGER'"},
    ]
    text = summarize_reject_findings(details)
    assert "123-45-6789" not in text and "ann.lee" not in text
    assert "ssn (row 3): Invalid integer: '1***#" in text
    assert '"a***@e***.com"' in text
    # Not PII: the operator still sees what was refused, and as what.
    assert "qty (row 5): Invalid integer: 'abc' for 'INTEGER'" in text
