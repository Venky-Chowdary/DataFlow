"""D286 review — a failed Kafka append commits offsets up to the pages it kept.

Reviewer repro (chunk 3, a poison message on page 3, incremental_append,
strict): pages 1-2 (ids 1-6) stayed in the destination, the group offsets were
left at the start, and a lenient rerun re-read and re-appended them:
``[1, 1, 2, 2, ..., 6, 6, 7, 8, 9, 10, 100]``. A SQL source advances its route
watermark per committed batch, so its rerun did not duplicate.

Now a failed append/incremental run commits the consumer-group offsets up to
the last page actually written — never past it (D85/D86: no offsets past what
landed). Overwrite, a run whose undo removed its rows, and a Gate-8 reject
commit nothing. The strict message says how many rows earlier pages kept.

Engine e2e: real reader and engine against ``tests.helpers.fake_kafka`` into
SQLite.
"""

from __future__ import annotations

import json
import os
import sqlite3
import uuid

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

import src.transfer.engine as engine_mod  # noqa: E402
import src.transfer.stream as stream_mod  # noqa: E402
from src.transfer.engine import UniversalTransferEngine  # noqa: E402
from tests.test_d286_kafka_binary_poison_is_quarantined import _request, broker  # noqa: E402,F401

_POISON = b"\xff\xfe\x00binary"
_COLS = "id INTEGER, name TEXT, _kafka_topic TEXT, _kafka_partition INTEGER, _kafka_offset INTEGER, _kafka_key TEXT"


def _topic(broker, prefix: str, bad=_POISON) -> str:  # noqa: F811
    """Ids 1-7 at offsets 0-6, ``bad`` at offset 7, ids 8-10 at offsets 8-10."""
    topic = f"{prefix}_{uuid.uuid4().hex[:8]}"
    for i in range(1, 8):
        broker.produce(topic, json.dumps({"id": i, "name": f"n{i}"}))
    broker.produce(topic, bad)
    for i in range(8, 11):
        broker.produce(topic, json.dumps({"id": i, "name": f"n{i}"}))
    return topic


def _dest(tmp_path, *, pre=(100,), check: str = "") -> str:
    dst = str(tmp_path / "dst.db")
    with sqlite3.connect(dst) as c:
        c.execute(f"CREATE TABLE dst ({_COLS}{check})")
        c.executemany("INSERT INTO dst (id, name) VALUES (?, 'pre')", [(i,) for i in pre])
    return dst


def _ids(dst: str) -> list[int]:
    with sqlite3.connect(dst) as c:
        return sorted(r[0] for r in c.execute("SELECT id FROM dst"))


def _max_landed_offset(dst: str) -> int:
    with sqlite3.connect(dst) as c:
        return int(c.execute("SELECT COALESCE(MAX(_kafka_offset), -1) FROM dst").fetchone()[0])


def _offsets(broker, topic):  # noqa: F811
    """Committed offsets on ``topic`` across every group ({} when none)."""
    out: dict = {}
    for offs in broker.groups.values():
        out.update({(tp.topic, tp.partition): off for tp, off in offs.items() if tp.topic == topic})
    return out


_MAPS = [{"source": k, "target": k} for k in (
    "_kafka_key", "_kafka_offset", "_kafka_partition", "_kafka_topic", "id", "name")]


def _run(topic, dst, mode, validation_mode):
    return UniversalTransferEngine().execute_tracked(
        _request(topic, dst, mode=mode, mappings=_MAPS, validation_mode=validation_mode),
        uuid.uuid4().hex[:24],
    )


@pytest.fixture(autouse=True)
def _three_row_pages(monkeypatch):
    monkeypatch.setattr(stream_mod, "CHUNK_SIZE", 3)


@pytest.mark.parametrize("mode", ["full_refresh_append", "incremental_append"])
def test_strict_poison_on_page3_commits_up_to_the_pages_written(broker, tmp_path, mode):  # noqa: F811
    topic = _topic(broker, "lp")
    dst = _dest(tmp_path)
    res = _run(topic, dst, mode, "strict")
    assert res.success is False
    assert _ids(dst) == [1, 2, 3, 4, 5, 6, 100]
    # Committed = next offset to read = one past the last landed message.
    assert _offsets(broker, topic) == {(topic, 0): 6}
    assert _max_landed_offset(dst) + 1 == 6
    err = str(res.error)
    assert "6 row(s) from earlier pages were kept" in err
    assert "committed up to the last page written" in err
    assert "NOT committed" not in err
    assert "topic " + topic + " partition 0 offset 7" in err


def test_incremental_strict_fail_then_lenient_rerun_does_not_duplicate(broker, tmp_path):  # noqa: F811
    topic = _topic(broker, "dup")
    dst = _dest(tmp_path)
    assert _run(topic, dst, "incremental_append", "strict").success is False
    assert _ids(dst) == [1, 2, 3, 4, 5, 6, 100]
    rerun = _run(topic, dst, "incremental_append", "lenient")
    assert rerun.success is True, rerun.error
    assert _ids(dst) == [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 100]
    assert _offsets(broker, topic) == {(topic, 0): 11}


def test_incremental_strict_writer_refusal_then_rerun_does_not_duplicate(broker, tmp_path):  # noqa: F811
    """The second shape the reviewer found: a value the writer refuses (strict)."""
    topic = _topic(broker, "wr", bad=json.dumps({"id": "abc", "name": "bad"}))
    dst = _dest(tmp_path)
    first = _run(topic, dst, "incremental_append", "strict")
    assert first.success is False
    assert _ids(dst) == [1, 2, 3, 4, 5, 6, 100]
    assert _offsets(broker, topic) == {(topic, 0): 6}
    assert "6 row(s) from earlier pages were kept" in str(first.error)
    assert _run(topic, dst, "incremental_append", "lenient").success is True
    assert _ids(dst) == [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 100]


def test_overwrite_strict_failure_commits_nothing(broker, tmp_path):  # noqa: F811
    topic = _topic(broker, "ow")
    dst = _dest(tmp_path, pre=(100, 101))
    res = _run(topic, dst, "full_refresh_overwrite", "strict")
    assert res.success is False
    assert _ids(dst) == [100, 101]
    assert broker.commit_calls == []
    err = str(res.error)
    assert "strict error policy blocks partial write" in err
    assert "NOT committed" in err and "were kept" not in err


def test_append_into_a_table_the_run_created_commits_nothing(broker, tmp_path):  # noqa: F811
    """The undo drops what a failed run created: nothing landed, nothing committed."""
    topic = _topic(broker, "new")
    dst = str(tmp_path / "dst.db")
    res = _run(topic, dst, "incremental_append", "strict")
    assert res.success is False
    assert broker.commit_calls == []
    with sqlite3.connect(dst) as c:
        tables = [r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")]
        held = c.execute("SELECT COUNT(*) FROM dst").fetchone()[0] if "dst" in tables else 0
    assert held == 0


def test_check_failure_commits_nothing_past_what_landed(broker, tmp_path):  # noqa: F811
    """D86: a destination CHECK failure on page 3 — offsets stop at the rows kept."""
    topic = _topic(broker, "chk", bad=json.dumps({"id": 50, "name": "check-violator"}))
    dst = _dest(tmp_path, check=", CHECK (id <> 50)")
    res = _run(topic, dst, "incremental_append", "lenient")
    assert res.success is False
    assert _ids(dst) == [1, 2, 3, 4, 5, 6, 100]
    assert _offsets(broker, topic) == {(topic, 0): _max_landed_offset(dst) + 1} == {(topic, 0): 6}
    # The constraint still refuses the row: the rerun fails at the same page,
    # writes nothing twice, and the committed position does not move.
    again = _run(topic, dst, "incremental_append", "lenient")
    assert again.success is False
    assert _ids(dst) == [1, 2, 3, 4, 5, 6, 100]
    assert _offsets(broker, topic) == {(topic, 0): 6}


def test_gate8_reject_commits_nothing(broker, tmp_path, monkeypatch):  # noqa: F811
    topic = f"g8_{uuid.uuid4().hex[:8]}"
    for i in range(1, 8):
        broker.produce(topic, json.dumps({"id": i, "name": f"n{i}"}))
    dst = _dest(tmp_path)
    real = engine_mod.run_reconciliation

    def _gate8_fails(*args, **kwargs):
        report = dict(real(*args, **kwargs))
        report.update(passed=False, message="Gate-8 refused this run (test)")
        return report

    monkeypatch.setattr(engine_mod, "run_reconciliation", _gate8_fails)
    res = _run(topic, dst, "incremental_append", "strict")
    assert res.success is False
    assert broker.commit_calls == []


# ---------------------------------------------------------------- guards (unit)


def _landed_exc(**attrs):
    exc = ValueError("X rejected 1 cell finding(s); strict error policy blocks partial write — row 3: r")
    from src.transfer.stream_kafka import _kafka_failure_offset_note

    ds = {"kafka_offsets": {"group_id": "g", "topic": "t",
                            "pending_offsets": [{"topic": "t", "partition": 0, "offset": 6}]}}
    ds.update(attrs.pop("summary", {}))
    for key, value in attrs.items():
        setattr(exc, key, value)
    _kafka_failure_offset_note("kafka", ds, exc, sync_mode="incremental_append",
                               rows_written=6)
    return exc


def _kafka_req():
    from src.transfer.models import EndpointConfig, TransferRequest

    return TransferRequest(
        source=EndpointConfig(kind="database", format="kafka", host="b", port=9092, table="t"),
        destination=EndpointConfig(kind="database", format="sqlite", database=":memory:", table="d"),
        sync_mode="incremental_append", skip_preflight=True)


@pytest.mark.parametrize("summary", [
    {"partial_batch_undo": "cleared", "partial_batch_removed": True},
    {"partial_batch_undo": "restored"},
])
def test_an_undone_run_is_not_stamped(summary):
    assert getattr(_landed_exc(summary=summary), "kafka_landed_offsets", None) is None


def test_overwrite_and_cancel_are_not_stamped():
    from services.error_handling import TransferCancelled
    from src.transfer.stream_kafka import _kafka_failure_offset_note

    ds = {"kafka_offsets": {"pending_offsets": [{"topic": "t", "partition": 0, "offset": 6}]}}
    over = RuntimeError("x")
    _kafka_failure_offset_note("kafka", dict(ds), over, sync_mode="full_refresh_overwrite", rows_written=6)
    cancel = TransferCancelled("stop")
    _kafka_failure_offset_note("kafka", dict(ds), cancel, sync_mode="incremental_append", rows_written=6)
    assert not hasattr(over, "kafka_landed_offsets") and not hasattr(cancel, "kafka_landed_offsets")


@pytest.mark.parametrize("restored,attr", [(True, {}), (False, {"multi_stream_undo": [{"table": "a"}]})])
def test_engine_rollback_after_the_stream_commits_nothing(monkeypatch, restored, attr):
    from src.transfer.engine_kafka import commit_kafka_offsets_landed_on_failure

    monkeypatch.setattr("connectors.kafka_reader.commit_kafka_offsets",
                        lambda *a, **k: pytest.fail("commit after a rollback"))
    exc = _landed_exc()
    for key, value in attr.items():
        setattr(exc, key, value)
    commit_kafka_offsets_landed_on_failure(_kafka_req(), exc, restored=restored)
    assert "NOT committed" in str(exc)


def test_commit_error_keeps_the_failure_and_says_so(monkeypatch):
    from src.transfer.engine_kafka import commit_kafka_offsets_landed_on_failure

    def _boom(*_a, **_k):
        raise ConnectionError("coordinator down")

    monkeypatch.setattr("connectors.kafka_reader.commit_kafka_offsets", _boom)
    monkeypatch.setattr("src.transfer.engine_kafka.resolve_connector_config", lambda ep: {})
    exc = _landed_exc()
    commit_kafka_offsets_landed_on_failure(_kafka_req(), exc)
    text = str(exc)
    assert "NOT committed" in text and "failed (ConnectionError)" in text
    assert "6 row(s) from earlier pages were kept" in text
    assert not hasattr(exc, "kafka_committed_offsets")
