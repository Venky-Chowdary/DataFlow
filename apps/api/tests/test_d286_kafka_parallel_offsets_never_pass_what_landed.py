"""D286 delta review (556af87d9) — Kafka offsets never run ahead of what landed.

B1: on a parallel destination (MySQL/MariaDB, PG append/upsert, Mongo:
``drive_ordered_batches`` with more than one worker) page N+1 is read before
page N is applied, and the run's read cursor moved with the read. Each applied
page added *that cursor* to ``pending_offsets`` and to the checkpoint. The
failed-run commit of 556af87d9 then committed past the failed page: live
MariaDB, three-row pages, poison at offset 7, slow writes — ids 1-6 and 9-13
landed, the group committed 14, and ids 7 and 8 were never read again. The
checkpoint ran ahead the same way (also on 50320da62), so a resume of a
parallel Kafka run skipped pages.

Now each page keeps the read position after it, and only applied pages (in
order, the contiguous written prefix on failure) move the offsets and the
checkpoint. Pages a parallel destination wrote past the failed one are re-read
and written again on the next run: duplicates, documented (at-least-once),
never a loss.

Buffered recipe: a page after which a buffering step (dedupe keep-last) still
holds rows does not move the offsets either — its rows are not written yet.

Live MariaDB (127.0.0.1:3306); scratch tables are dropped by exact name.
"""

from __future__ import annotations

import json
import os
import sqlite3
import time
import uuid

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

import src.transfer.engine as engine_mod  # noqa: E402
import src.transfer.stream as stream_mod  # noqa: E402
from src.transfer.engine import UniversalTransferEngine  # noqa: E402
from src.transfer.models import EndpointConfig, TransferRequest  # noqa: E402
from tests.test_d286_kafka_binary_poison_is_quarantined import _Mongo, broker  # noqa: E402,F401

pymysql = pytest.importorskip("pymysql")

_POISON = b"\xff\xfe\x00binary"
_MAPS = [{"source": k, "target": k} for k in (
    "_kafka_key", "_kafka_offset", "_kafka_partition", "_kafka_topic", "id", "name")]
_CREDS = {"host": "127.0.0.1", "port": 3306, "user": "dataflow", "password": "dataflow",
          "database": "dataflow"}


def _conn():
    return pymysql.connect(**_CREDS, autocommit=True, connect_timeout=3)


@pytest.fixture
def table():
    try:
        conn = _conn()
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"MariaDB not reachable: {exc}")
    name = f"d286_kpar_{uuid.uuid4().hex[:8]}"
    with conn, conn.cursor() as cur:
        cur.execute(f"CREATE TABLE `{name}` (id INT, name VARCHAR(64), _kafka_topic VARCHAR(128), "
                    "_kafka_partition INT, _kafka_offset BIGINT, _kafka_key VARCHAR(128))")
        cur.execute(f"INSERT INTO `{name}` (id, name) VALUES (100, 'pre')")
    yield name
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(f"DROP TABLE IF EXISTS `{name}`")
        cur.execute(f"DROP TABLE IF EXISTS `{name}_df_quarantine`")  # a lenient rerun's quarantine


@pytest.fixture
def mongo(monkeypatch, broker):  # noqa: F811
    """One job store for the whole test, so a resume finds the checkpoint."""
    shared = _Mongo()
    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: shared)
    return shared


def _ids(name):
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(f"SELECT id FROM `{name}`")
        return sorted(r[0] for r in cur.fetchall())


def _offsets(broker, topic):  # noqa: F811
    out: dict = {}
    for offs in broker.groups.values():
        out.update({(tp.topic, tp.partition): off for tp, off in offs.items() if tp.topic == topic})
    return out


def _req(topic, name, mode="incremental_append", vm="strict"):
    return TransferRequest(
        source=EndpointConfig(kind="database", format="kafka", host="127.0.0.1", port=9092,
                              table=topic, database=topic),
        destination=EndpointConfig(kind="database", format="mysql", host="127.0.0.1", port=3306,
                                   database="dataflow", username="dataflow", password="dataflow",
                                   schema="dataflow", table=name),
        mappings=_MAPS, sync_mode=mode, skip_preflight=True, validation_mode=vm)


def _topic(broker, bad):  # noqa: F811
    """Ids 1-7 at offsets 0-6, ``bad`` at 7, ids 8-13 at 8-13: page 3 = offsets 6-8."""
    topic = f"kpar_{uuid.uuid4().hex[:8]}"
    for i in range(1, 8):
        broker.produce(topic, json.dumps({"id": i, "name": f"n{i}"}))
    broker.produce(topic, bad)
    for i in range(8, 14):
        broker.produce(topic, json.dumps({"id": i, "name": f"n{i}"}))
    return topic


@pytest.fixture
def parallel(monkeypatch):
    """Three-row pages, a real worker pool, and a page write slower than the
    dispatcher's poll, so later pages are read (and written) before earlier
    pages are applied — the order a loaded destination sees."""
    monkeypatch.setattr(stream_mod, "CHUNK_SIZE", 3)
    seen: list[int] = []
    real_drive = stream_mod.drive_ordered_batches

    def drive(**kw):
        seen.append(int(kw.get("max_workers") or 0))
        return real_drive(**kw)

    real_proc = stream_mod._process_db_chunk

    def slow(run, idx, batch):
        time.sleep(0.4)
        return real_proc(run, idx, batch)

    monkeypatch.setattr(stream_mod, "drive_ordered_batches", drive)
    monkeypatch.setattr(stream_mod, "_process_db_chunk", slow)
    return seen


@pytest.mark.parametrize("bad", [_POISON, json.dumps({"id": "abc", "name": "bad"}).encode()],
                         ids=["poison", "writer_refusal"])
def test_a_failed_parallel_run_commits_no_offset_past_what_landed(broker, mongo, table, parallel, bad):  # noqa: F811
    topic = _topic(broker, bad)
    first = UniversalTransferEngine().execute_tracked(_req(topic, table), uuid.uuid4().hex[:24])
    assert first.success is False
    assert parallel and max(parallel) > 1, parallel  # the parallel path ran
    landed = _ids(table)
    assert [1, 2, 3, 4, 5, 6] == [i for i in landed if i <= 6]
    assert 7 not in landed and 8 not in landed
    # Committed = one past the last page applied in order: page 2 ends at offset 5.
    assert _offsets(broker, topic) == {(topic, 0): 6}
    rerun = UniversalTransferEngine().execute_tracked(_req(topic, table, vm="lenient"), uuid.uuid4().hex[:24])
    assert rerun.success is True, rerun.error
    after = _ids(table)
    assert set(range(1, 14)) | {100} <= set(after), sorted(set(range(1, 14)) - set(after))
    # Ids 1-8 exactly once; only pages written past the failed one (9-13) may repeat.
    assert all(after.count(i) == 1 for i in range(1, 9)), after
    assert _offsets(broker, topic) == {(topic, 0): 14}


def test_a_crashed_parallel_run_resumes_from_its_checkpoint_without_a_gap(
    broker, mongo, table, parallel, monkeypatch  # noqa: F811
):
    """A crash mid-run (page 3's write dies) on the parallel path: the
    checkpoint names the read position after the last page applied, so the
    resume re-reads page 3 instead of starting after the pages read ahead.
    (A resume needs a key: an append without one is refused, so this is an
    upsert on ``id``.)"""
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(f"CREATE UNIQUE INDEX `ux_{table}` ON `{table}` (id)")
    topic = f"kres_{uuid.uuid4().hex[:8]}"
    for i in range(1, 19):
        broker.produce(topic, json.dumps({"id": i, "name": f"n{i}"}))
    real_proc = stream_mod._process_db_chunk  # the slow wrapper
    crashed: list[int] = []
    down = [True]

    def crash_on_page3(run, idx, batch):
        col = list(batch.headers or []).index("id") if "id" in (batch.headers or []) else None
        ids = {str(row[col]) for row in (batch.rows or [])} if col is not None else set()
        if "7" in ids and down[0]:
            crashed.append(idx)
            raise RuntimeError("worker died mid-write (test)")  # not retried: the run stops
        return real_proc(run, idx, batch)

    monkeypatch.setattr(stream_mod, "_process_db_chunk", crash_on_page3)
    def req():
        r = _req(topic, table, mode="upsert", vm="lenient")
        r.stream_contracts = [{"name": topic, "sync_mode": "upsert", "primary_key": "id", "cursor_field": ""}]
        return r

    job_id = uuid.uuid4().hex[:24]
    first = UniversalTransferEngine().execute_tracked(req(), job_id)
    assert first.success is False and crashed
    assert parallel and max(parallel) > 1, parallel
    checkpoint = mongo.jobs.get(job_id, {}).get("checkpoint") or {}
    pending = ((checkpoint.get("kafka_cursor") or {}).get("pending_offsets")) or []
    assert [p["offset"] for p in pending] == [6], checkpoint.get("kafka_cursor")
    down[0] = False
    resumed = UniversalTransferEngine().execute_tracked(req(), job_id, resume=True)
    after = _ids(table)
    assert resumed.success is True, resumed.error
    assert after == list(range(1, 19)) + [100], after


_COLS = "id INTEGER, name TEXT, _kafka_topic TEXT, _kafka_partition INTEGER, _kafka_offset INTEGER, _kafka_key TEXT"


def test_pages_a_buffering_recipe_still_holds_commit_nothing(broker, mongo, tmp_path, monkeypatch):  # noqa: F811
    """dedupe_rows keep=last holds every row until the read ends. A strict
    failure on page 3 wrote none of them: no offset may be committed, even when
    the destination cannot be counted (556af87d9 committed 6 then, and ids 1-6
    were never written)."""
    monkeypatch.setattr(stream_mod, "CHUNK_SIZE", 3)
    import src.transfer.stream_write_ledger as ledger

    monkeypatch.setattr(ledger, "_recount_after_failure", lambda run, exc: None)
    topic = f"kbuf_{uuid.uuid4().hex[:8]}"
    for i in range(1, 8):
        broker.produce(topic, json.dumps({"id": i, "name": f"n{i}"}))
    broker.produce(topic, _POISON)
    for i in range(8, 11):
        broker.produce(topic, json.dumps({"id": i, "name": f"n{i}"}))
    dst = str(tmp_path / "dst.db")
    with sqlite3.connect(dst) as c:
        c.execute(f"CREATE TABLE dst ({_COLS})")
        c.execute("INSERT INTO dst (id, name) VALUES (100, 'pre')")
    recipe = {"input_columns": [m["source"] for m in _MAPS],
              "steps": [{"op": "dedupe_rows", "options": {"keys": ["name"], "keep": "last"}}]}

    def req(vm):
        return TransferRequest(
            source=EndpointConfig(kind="database", format="kafka", host="127.0.0.1", port=9092,
                                  table=topic, database=topic),
            destination=EndpointConfig(kind="database", format="sqlite", database=dst, table="dst"),
            mappings=_MAPS, sync_mode="incremental_append", skip_preflight=True, validation_mode=vm,
            shape_recipe=recipe)

    first = UniversalTransferEngine().execute_tracked(req("strict"), uuid.uuid4().hex[:24])
    assert first.success is False
    with sqlite3.connect(dst) as c:
        assert sorted(r[0] for r in c.execute("SELECT id FROM dst")) == [100]
    assert _offsets(broker, topic) == {}
    assert UniversalTransferEngine().execute_tracked(req("lenient"), uuid.uuid4().hex[:24]).success
    with sqlite3.connect(dst) as c:
        ids = sorted(r[0] for r in c.execute("SELECT id FROM dst"))
    assert ids == list(range(1, 11)) + [100], ids
