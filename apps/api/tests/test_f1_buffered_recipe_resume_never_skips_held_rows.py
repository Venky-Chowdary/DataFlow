"""F1 (D286 review r4) — a crash with a buffering recipe step never loses held rows.

A buffering step (``dedupe_rows`` keep=last here; sort / aggregate / rank the
same) holds rows until the read ends. The stream saved its checkpoint and
moved the route watermark after every page it read, held rows included, so a
crash before the drain lost them on resume: the resume started past them with
an empty buffer. Reviewer repro on bb2345703, upsert on ``id`` into MariaDB,
18 rows, three-row pages, page 3's write dies, then resume:

* SQLite source — checkpoint offset 6 (rows_processed 0), ids 1-6 lost;
* Kafka source — no ``kafka_cursor``, but offset 6 / chunk 2: the resume fell
  back to the probe page's cursor and ids 1-3 (the probe page) were lost.

The resume point now moves only with a page after which nothing is held
(``stream_resume_point._hold_resume_point``), and a Kafka checkpoint that
counted rows but holds no consumer position re-reads from the group's
committed offsets (``_checkpoint_resume_point``). Every case resumes with zero rows
lost: SQLite and MariaDB sources, Kafka, a MariaDB and a SQLite destination,
a legacy Kafka checkpoint, an incremental run's next fresh run (route
watermark), and the parallel worker pool.

Every shipped buffering step holds every row, so no page reaches the writer
until the drain and the whole read runs in the stream's first-page loop: the
pool never starts. The parallel case therefore uses a step double that holds
only some rows (odd ids after page 1, emitted at the drain) — the rows are
really held, the pool really runs, and page 1's checkpoint is the resume point.

Live MariaDB (127.0.0.1:3306); scratch tables are dropped by exact name.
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
from src.transfer.models import EndpointConfig, TransferRequest  # noqa: E402
from tests.test_d286_kafka_binary_poison_is_quarantined import _Mongo, broker  # noqa: E402,F401

pymysql = pytest.importorskip("pymysql")

_CREDS = {"host": "127.0.0.1", "port": 3306, "user": "dataflow", "password": "dataflow",
          "database": "dataflow"}
_MYSQL = {"kind": "database", "format": "mysql", "host": "127.0.0.1", "port": 3306,
          "database": "dataflow", "username": "dataflow", "password": "dataflow", "schema": "dataflow"}
_KAFKA_MAPS = [{"source": k, "target": k} for k in (
    "_kafka_key", "_kafka_offset", "_kafka_partition", "_kafka_topic", "id", "name")]
_ALL = set(range(1, 19))


def _conn():
    return pymysql.connect(**_CREDS, autocommit=True, connect_timeout=3)


def _drop(*names):
    with _conn() as conn, conn.cursor() as cur:
        for name in names:
            cur.execute(f"DROP TABLE IF EXISTS `{name}`")
            cur.execute(f"DROP TABLE IF EXISTS `{name}_df_quarantine`")


@pytest.fixture
def mongo(monkeypatch):
    """One job store for the whole test, so a resume finds the checkpoint."""
    shared = _Mongo()
    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: shared)
    return shared


@pytest.fixture
def mariadb_table():
    try:
        _conn().close()
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"MariaDB not reachable: {exc}")
    name = f"f1_dst_{uuid.uuid4().hex[:8]}"
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(f"CREATE TABLE `{name}` (id INT PRIMARY KEY, name VARCHAR(64), "
                    "_kafka_topic VARCHAR(128), _kafka_partition INT, _kafka_offset BIGINT, "
                    "_kafka_key VARCHAR(128))")
        cur.execute(f"INSERT INTO `{name}` (id, name) VALUES (100, 'pre')")
    yield name
    _drop(name)


@pytest.fixture
def crash(monkeypatch):
    """Three-row pages; the third page's write dies once (not retried), and the
    pool size the run chose is recorded."""
    monkeypatch.setattr(stream_mod, "CHUNK_SIZE", 3)
    workers: list[int] = []
    real_drive = stream_mod.drive_ordered_batches

    def drive(**kw):
        workers.append(int(kw.get("max_workers") or 0))
        return real_drive(**kw)

    real_proc = stream_mod._process_db_chunk
    state = {"calls": 0, "down": True}

    def process(run, idx, batch):
        state["calls"] += 1
        if state["down"] and state["calls"] == 3:
            raise RuntimeError("worker died mid-write (test)")
        return real_proc(run, idx, batch)

    monkeypatch.setattr(stream_mod, "drive_ordered_batches", drive)
    monkeypatch.setattr(stream_mod, "_process_db_chunk", process)
    state["workers"] = workers
    return state


def _recipe(columns):
    return {"input_columns": list(columns),
            "steps": [{"op": "dedupe_rows", "options": {"keys": ["name"], "keep": "last"}}]}


def _sql_request(source, destination, *, mode="upsert", cursor=""):
    return TransferRequest(
        source=source, destination=destination,
        mappings=[{"source": "id", "target": "id"}, {"source": "name", "target": "name"}],
        sync_mode=mode, skip_preflight=True, validation_mode="lenient",
        stream_contracts=[{"name": source.table, "sync_mode": mode, "primary_key": "id",
                           "cursor_field": cursor}],
        shape_recipe=_recipe(["id", "name"]))


def _mariadb_ids(name):
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(f"SELECT id FROM `{name}`")
        return sorted(r[0] for r in cur.fetchall())


def _sqlite_source(tmp_path):
    path = str(tmp_path / "src.db")
    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE src (id INTEGER PRIMARY KEY, name TEXT)")
        conn.executemany("INSERT INTO src VALUES (?, ?)", [(i, f"n{i}") for i in sorted(_ALL)])
    return EndpointConfig(kind="database", format="sqlite", database=path, table="src")


def _checkpoint(mongo, job_id):
    return mongo.jobs.get(job_id, {}).get("checkpoint") or {}


def _crash_then_resume(mongo, crash, request, ids):
    job_id = uuid.uuid4().hex[:24]
    first = UniversalTransferEngine().execute_tracked(request(), job_id)
    assert first.success is False and "worker died" in str(first.error)
    saved = _checkpoint(mongo, job_id)
    crash["down"] = False
    resumed = UniversalTransferEngine().execute_tracked(request(), job_id, resume=True)
    after = ids()
    assert _ALL <= set(after), f"lost after resume: {sorted(_ALL - set(after))} (checkpoint {saved})"
    assert resumed.success is True, resumed.error
    # Nothing was written (dedupe keep-last holds every row until the read
    # ends), so no resume point may sit past any row.
    assert not int(saved.get("offset") or 0) and not int(saved.get("chunk_index") or 0), saved
    return after


def test_sqlite_source_mariadb_resume_keeps_held_rows(tmp_path, mongo, mariadb_table, crash):
    source = _sqlite_source(tmp_path)
    dest = EndpointConfig(**_MYSQL, table=mariadb_table)
    after = _crash_then_resume(mongo, crash, lambda: _sql_request(source, dest),
                               lambda: _mariadb_ids(mariadb_table))
    assert after == sorted(_ALL | {100})  # upsert: each id once


def test_mariadb_source_resume_keeps_held_rows(mongo, mariadb_table, crash):
    src = f"f1_src_{uuid.uuid4().hex[:8]}"
    try:
        with _conn() as conn, conn.cursor() as cur:
            cur.execute(f"CREATE TABLE `{src}` (id INT PRIMARY KEY, name VARCHAR(64))")
            cur.executemany(f"INSERT INTO `{src}` VALUES (%s, %s)", [(i, f"n{i}") for i in sorted(_ALL)])
        source = EndpointConfig(**_MYSQL, table=src)
        dest = EndpointConfig(**_MYSQL, table=mariadb_table)
        after = _crash_then_resume(mongo, crash, lambda: _sql_request(source, dest),
                                   lambda: _mariadb_ids(mariadb_table))
        assert after == sorted(_ALL | {100})
    finally:
        _drop(src)


def test_sqlite_source_serial_sqlite_destination_resume_keeps_held_rows(tmp_path, mongo, crash):
    source = _sqlite_source(tmp_path)
    dst = str(tmp_path / "dst.db")
    with sqlite3.connect(dst) as conn:
        conn.execute("CREATE TABLE dst (id INTEGER PRIMARY KEY, name TEXT)")

    def ids():
        with sqlite3.connect(dst) as conn:
            return sorted(r[0] for r in conn.execute("SELECT id FROM dst"))

    dest = EndpointConfig(kind="database", format="sqlite", database=dst, table="dst")
    after = _crash_then_resume(mongo, crash, lambda: _sql_request(source, dest), ids)
    assert after == sorted(_ALL)


def test_incremental_route_watermark_never_passes_held_rows(tmp_path, mongo, mariadb_table, crash):
    """The next *fresh* run of an incremental stream starts at the route
    watermark, not the job checkpoint: it must not have moved past held rows."""
    source = _sqlite_source(tmp_path)
    dest = EndpointConfig(**_MYSQL, table=mariadb_table)
    first = UniversalTransferEngine().execute_tracked(
        _sql_request(source, dest, mode="incremental_deduped", cursor="id"), uuid.uuid4().hex[:24])
    assert first.success is False
    crash["down"] = False
    rerun = UniversalTransferEngine().execute_tracked(
        _sql_request(source, dest, mode="incremental_deduped", cursor="id"), uuid.uuid4().hex[:24])
    assert rerun.success is True, rerun.error
    after = _mariadb_ids(mariadb_table)
    assert _ALL <= set(after), f"lost on the next run: {sorted(_ALL - set(after))}"


@pytest.fixture
def partial_hold(monkeypatch):
    """A step double that really holds odd ids after page 1 (4 < id) until the
    drain, the way a buffering step holds rows, while every other row is
    written as its page is applied."""
    from services.shape_apply import ShapeRunner

    real_matrix, real_drain = ShapeRunner.matrix, ShapeRunner.drain_matrix
    held: dict[int, tuple[list, list]] = {}

    def matrix(self, headers, rows):
        out_headers, out = real_matrix(self, headers, rows)
        col = out_headers.index("id")
        keep = [r for r in out if not (int(r[col]) > 4 and int(r[col]) % 2)]
        hold = [r for r in out if int(r[col]) > 4 and int(r[col]) % 2]
        held.setdefault(id(self), (out_headers, []))[1].extend(hold)
        self.effect.rows_buffered += len(hold)
        return out_headers, keep

    def drain(self):
        out_headers, rows = real_drain(self)
        mine_headers, mine = held.pop(id(self), (out_headers, []))
        self.effect.rows_buffered -= len(mine)
        return (mine_headers, rows + mine) if mine else (out_headers, rows)

    monkeypatch.setattr(ShapeRunner, "matrix", matrix)
    monkeypatch.setattr(ShapeRunner, "drain_matrix", drain)


def test_parallel_pool_resume_point_stays_at_the_last_page_with_nothing_held(
    tmp_path, mongo, mariadb_table, crash, partial_hold
):
    """Page 1 (ids 1-3) is written whole; from page 2 on odd ids are held. The
    third page's write dies on the pool. The resume point is page 1 (offset 3),
    never page 2 (offset 6, past held id 5) — the resume re-reads from id 4."""
    source = _sqlite_source(tmp_path)
    dest = EndpointConfig(**_MYSQL, table=mariadb_table)

    def request():
        r = _sql_request(source, dest)
        r.shape_recipe = {"input_columns": ["id", "name"],
                          "steps": [{"op": "keep_columns", "options": {"columns": ["id", "name"]}}]}
        return r

    job_id = uuid.uuid4().hex[:24]
    first = UniversalTransferEngine().execute_tracked(request(), job_id)
    assert first.success is False and "worker died" in str(first.error)
    assert crash["workers"] and max(crash["workers"]) > 1, crash["workers"]  # the pool ran
    saved = _checkpoint(mongo, job_id)
    assert 5 not in _mariadb_ids(mariadb_table)  # held, never written
    crash["down"] = False
    resumed = UniversalTransferEngine().execute_tracked(request(), job_id, resume=True)
    after = _mariadb_ids(mariadb_table)
    assert _ALL <= set(after), f"lost after resume: {sorted(_ALL - set(after))} (checkpoint {saved})"
    assert resumed.success is True, resumed.error
    assert after == sorted(_ALL | {100})
    assert int(saved.get("offset") or 0) == 3, saved


def _kafka_request(topic, table):
    r = TransferRequest(
        source=EndpointConfig(kind="database", format="kafka", host="127.0.0.1", port=9092,
                              table=topic, database=topic),
        destination=EndpointConfig(**_MYSQL, table=table),
        mappings=_KAFKA_MAPS, sync_mode="upsert", skip_preflight=True, validation_mode="lenient",
        stream_contracts=[{"name": topic, "sync_mode": "upsert", "primary_key": "id", "cursor_field": ""}])
    r.shape_recipe = _recipe([m["source"] for m in _KAFKA_MAPS])
    return r


def _kafka_topic(broker):  # noqa: F811
    topic = f"f1k_{uuid.uuid4().hex[:8]}"
    for i in sorted(_ALL):
        broker.produce(topic, json.dumps({"id": i, "name": f"n{i}"}))
    return topic


def test_kafka_resume_keeps_held_rows(broker, mongo, mariadb_table, crash):  # noqa: F811
    topic = _kafka_topic(broker)
    job_id = uuid.uuid4().hex[:24]
    first = UniversalTransferEngine().execute_tracked(_kafka_request(topic, mariadb_table), job_id)
    assert first.success is False
    saved = _checkpoint(mongo, job_id)
    assert not any(tp.topic == topic for offs in broker.groups.values() for tp in offs)  # nothing committed
    crash["down"] = False
    resumed = UniversalTransferEngine().execute_tracked(_kafka_request(topic, mariadb_table), job_id, resume=True)
    after = _mariadb_ids(mariadb_table)
    assert _ALL <= set(after), f"lost after resume: {sorted(_ALL - set(after))} (checkpoint {saved})"
    assert resumed.success is True, resumed.error
    assert not saved.get("kafka_cursor") and not int(saved.get("offset") or 0), saved


def test_kafka_resume_from_a_checkpoint_without_a_consumer_position_rereads_the_probe_page(
    broker, mongo, mariadb_table, crash  # noqa: F811
):
    """A checkpoint saved by an earlier build (rows counted, no ``kafka_cursor``)
    used to resume from the probe page's cursor — the probe page was never read
    again. It now re-reads from the group's committed offsets and says so."""
    topic = _kafka_topic(broker)
    job_id = uuid.uuid4().hex[:24]
    crash["calls"] = 2  # die on the first page: nothing written, nothing saved
    first = UniversalTransferEngine().execute_tracked(_kafka_request(topic, mariadb_table), job_id)
    assert first.success is False
    mongo.jobs[job_id]["checkpoint"] = {
        "job_id": job_id, "phase": "writing", "status": "running", "source_type": "kafka",
        "dest_type": "mysql", "offset": 6, "chunk_index": 2, "rows_processed": 0, "kafka_cursor": None,
    }
    crash["down"] = False
    resumed = UniversalTransferEngine().execute_tracked(_kafka_request(topic, mariadb_table), job_id, resume=True)
    after = _mariadb_ids(mariadb_table)
    assert _ALL <= set(after), f"lost after resume: {sorted(_ALL - set(after))}"
    assert resumed.success is True, resumed.error
    assert any("holds no Kafka consumer position" in str(n) for n in (resumed.ddl_executed or [])), resumed.ddl_executed


def test_a_held_page_saves_no_resume_point_and_says_why():
    """Unit: the helper reports progress without a checkpoint and names the
    last page a resume would continue after."""
    from types import SimpleNamespace

    from src.transfer.stream_resume_point import _hold_resume_point

    calls: list[tuple] = []
    run = SimpleNamespace(
        cur=SimpleNamespace(kafka_page_cursors={3: {"x": 1}, 4: {"y": 1}}, resume_point_page=None),
        tally=SimpleNamespace(dest_summary={}, written=6), cfg=SimpleNamespace(chunks=9))
    assert _hold_resume_point(run, 2, 0, lambda *a: calls.append(a)) is False
    assert run.cur.resume_point_page == 2 and not calls
    assert _hold_resume_point(run, 3, 5, lambda *a: calls.append(a)) is True
    assert calls == [(3, 9, 6)] and 3 not in run.cur.kafka_page_cursors
    assert "held 5 row(s)" in run.tally.dest_summary["resume_point_note"]
    assert "(page 2)" in run.tally.dest_summary["resume_point_note"]
    assert _hold_resume_point(run, 4, 0, None) is False
    assert "resume_point_note" not in run.tally.dest_summary and run.cur.resume_point_page == 4


def test_a_legacy_sql_checkpoint_past_held_rows_restarts_from_the_first_row(
    tmp_path, mongo, mariadb_table, crash
):
    """r6: a SQL-source checkpoint an earlier build saved while rows were held
    (offset 6, chunk 2, nothing written) resumed at row 7 — ids 1-6 never came
    back (027602463 failed it at Gate-8 with ids 7-18 written). It now restarts
    from the first row, as the resume contract allows for an upsert, and says so."""
    source = _sqlite_source(tmp_path)
    dest = EndpointConfig(**_MYSQL, table=mariadb_table)
    job_id = uuid.uuid4().hex[:24]
    crash["calls"] = 2  # die on the first page: nothing written, nothing saved
    first = UniversalTransferEngine().execute_tracked(_sql_request(source, dest), job_id)
    assert first.success is False
    legacy = dict(mongo.jobs[job_id].get("checkpoint") or {})
    legacy.update({"job_id": job_id, "offset": 6, "chunk_index": 2, "rows_processed": 0, "cursor_value": "6",
                   "status": "running", "phase": "writing", "source_type": "sqlite", "dest_type": "mysql"})
    mongo.jobs[job_id]["checkpoint"] = legacy
    crash["down"] = False
    resumed = UniversalTransferEngine().execute_tracked(_sql_request(source, dest), job_id, resume=True)
    after = _mariadb_ids(mariadb_table)
    assert _ALL <= set(after), f"lost after resume: {sorted(_ALL - set(after))}"
    assert resumed.success is True, resumed.error
    assert after == sorted(_ALL | {100})
    assert any("restarts from the first row" in str(n) for n in (resumed.ddl_executed or [])), resumed.ddl_executed


def test_a_legacy_checkpoint_resume_is_refused_where_a_restart_could_duplicate():
    """Unit: an append whose job already committed rows cannot restart from
    zero; the resume is refused with the reason, never resumed past held rows."""
    from types import SimpleNamespace

    from services.checkpoint_service import Checkpoint
    from src.transfer.stream_resume_point import _checkpoint_resume_point

    def run(**overrides):
        cfg = {"src_type": "sqlite", "shape_runner": object(), "write_mode": "insert",
               "effective_sync": "full_refresh_append", "resume_note": "", **overrides}
        return SimpleNamespace(cfg=SimpleNamespace(**cfg))

    jobs = {"j1": {"records_processed": 5}}
    service = SimpleNamespace(_mongo=lambda: SimpleNamespace(get_job=jobs.get))
    legacy = Checkpoint(job_id="j1", offset=6, chunk_index=2, rows_processed=0)
    with pytest.raises(ValueError, match="Resume refused: the saved checkpoint is past 6 source row"):
        _checkpoint_resume_point(run(), legacy, service)
    # Accounted rows (written, rejected or removed): a real resume point, kept.
    kept = Checkpoint(job_id="j1", offset=6, chunk_index=2, rows_processed=0, rejected_rows=6)
    assert _checkpoint_resume_point(run(), kept, service) is kept
    # No recipe: nothing can have been held.
    assert _checkpoint_resume_point(run(shape_runner=None), legacy, service) is legacy
    # A job that committed nothing may restart from zero even as an append.
    jobs["j1"] = {"records_processed": 0}
    fresh = _checkpoint_resume_point(run(), legacy, service)
    assert fresh is not legacy and not fresh.offset and not fresh.chunk_index
