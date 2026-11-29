"""A resumed keyed append never merges and never adds a UNIQUE index (owner decision R6).

Re-review of 5da8ac46b (HIGH, data loss): ``stream`` turned every resumed
keyed append into an upsert, and the PostgreSQL writer then ran CREATE UNIQUE
INDEX on the table the append had created without one. Killed after a commit
and before its checkpoint, then resumed (PG -> PG keyed incremental_append):

* with two versions of a key already stored, the resume failed "could not
  create unique index ... (id)=(7) is duplicated", the partial batch stayed and
  the job could not resume;
* with the changed keys in the resumed tail, a UNIQUE index was added silently
  (reversing R6 for that table) and the upsert collapsed the earlier versions of
  those keys into one row (20 rows became 10).

Fix (``src.transfer.stream_resume_append``): on a destination that does not
enforce the run's key, a resumed append stays an insert. Chunks the interrupted
pass committed are skipped through the job's own write ledger, whose key now
names the rows the chunk held; a chunk whose rows changed since refuses the
resume before anything is written.

Real engines in a child process (``tests/helpers/kill_resume_child.py``), the
same way ``test_kill_resume_live`` drives them.
"""

from __future__ import annotations

import json
import signal
import uuid
from pathlib import Path

import pytest

from tests.test_kill_resume_live import (  # noqa: F401 - bench_env is a fixture
    CHUNK,
    _endpoint,
    _engine_up,
    _scalar,
    _spawn,
    bench_env,
)

pytestmark = pytest.mark.timeout(1500)

_KILL_AT = 6 * CHUNK


def _rows(bench_env, engine: str, table: str) -> list[tuple[int, int]]:
    conn = bench_env._connect(engine)
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT id, ver FROM {table} ORDER BY id, ver")
            return [(int(a), int(b)) for a, b in cur.fetchall()]
    finally:
        conn.close()


def _unique_indexes(bench_env, table: str) -> list:
    conn = bench_env._connect("pg")
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT indexrelid::regclass::text FROM pg_index "
                        "WHERE indrelid = %s::regclass AND (indisunique OR indisprimary)", (table,))
            return cur.fetchall()
    finally:
        conn.close()


def _route(bench_env, src_engine: str, tmp_path: Path):
    tag = uuid.uuid4().hex[:8]
    src, dst = f"krv_src_{tag}", f"krv_dst_{tag}"
    bench_env.create_source(src_engine, src, 3000)
    bench_env._exec(src_engine, [(f"ALTER TABLE {src} ADD COLUMN ver BIGINT", None),
                                 (f"UPDATE {src} SET ver = id", None)])
    contract = {"name": src, "cursor_field": "ver", "sync_mode": "incremental_append",
                "selected": True, "primary_key": ["id"], "cursor_semantics": "monotonic_sequence"}
    base = {"store_path": str(tmp_path / "store.pickle"),
            "cursor_path": str(tmp_path / "sync_cursors.json"), "chunk_size": CHUNK,
            "mode": "incremental_append", "source": _endpoint(src_engine, src),
            "destination": _endpoint("pg", dst), "contracts": [contract],
            "source_filter": {"column": "id", "op": "gt", "value": 0}}

    def run(name: str, job_id: str | None = None, **extra) -> tuple[int, dict | None, str]:
        spec = dict(base, job_id=job_id or uuid.uuid4().hex[:24],
                    result_path=str(tmp_path / f"{name}.result"),
                    started_path=str(tmp_path / f"{name}.started"), **extra)
        proc, log = _spawn(spec, tmp_path, name)
        proc.wait(timeout=900)
        path = Path(spec["result_path"])
        result = json.loads(path.read_text()) if path.exists() else None
        return proc.returncode, result, log.read_text(errors="replace")[-3000:]

    return src, dst, run


def _second_pass_source(bench_env, engine: str, src: str) -> None:
    """3000 new rows, then 20 changed keys whose new versions read last (the tail)."""
    bench_env._exec(engine, [
        (f"INSERT INTO {src} (id, qty, amount, ratio, created_at, event_day, active, label, "
         f"note, payload, city, ver) SELECT id + 3000, qty, amount, ratio, created_at, "
         f"event_day, active, label, note, payload, city, 200000 + id + 3000 FROM {src} "
         "WHERE id <= 3000", None),
        (f"UPDATE {src} SET ver = 300000 + id, note = 'v2' WHERE id <= 20", None),
    ])


@pytest.mark.parametrize("src_engine", ["pg", "mysql"], ids=["pg-pg", "mysql-pg"])
def test_resumed_append_keeps_every_version_and_adds_no_unique_index(
    src_engine, tmp_path, bench_env
):
    for engine in {src_engine, "pg"}:
        if not _engine_up(engine):
            pytest.skip(f"{'PostgreSQL' if engine == 'pg' else 'MySQL'} not reachable")
    src, dst, run = _route(bench_env, src_engine, tmp_path)
    try:
        assert run("zero")[1]["success"]
        # Versions before the kill: 10 keys already stored twice.
        bench_env._exec(src_engine, [(f"UPDATE {src} SET ver = 100000 + id WHERE id <= 10", None)])
        assert run("one")[1]["success"]
        assert _scalar(bench_env, "pg", f"SELECT COUNT(*) FROM {dst}") == 3010
        _second_pass_source(bench_env, src_engine, src)
        job = uuid.uuid4().hex[:24]
        rc, _res, log = run("two", job, kill_before_checkpoint_offset=_KILL_AT)
        assert rc == -signal.SIGKILL, log
        rc, result, log = run("three", job, resume=True)
        # Was: "could not create unique index ... is duplicated" (keys 1-10 held two
        # versions), or a silent UNIQUE index and the tail's versions collapsed.
        assert result and result["success"], (result, log)
        assert result["reconciliation_passed"] is True, result
        expected = sorted(
            [(i, i) for i in range(1, 3001)] + [(i, 100000 + i) for i in range(1, 11)]
            + [(i, 200000 + i) for i in range(3001, 6001)]
            + [(i, 300000 + i) for i in range(1, 21)]
        )
        assert _rows(bench_env, "pg", dst) == expected
        assert _unique_indexes(bench_env, dst) == []
    finally:
        bench_env.drop_table(src_engine, src)
        bench_env.drop_table("pg", dst)


def test_a_resume_whose_committed_chunk_changed_refuses_before_writing(tmp_path, bench_env):
    """The source moved under the resume: the re-read chunk is not the rows the
    interrupted pass committed, so skipping it would lose a row and writing it
    would duplicate others. The resume refuses with the remedy; nothing is written."""
    if not _engine_up("pg"):
        pytest.skip("PostgreSQL not reachable")
    src, dst, run = _route(bench_env, "pg", tmp_path)
    try:
        assert run("zero")[1]["success"]
        _second_pass_source(bench_env, "pg", src)
        job = uuid.uuid4().hex[:24]
        rc, _res, log = run("two", job, kill_before_checkpoint_offset=_KILL_AT)
        assert rc == -signal.SIGKILL, log
        before = _rows(bench_env, "pg", dst)
        # A row inside the chunk committed after the last checkpoint moves away.
        bench_env._exec("pg", [(f"UPDATE {src} SET ver = 900000 WHERE id = 3000 + {_KILL_AT} - 10",
                                None)])
        rc, result, log = run("three", job, resume=True)
        assert result and not result["success"], (result, log)
        assert "now holds other rows than the ones it committed" in result["error"], result
        assert "full_refresh_overwrite" in result["error"], result
        assert _rows(bench_env, "pg", dst) == before
        assert _unique_indexes(bench_env, dst) == []
    finally:
        bench_env.drop_table("pg", src)
        bench_env.drop_table("pg", dst)


# --- The one rule every resume path asks (stream, file stream, buffered engine) ----


def test_a_resumed_append_into_a_table_without_a_unique_key_never_upserts(monkeypatch):
    import src.transfer.stream_resume_append as ra

    monkeypatch.setattr(ra, "prove_ledger_covers_resume", lambda *a, **k: None)

    def decide(enforced, mode="incremental_append", dest="postgresql", job="j1"):
        monkeypatch.setattr(ra, "destination_enforces_key", lambda *a, **k: enforced)
        return ra.ledger_only_resume(effective_sync=mode, dest_type=dest, dest_cfg={},
                                     table="t", key_cols=["id"], job_id=job)

    assert decide(False) is True and "j1" in ra._LEDGER_ONLY
    assert decide(False, mode="full_refresh_append") is True
    assert decide(True) is False  # an enforced key: the resume re-applies by key
    assert decide(False, mode="incremental_deduped") is False  # not an append
    with pytest.raises(ValueError, match="key could not be read"):
        decide(None)
    with pytest.raises(ValueError, match="keeps no write ledger"):
        decide(False, dest="snowflake")
    # The buffered engine path re-applies the whole population: refused there.
    monkeypatch.setattr(ra, "destination_enforces_key", lambda *a, **k: False)
    with pytest.raises(ValueError, match="does not enforce the key"):
        ra.refuse_buffered_append_resume(effective_sync="incremental_append", dest_type="postgresql",
                                         dest_cfg={}, table="t", key_cols=["id"])
    monkeypatch.setattr(ra, "destination_enforces_key", lambda *a, **k: True)
    ra.refuse_buffered_append_resume(effective_sync="incremental_append", dest_type="postgresql",
                                     dest_cfg={}, table="t", key_cols=["id"])


def test_the_ledger_key_names_the_rows_and_a_changed_chunk_refuses(monkeypatch):
    import src.transfer.stream_resume_append as ra

    d1 = ra.append_batch_digest("insert", "incremental_append", ["id"], [["1"], ["2"]])
    assert d1 == ra.append_batch_digest("insert", "incremental_append", ["id"], [["1"], ["2"]])
    assert d1 != ra.append_batch_digest("insert", "incremental_append", ["id"], [["1"], ["3"]])
    assert ra.append_batch_digest("upsert", "incremental_append", ["id"], [["1"]]) is None
    assert ra.append_batch_digest("insert", "full_refresh_overwrite", ["id"], [["1"]]) is None

    ra.mark_ledger_only("j2")
    keys = {"t:7:" + d1}
    monkeypatch.setattr(ra, "ledger_batch_keys", lambda *a, **k: keys)
    ra.refuse_changed_committed_chunk("postgresql", {}, "j2", "t", 7, d1)  # same rows: skipped
    other = ra.append_batch_digest("insert", "incremental_append", ["id"], [["9"]])
    with pytest.raises(ValueError, match="chunk 7 now holds other rows"):
        ra.refuse_changed_committed_chunk("postgresql", {}, "j2", "t", 7, other)
    monkeypatch.setattr(ra, "ledger_batch_keys", lambda *a, **k: None)
    with pytest.raises(ValueError, match="write ledger could not be read"):
        ra.refuse_changed_committed_chunk("postgresql", {}, "j2", "t", 8, other)
    monkeypatch.setattr(ra, "ledger_batch_keys", lambda *a, **k: set())
    ra.refuse_changed_committed_chunk("postgresql", {}, "j2", "t", 8, other)  # nothing committed
    assert ra._LEDGER_ONLY["j2"] is True  # past the interrupted pass: the lookup stops


# --- Re-review of 8881e09c9: an absent ledger is "cannot prove", never "nothing committed" ----


def test_a_resume_without_a_write_ledger_refuses_and_leaves_the_table_unchanged(
    tmp_path, bench_env
):
    """SQLite destination. The interrupted pass committed chunks; its ledger is
    gone (a generic SQL writer that could not create one writes on without it).
    Was: the lookup read the absent table as "nothing committed" and the resume
    inserted the committed-but-unnamed chunk again."""
    import sqlite3

    if not _engine_up("pg"):
        pytest.skip("PostgreSQL not reachable")
    tag = uuid.uuid4().hex[:8]
    src, dst = f"krl_src_{tag}", f"krl_dst_{tag}"
    db = tmp_path / "dst.sqlite"
    bench_env.create_source("pg", src, 3000)
    bench_env._exec("pg", [(f"ALTER TABLE {src} ADD COLUMN ver BIGINT", None),
                           (f"UPDATE {src} SET ver = id", None)])
    contract = {"name": src, "cursor_field": "ver", "sync_mode": "incremental_append",
                "selected": True, "primary_key": ["id"], "cursor_semantics": "monotonic_sequence"}
    base = {"store_path": str(tmp_path / "store.pickle"),
            "cursor_path": str(tmp_path / "sync_cursors.json"), "chunk_size": CHUNK,
            "mode": "incremental_append", "source": _endpoint("pg", src),
            "destination": {"kind": "database", "format": "sqlite", "database": str(db),
                            "table": dst},
            "contracts": [contract], "source_filter": {"column": "id", "op": "gt", "value": 0}}
    job = uuid.uuid4().hex[:24]

    def run(name: str, **extra):
        spec = dict(base, job_id=job, result_path=str(tmp_path / f"{name}.result"),
                    started_path=str(tmp_path / f"{name}.started"), **extra)
        proc, log = _spawn(spec, tmp_path, name)
        proc.wait(timeout=900)
        path = Path(spec["result_path"])
        return proc.returncode, (json.loads(path.read_text()) if path.exists() else None), \
            log.read_text(errors="replace")[-3000:]

    def rows() -> list[tuple]:
        conn = sqlite3.connect(str(db))
        try:
            return conn.execute(f'SELECT id, ver FROM "{dst}" ORDER BY id').fetchall()
        finally:
            conn.close()

    try:
        rc, _r, log = run("first", kill_before_checkpoint_offset=_KILL_AT)
        assert rc == -signal.SIGKILL, log
        landed = rows()
        assert _KILL_AT <= len(landed) < 3000, len(landed)
        conn = sqlite3.connect(str(db))
        try:
            conn.execute('DROP TABLE IF EXISTS "_dataflow_write_ledger"')
            conn.commit()
        finally:
            conn.close()
        rc, result, log = run("second", resume=True)
        assert result and not result["success"], (result, log)
        assert "holds no record of the chunks it committed" in result["error"], result
        assert rows() == landed
    finally:
        bench_env.drop_table("pg", src)


def test_the_first_pass_records_a_missing_ledger_and_the_resume_refuses(monkeypatch):
    from types import SimpleNamespace

    import src.transfer.stream_resume_append as ra
    from connectors.writer_common import WriteResult
    from services.checkpoint_service import Checkpoint
    from src.transfer.stream_write import _writer_diagnostics

    result = WriteResult(ok=True, rows_written=1, table_name="t", target_schema="", checksum="",
                         chunks_completed=1, meta={"write_ledger_unavailable": True})
    assert _writer_diagnostics(result).get("write_ledger_unavailable") is True
    cp = Checkpoint.from_dict({**Checkpoint(job_id="j").to_dict(), "write_ledger_unavailable": True})
    assert cp.write_ledger_unavailable is True
    monkeypatch.setattr(ra, "ledger_batch_keys", lambda *a, **k: {"t:1:rabc"})
    with pytest.raises(ValueError, match="could not keep its write ledger"):
        ra.prove_ledger_covers_resume("sqlserver", {}, "t", "j", cp)
    ra.prove_ledger_covers_resume("sqlserver", {}, "t", "j", SimpleNamespace())  # ledgered: proven


def test_a_non_transactional_mysql_table_refuses_a_ledger_resume():
    from tests import w2dat_live as live

    import src.transfer.stream_resume_append as ra
    from src.transfer.adapters import resolve_connector_config

    live.need_mysql()
    u = live.uid()
    t = f"krm_{u}"
    try:
        live.my(f"CREATE TABLE `{t}` (id INT, v TEXT) ENGINE=MyISAM")
        if str(ra.mysql_table_engine(dict(resolve_connector_config(live.ep_my(t))), t)).lower() != "myisam":
            pytest.skip("this MySQL server does not create MyISAM tables")
        with pytest.raises(ValueError, match="MyISAM storage engine"):
            ra.prove_ledger_covers_resume(
                "mysql", dict(resolve_connector_config(live.ep_my(t))), t, "j", None)
    finally:
        live.drop_my(t)
