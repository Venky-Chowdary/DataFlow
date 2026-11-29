"""R6 (from D396): a keyed incremental_append schedule never silently merges.

What was wrong: a keyed schedule defaulted ``duplicate_policy`` to upsert
whatever its sync mode (``schedule_runner.build_schedule_request``), so a keyed
incremental_append schedule ran as a merge — a silent append -> merge mode
change (R6) — and the same route behaved differently run once and scheduled:
run once, a changed key is refused before any write ("Destination already
stores these keys", because an incremental_append CREATE keeps the declared
key: d334 / MYSQL-DEF-1, D395); scheduled, it ran as an upsert (on SQLite it
failed mid-write with "A row repeats a key value").

Fix: the schedule default follows the mode
(``duplicate_policy.schedule_default_duplicate_policy``): incremental_append
gets no upsert default, so a schedule behaves exactly as the same run once. An
operator who wants one row per key says so (incremental_upsert, or
``duplicate_policy`` upsert). test_d334's scheduled incremental_append still
lands its new key on run 2.

Not changed here (reported as an open decision): whether an incremental_append
CREATE should enforce the declared key at all. R6 says append keeps every
version; D395, PR #433 and the identity matrix pin the loud refusal.
"""

from __future__ import annotations

import os
import sqlite3
import uuid
from pathlib import Path

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

import services.schedule_runner as runner  # noqa: E402
import services.schedule_store as store  # noqa: E402
import src.transfer.engine as engine_mod  # noqa: E402
from src.transfer.engine import UniversalTransferEngine  # noqa: E402


def test_schedule_default_policy_follows_the_mode():
    from services.duplicate_policy import schedule_default_duplicate_policy as default

    assert default("incremental_append", "id") == ""
    assert default("incremental_deduped", "id") == "upsert"
    assert default("incremental_upsert", "id") == "upsert"
    assert default("full_refresh_overwrite", "id") == "upsert"
    assert default("full_refresh_append", "id") == "upsert"  # unchanged
    assert default("incremental_deduped", "") == ""


def _sched(mode: str, policy: str = "") -> store.PipelineSchedule:
    return store.PipelineSchedule.from_dict({
        "id": "r6-" + mode, "name": "r6 " + mode, "source_connector_id": "s",
        "source_table": "t", "dest_connector_id": "d", "dest_table": "t",
        "interval": "hourly", "sync_mode": mode, "primary_key": "id",
        "duplicate_policy": policy,
        "stream_contracts": [{"name": "t", "selected": True, "primary_key": ["id"],
                              "sync_mode": mode, "cursor_field": "u",
                              "cursor_semantics": "modification_timestamp"}],
        "mappings": [
            {"source": c, "target": c, "confidence": 0.95, "create_new": True,
             "source_type": t, "target_type": t, "transform": "none"}
            for c, t in (("id", "INTEGER"), ("v", "TEXT"), ("u", "INTEGER"))
        ],
    })


def test_keyed_incremental_append_schedule_request_carries_no_merge(tmp_path):
    db = {"type": "sqlite", "database": str(tmp_path / "x.sqlite")}

    def policy(mode: str, explicit: str = "") -> str:
        req = runner.build_schedule_request(_sched(mode, explicit), db, db)
        return str((req.destination.extra or {}).get("duplicate_policy") or "")

    assert policy("incremental_append") == ""
    assert policy("incremental_deduped") == "upsert"
    assert policy("incremental_append", "upsert") == "upsert"  # asked for, and visible


@pytest.fixture()
def isolated(tmp_path: Path, monkeypatch):
    from tests.test_property2_golden_path_never_blocked import _FakeMongo

    import services.sync_cursor as sc

    fake = _FakeMongo()
    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: fake)
    monkeypatch.setattr(sc, "STORE_PATH", tmp_path / "sync_cursors.json")
    monkeypatch.setattr(sc, "_mongo_cursors", lambda: None)
    monkeypatch.setattr(store, "STORE_PATH", tmp_path / "schedules.json")
    monkeypatch.setattr(store, "_mongo_backend", lambda: None)
    return fake


def _exec(path: Path, sql: str, rows=None) -> None:
    conn = sqlite3.connect(str(path))
    try:
        with conn:
            conn.executemany(sql, rows) if rows is not None else conn.execute(sql)
    finally:
        conn.close()


def _rows(path: Path) -> list[tuple]:
    conn = sqlite3.connect(str(path))
    try:
        return list(conn.execute("SELECT id, v FROM t ORDER BY id, v").fetchall())
    finally:
        conn.close()


def test_scheduled_keyed_incremental_append_refuses_a_changed_key_and_never_merges(
    tmp_path, isolated
):
    src, dst = tmp_path / "src.sqlite", tmp_path / "dst.sqlite"
    _exec(src, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT, u INTEGER NOT NULL)")
    _exec(src, "INSERT INTO t VALUES (?, ?, ?)", [(i, f"v{i}", i) for i in range(1, 6)])
    sched = _sched("incremental_append")
    src_conn, dst_conn = {"type": "sqlite", "database": str(src)}, {"type": "sqlite", "database": str(dst)}

    def beat():
        request = runner.build_schedule_request(sched, src_conn, dst_conn)
        job_id = "r6" + uuid.uuid4().hex[:16]
        isolated.update_job_status(job_id, "pending", transfer_request={})
        return UniversalTransferEngine().execute_tracked(request, job_id)

    first = beat()
    assert first.success, first.error
    landed = _rows(dst)
    _exec(src, "UPDATE t SET v = 'changed', u = 10 WHERE id = 2")
    second = beat()
    # Was: run as an upsert, failing mid-write with "A row repeats a key value"
    # instead of the plan's refusal. Now the same pre-write collision gate a
    # one-off run gets names the stored key, and nothing is written.
    assert not second.success
    text = str(second.error)
    assert "Destination already stores these keys" in text and " on id" in text, text
    assert _rows(dst) == landed
