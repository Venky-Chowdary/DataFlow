"""The source uniqueness probe counts duplicate keys over the rows the filter keeps.

Same family as D420 (the NULL-key count): an upsert on key ``k`` with
``source_filter`` ``status eq 'live'``, where key ``k`` repeats only on rows the
filter excludes (``status = 'old'``), was refused at 0 rows with "Duplicate
identity keys ... repeats in the source", although the run reads each key
once (R3: a check must read the rows the run reads).

Root cause: ``source_duplicate_probe._sql_duplicates`` ran
``GROUP BY key HAVING count(*) > 1`` over the whole table; only the NULL-key
count honoured the filter (D420). The duplicate groups are now re-judged with
the run's own filter predicate (``row_filter`` on the reader's wire cells): the
candidate groups' rows are read back with the filter columns and only groups
that still repeat after the filter count. A filter that keeps a repeat is still
refused. SQLite and real PostgreSQL through ``execute_tracked``.
"""

from __future__ import annotations

import os
import sqlite3
import uuid
from pathlib import Path

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

import src.transfer.engine as engine_mod  # noqa: E402
from src.transfer.engine import UniversalTransferEngine  # noqa: E402
from src.transfer.models import EndpointConfig, TransferRequest  # noqa: E402

pytestmark = pytest.mark.timeout(600)

LIVE_ONLY = {"column": "status", "op": "eq", "value": "live"}
KEEPS_A_REPEAT = {"column": "k", "op": "lte", "value": 100}

# Keys 1..12 live once; keys 3 and 7 also have retired copies, and so do six
# more keys (so the unfiltered GROUP BY's first groups are all filtered out).
_ROWS = (
    [(i, "live", f"v{i}") for i in range(1, 13)]
    + [(k, "old", f"old{k}") for k in (1, 2, 3, 4, 5, 6, 7, 8)]
)


@pytest.fixture()
def store(tmp_path: Path, monkeypatch):
    from tests.test_property2_golden_path_never_blocked import _FakeMongo

    import services.sync_cursor as sc

    fake = _FakeMongo()
    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: fake)
    monkeypatch.setattr(sc, "STORE_PATH", tmp_path / "sync_cursors.json")
    monkeypatch.setattr(sc, "_mongo_cursors", lambda: None)
    return fake


def _run(store, source, dest, source_filter):
    request = TransferRequest(
        source=source,
        destination=dest,
        sync_mode="upsert",
        validation_mode="strict",
        source_filter=source_filter,
        stream_contracts=[
            {"name": source.table, "primary_key": ["k"], "sync_mode": "upsert", "selected": True}
        ],
    )
    job_id = "t1cdup" + uuid.uuid4().hex[:12]
    store.update_job_status(job_id, "pending", transfer_request={})
    return UniversalTransferEngine().execute_tracked(request, job_id)


def _assert_lands_live_rows(result, landed):
    assert result.success, result.error
    assert landed() == [(i, f"v{i}") for i in range(1, 13)]


def _assert_refused(result, landed):
    assert not result.success
    text = str(result.error or "")
    assert "repeat" in text.lower() or "duplicate" in text.lower(), text
    assert landed() == []


def test_probe_counts_only_groups_that_repeat_after_the_filter(tmp_path):
    from services.source_duplicate_probe import _sql_duplicates

    db = tmp_path / "p.sqlite"
    conn = sqlite3.connect(db)
    conn.execute("CREATE TABLE t (k INTEGER, status TEXT, v TEXT)")
    conn.executemany("INSERT INTO t VALUES (?,?,?)", _ROWS + [(12, "live", "again")])
    conn.commit()
    conn.close()
    cfg = {"type": "sqlite", "database": str(db)}
    unfiltered = {f["value"] for f in _sql_duplicates(cfg, "t", ["k"], limit=50)}
    assert unfiltered == {str(k) for k in (1, 2, 3, 4, 5, 6, 7, 8, 12)}
    # Key 12 repeats among the live rows; the retired copies do not count, even
    # when they fill the first ``limit`` groups.
    kept = _sql_duplicates(cfg, "t", ["k"], limit=5, source_filter=LIVE_ONLY)
    assert [(f["value"], f["count"]) for f in kept] == [("12", 2)]


def test_probe_follows_a_case_insensitive_key_collation():
    """MySQL groups ``A`` with ``a``: the filtered count follows that equality."""
    from services.source_duplicate_probe import _sql_duplicates
    from tests import w2dat_live as live

    live.need_mysql()
    table = f"t1cdup_ci_{uuid.uuid4().hex[:8]}"
    live.my(f"CREATE TABLE `{table}` (k VARCHAR(10) COLLATE utf8mb4_general_ci, status TEXT)")
    try:
        live.my(f"INSERT INTO `{table}` VALUES ('A','live'),('a','old'),('B','live'),('b','live')")
        cfg = {"type": "mysql", **{k: v for k, v in live.MY.items()}}
        found = _sql_duplicates(cfg, table, ["k"], limit=5, source_filter=LIVE_ONLY)
        assert [(f["value"].lower(), f["count"]) for f in found] == [("b", 2)]
    finally:
        live.drop_my(table)


def _sqlite(tmp_path: Path):
    src, dst = tmp_path / "src.sqlite", tmp_path / "dst.sqlite"
    conn = sqlite3.connect(src)
    conn.execute("CREATE TABLE t (k INTEGER, status TEXT, v TEXT)")
    conn.executemany("INSERT INTO t VALUES (?,?,?)", _ROWS)
    conn.commit()
    conn.close()

    def landed() -> list[tuple]:
        if not dst.exists():
            return []
        c = sqlite3.connect(dst)
        try:
            return [tuple(r) for r in c.execute("SELECT k, v FROM t ORDER BY k")]
        except sqlite3.OperationalError:
            return []
        finally:
            c.close()

    def ep(path: Path) -> EndpointConfig:
        return EndpointConfig(kind="database", format="sqlite", database=str(path), table="t")

    return ep(src), ep(dst), landed


def test_sqlite_filter_that_drops_the_repeats_lets_the_upsert_run(tmp_path, store):
    source, dest, landed = _sqlite(tmp_path)
    _assert_lands_live_rows(_run(store, source, dest, LIVE_ONLY), landed)


def test_sqlite_filter_that_keeps_a_repeat_is_still_refused(tmp_path, store):
    source, dest, landed = _sqlite(tmp_path)
    _assert_refused(_run(store, source, dest, KEEPS_A_REPEAT), landed)


def test_pg_to_pg_filter_on_the_repeated_key(store):
    from tests import w2dat_live as live

    live.need_pg()
    src, dst = f"t1cdup_s_{uuid.uuid4().hex[:8]}", f"t1cdup_d_{uuid.uuid4().hex[:8]}"
    live.pg(f'CREATE TABLE public."{src}" (k int, status text, v text)')
    for row in _ROWS:
        live.pg(f'INSERT INTO public."{src}" VALUES (%s, %s, %s)', row)

    def landed() -> list[tuple]:
        if live.pg("SELECT to_regclass(%s)", (f'public."{dst}"',))[0][0] is None:
            return []
        return [tuple(r) for r in live.pg(f'SELECT k, v FROM public."{dst}" ORDER BY k')]

    try:
        _assert_lands_live_rows(_run(store, live.ep_pg(src), live.ep_pg(dst), LIVE_ONLY), landed)
        live.drop_pg(dst)
        _assert_refused(_run(store, live.ep_pg(src), live.ep_pg(dst), KEEPS_A_REPEAT), landed)
    finally:
        live.drop_pg(src, dst)
