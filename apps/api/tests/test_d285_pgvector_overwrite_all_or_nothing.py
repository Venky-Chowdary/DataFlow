"""D285 AC-2 (pgvector): a failed overwrite leaves the table exactly as it was.

The pgvector overwrite dropped the live table on an autocommit connection
before the first row was judged, and the writer commits once per call: a run
that failed on its second call left the first call's rows in a new table and
the previous table was gone. The overwrite now renames the table aside in one
transaction (``connectors.pgvector_overwrite_set_aside``) and puts it back on
failure, or drops it once the run committed.

Real engine in process (SQLite source, ``execute_tracked``) against a real
PostgreSQL with the pgvector extension (``PGHOST``/``PGPORT``/``PGUSER``/
``PGPASSWORD``/``PGDATABASE``, as in the D209 tests); skipped without one.
"""

from __future__ import annotations

import os
import socket
import sqlite3
import uuid
from pathlib import Path

import pytest

psycopg2 = pytest.importorskip("psycopg2")

PG = {
    "host": os.environ.get("PGHOST") or "127.0.0.1",
    "port": int(os.environ.get("PGPORT") or 5432),
    "user": os.environ.get("PGUSER") or "dataflow",
    "password": os.environ.get("PGPASSWORD") or "dataflow",
    "dbname": os.environ.get("PGDATABASE") or "dataflow",
}
T = "d285_pgv_live"
BAK = f"{T}__df_bak"


def _connect():
    try:
        socket.create_connection((PG["host"], PG["port"]), timeout=1).close()
    except OSError:
        pytest.skip(f"PostgreSQL not reachable on {PG['host']}:{PG['port']}")
    try:
        conn = psycopg2.connect(connect_timeout=3, **PG)
    except psycopg2.Error as exc:  # environmental: wrong credentials on this host
        pytest.skip(f"PostgreSQL login failed: {exc}")
    conn.autocommit = True
    return conn


def _q(statement: str, params=None) -> list[tuple]:
    conn = _connect()
    try:
        with conn.cursor() as cur:
            cur.execute(statement, params)
            return cur.fetchall() if cur.description else []
    finally:
        conn.close()


LAYOUT = {"name": "table"}


@pytest.fixture(autouse=True, params=["table", "document"])
def _pgvector(monkeypatch, request):
    LAYOUT["name"] = request.param
    conn = _connect()
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_available_extensions WHERE name = 'vector'")
        if not cur.fetchone():
            conn.close()
            pytest.skip("pgvector extension is not installed on this PostgreSQL")
        cur.execute("CREATE EXTENSION IF NOT EXISTS vector")
        for name in (T, BAK):
            cur.execute(f'DROP TABLE IF EXISTS "{name}" CASCADE')
    conn.close()
    monkeypatch.setenv("DATAFLOW_JOB_STORE", "memory")
    monkeypatch.setenv("DATAFLOW_DISABLE_OBJECT_STORE", "1")
    monkeypatch.setenv("DATAFLOW_EGRESS_ALLOWLIST", "127.0.0.0/8,::1/128")
    # A failed typed-layout run counts the table while its writer's transaction
    # still holds the lock; keep that wait short (it ends in a logged timeout).
    monkeypatch.setenv("DATAFLOW_DEST_LOCK_WAIT_SECONDS", "5")
    import src.transfer.stream as stream_mod

    monkeypatch.setattr(stream_mod, "CHUNK_SIZE", 40)  # several writer calls, each commits
    yield
    for name in (T, BAK):
        _q(f'DROP TABLE IF EXISTS "{name}" CASCADE')


def _source(path: Path, ids, tag: str = "label") -> None:
    conn = sqlite3.connect(str(path))
    with conn:
        conn.execute("DROP TABLE IF EXISTS items")
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT, qty INTEGER)")
        conn.executemany("INSERT INTO items VALUES (?, ?, ?)", [(i, f"{tag} {i}", i * 10) for i in ids])
    conn.close()


def _run(monkeypatch, src: Path, *, sync_mode: str = "full_refresh_overwrite"):
    from tests.test_property2_golden_path_never_blocked import _FakeMongo
    import src.transfer.engine as engine_mod
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest

    class _Mongo(_FakeMongo):
        def update_job_fields(self, *a, **k):
            return None

    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: _Mongo())
    req = TransferRequest(
        source=EndpointConfig(kind="database", format="sqlite", database=str(src), table="items"),
        destination=EndpointConfig(
            kind="database", format="pgvector", host=PG["host"], port=PG["port"],
            database=PG["dbname"], username=PG["user"], password=PG["password"], table=T,
            extra={"embedding_model": "hash/32", "vector_layout": LAYOUT["name"]},
        ),
        sync_mode=sync_mode, validation_mode="strict",
        # Plan-time "overwrite empties the embedding column" is a separate
        # preflight story; this file proves the write path.
        skip_preflight=True,
    )
    return UniversalTransferEngine().execute_tracked(req, "job" + uuid.uuid4().hex[:8])


def _fail_second_writer_call(monkeypatch) -> list[int]:
    """The typed layout writes through the PostgreSQL writer, the document one through pgvector's."""
    import connectors.pgvector_writer as pgvector_writer
    import connectors.postgresql_writer as postgresql_writer

    calls: list[int] = []
    for module in (pgvector_writer, postgresql_writer):
        def flaky(*args, _real=module.write_mapped_rows, **kwargs):
            calls.append(len(kwargs.get("data_rows") or []))
            if len(calls) == 2:
                raise RuntimeError("injected pgvector write failure")
            return _real(*args, **kwargs)

        monkeypatch.setattr(module, "write_mapped_rows", flaky)
    return calls


def _state() -> dict:
    return {
        "rows": _q(f'SELECT t::text FROM "{T}" t ORDER BY 1'),
        "columns": _q(
            "SELECT column_name, data_type, udt_name FROM information_schema.columns "
            "WHERE table_schema = 'public' AND table_name = %s ORDER BY ordinal_position", (T,)),
        "indexes": _q("SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = 'public' "
                      "AND tablename = %s ORDER BY 1", (T,)),
        "comment": _q("SELECT obj_description(to_regclass(%s), 'pg_class')", (f"public.{T}",)),
        "oid": _q("SELECT to_regclass(%s)::oid", (f"public.{T}",)),
    }


def _ids() -> list[int]:
    column = "id" if LAYOUT["name"] == "table" else "source_id"
    return [int(r[0]) for r in _q(f'SELECT DISTINCT {column}::text::int FROM "{T}" ORDER BY 1')]


def _seed(monkeypatch, tmp_path) -> tuple[Path, dict]:
    src = tmp_path / "src.db"
    _source(src, range(1, 6), "old")
    first = _run(monkeypatch, src)
    assert first.success, first.error
    _q(f'CREATE INDEX d285_pgv_extra ON "{T}" (id)')  # the operator's own index
    _q(f'COMMENT ON TABLE "{T}" IS %s', ("operator note",))
    before = _state()
    assert _ids() == [1, 2, 3, 4, 5] and "old 1" in before["rows"][0][0]
    return src, before


def test_pgvector_overwrite_failing_mid_run_leaves_the_table_exactly_as_it_was(monkeypatch, tmp_path):
    src, before = _seed(monkeypatch, tmp_path)
    _source(src, range(1, 151))
    calls = _fail_second_writer_call(monkeypatch)
    res = _run(monkeypatch, src)
    assert len(calls) == 2  # the first call committed 40 rows into the replacement
    assert not res.success
    assert "injected pgvector write failure" in str(res.error)
    assert _state() == before  # the same table (oid), rows, vectors, indexes and comment
    assert not _q("SELECT to_regclass(%s)", (f"public.{BAK}",))[0][0]


def test_pgvector_overwrite_success_is_exactly_the_new_data(monkeypatch, tmp_path):
    src, before = _seed(monkeypatch, tmp_path)
    _source(src, [10, 11, 12])
    res = _run(monkeypatch, src)
    assert res.success, res.error
    after = _state()
    assert _ids() == [10, 11, 12] and all("label 1" in r[0] for r in after["rows"])
    assert after["oid"] == before["oid"]  # emptied in place, as the overwrite always did
    assert after["indexes"] == before["indexes"] and after["comment"] == before["comment"]
    assert not _q("SELECT to_regclass(%s)", (f"public.{BAK}",))[0][0]


def _document_layout_only():
    if LAYOUT["name"] != "document":
        pytest.skip("the typed layout empties and loads in one PostgreSQL transaction: no backup")


def test_pgvector_crash_leftover_backup_is_restored_then_the_next_overwrite_runs(monkeypatch, tmp_path):
    _document_layout_only()
    src, before = _seed(monkeypatch, tmp_path)
    _source(src, range(1, 151))
    with monkeypatch.context() as m:
        import src.transfer.engine as engine_mod

        m.setattr(engine_mod, "_settle_overwrite_backup", lambda *a, **k: None)
        _fail_second_writer_call(m)
        crashed = _run(monkeypatch, src)
    assert not crashed.success
    assert _q("SELECT to_regclass(%s)", (f"public.{BAK}",))[0][0]  # left behind by the "crash"
    from connectors.pgvector_overwrite_set_aside import _Pgvector

    cfg = {"host": PG["host"], "port": PG["port"], "database": PG["dbname"],
           "username": PG["user"], "password": PG["password"]}
    assert _Pgvector().retire(cfg, T, "public") == BAK  # settles the leftover first
    _Pgvector().restore(cfg, T, BAK, "public")
    assert _state() == before
    _source(src, [30, 31])
    ok = _run(monkeypatch, src)
    assert ok.success, ok.error
    assert _ids() == [30, 31]
    assert not _q("SELECT to_regclass(%s)", (f"public.{BAK}",))[0][0]


def test_pgvector_table_with_the_backup_name_that_is_not_ours_refuses_the_overwrite(monkeypatch, tmp_path):
    _document_layout_only()
    src, before = _seed(monkeypatch, tmp_path)
    _q(f'CREATE TABLE "{BAK}" (x int)')
    _q(f'INSERT INTO "{BAK}" VALUES (7)')
    _source(src, [10])
    res = _run(monkeypatch, src)
    assert not res.success
    assert "already exists and is not an overwrite backup" in str(res.error)
    assert _state() == before and _q(f'SELECT x FROM "{BAK}"') == [(7,)]


def test_pgvector_table_above_the_backup_limit_is_refused_before_anything_changes(monkeypatch, tmp_path):
    _document_layout_only()
    src, before = _seed(monkeypatch, tmp_path)
    monkeypatch.setenv("DATAFLOW_VECTOR_OVERWRITE_BACKUP_MAX_OBJECTS", "4")
    _source(src, [10])
    res = _run(monkeypatch, src)
    assert not res.success
    assert "overwrite refused before anything was changed" in str(res.error)
    assert "holds 5 object(s), more than the 4" in str(res.error)
    assert _state() == before and not _q("SELECT to_regclass(%s)", (f"public.{BAK}",))[0][0]


def test_pgvector_append_is_unaffected(monkeypatch, tmp_path):
    src, before = _seed(monkeypatch, tmp_path)
    _source(src, [6, 7])
    res = _run(monkeypatch, src, sync_mode="full_refresh_append")
    assert res.success, res.error
    after = _state()
    assert _ids() == [1, 2, 3, 4, 5, 6, 7]
    assert after["oid"] == before["oid"] and set(before["rows"]) <= set(after["rows"])
    assert not _q("SELECT to_regclass(%s)", (f"public.{BAK}",))[0][0]
