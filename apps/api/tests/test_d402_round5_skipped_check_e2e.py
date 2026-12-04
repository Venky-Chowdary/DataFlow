"""D402 round 5: the PostgreSQL COPY swap never commits a declared key unchecked.

The pre-commit dedupe check was registered only by the overwrite's clear, so
three paths swapped the table with no check at all and the prior table was
gone before the post-write check could fail the run:

* (a) a resumed job (checkpoint progress) skips the clear;
* (b) a multi-stream overwrite cleared each table with no job id;
* (c) the lookup compared schema/table spellings exactly ("" vs "public").

(d) is the backstop: a job that declared a dedupe key and reaches a swap with
no check registered for that table refuses the swap before commit. A job with
no declared key is never refused by it.

Live PostgreSQL, real SQLite sources, ``execute_tracked`` in process.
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
import tests.test_d402_dedupe_every_file_route_e2e as routes  # noqa: E402
from src.transfer.engine import UniversalTransferEngine  # noqa: E402
from src.transfer.models import EndpointConfig, TransferRequest  # noqa: E402
from tests.conftest import pg_test_cfg  # noqa: E402

PRIOR = [(100, "PRIOR")]


@pytest.fixture()
def jobs(monkeypatch, tmp_path):
    from services import audit_log
    from tests.test_property2_golden_path_never_blocked import _FakeMongo

    class _Store(_FakeMongo):
        def update_job_fields(self, job_id, fields, **_kw):
            self.jobs.setdefault(job_id, {}).update(fields)
            return True

    store = _Store()
    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: store)
    monkeypatch.setattr(audit_log, "STORE_PATH", tmp_path / "audit.jsonl")
    return store


def _sql(*stmts):
    conn = routes._pg()
    out = []
    try:
        with conn.cursor() as cur:
            for s in stmts:
                cur.execute(s)
                if cur.description:
                    out.append(cur.fetchall())
    finally:
        conn.close()
    return out


def _pg_dest(table: str, extra: dict | None = None) -> EndpointConfig:
    pg = pg_test_cfg()
    return EndpointConfig.from_dict("database", {
        "kind": "database", "format": "postgresql", "host": pg["host"], "port": pg["port"],
        "database": pg["database"], "username": pg["username"], "password": pg["password"],
        "schema": "public", "table": table, "ssl": False, "extra": dict(extra or {})})


def _sqlite(path: Path, tables: dict[str, list[tuple]]) -> None:
    conn = sqlite3.connect(path)
    for name, rows in tables.items():
        conn.execute(f'CREATE TABLE "{name}" (id INTEGER, name TEXT)')
        conn.executemany(f'INSERT INTO "{name}" VALUES (?, ?)', rows)  # noqa: S608
    conn.commit()
    conn.close()


def _prior(table: str) -> None:
    _sql(f'CREATE TABLE public."{table}" (id bigint, name text)',
         f"INSERT INTO public.\"{table}\" VALUES (100,'PRIOR')")


def _rows_and_drop(table: str) -> list[tuple]:
    rows = _sql(f'SELECT id, name FROM public."{table}" ORDER BY 1, 2',
                f'DROP TABLE IF EXISTS public."{table}"')[0]
    return [(int(r[0]), str(r[1])) for r in rows]


def _single(tmp_path: Path, rows: list[tuple], extra: dict) -> tuple:
    db = tmp_path / "src.db"
    _sqlite(db, {"t": rows})
    table = f"r5_{uuid.uuid4().hex[:8]}"
    _prior(table)
    request = TransferRequest(
        source=EndpointConfig(kind="database", format="sqlite", database=str(db), table="t"),
        destination=_pg_dest(table, extra), sync_mode="full_refresh_overwrite",
        schema_policy="propagate_columns", validation_mode="strict")
    job_id = "r5" + uuid.uuid4().hex[:20]
    result = UniversalTransferEngine().execute_tracked(request, job_id)
    return result, _rows_and_drop(table), job_id


def _assert_no_registry_leak(job_id: str) -> None:
    from connectors import write_resilience as wr

    assert job_id not in wr._PRECOMMIT_CHECKS
    assert job_id not in getattr(wr, "_DECLARED_DEDUPE", {})


# ------------------------------------------------------------ (a) resumed job

#: The CSV COPY route that stages the load and swaps it in (pg_swap_staged_dest).
SWAP_ROUTE = {"dedupe_key": "id", "in_file_dedupe": "block", "duplicate_policy": "append"}


def _resumed(monkeypatch) -> None:
    # The run resumes a checkpoint with progress: the overwrite's clear is skipped.
    monkeypatch.setattr(engine_mod, "_checkpoint_has_progress", lambda _cp: True)


def _csv_swap(monkeypatch, csv: bytes, extra: dict) -> tuple:
    """A CSV overwrite on the staged COPY swap route; the swaps it made and the rows after."""
    import services.dest_overwrite_swap as dos

    swaps: list[str] = []
    real = dos.pg_swap_staged_dest

    def counted(*args, **kwargs):
        swaps.append(str(kwargs.get("dest_table")))
        return real(*args, **kwargs)

    monkeypatch.setattr(dos, "pg_swap_staged_dest", counted)
    table = f"r5_{uuid.uuid4().hex[:8]}"
    _prior(table)
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv", extra=dict(extra)),
        source_filename="d.csv", source_content=csv, destination=_pg_dest(table, extra),
        sync_mode="full_refresh_overwrite", schema_policy="propagate_columns",
        validation_mode="strict")
    job_id = "r5" + uuid.uuid4().hex[:20]
    result = UniversalTransferEngine().execute_tracked(request, job_id)
    return result, _rows_and_drop(table), swaps, job_id


def test_resumed_overwrite_with_a_repeated_key_keeps_the_prior_table(jobs, monkeypatch):
    _resumed(monkeypatch)
    result, rows, swaps, job_id = _csv_swap(monkeypatch, b"id,name\n1,a\n3,first\n3,LATEST\n", SWAP_ROUTE)
    print("R5A", result.success, rows, swaps, str(result.error)[:300])
    assert swaps, "the run did not take the staged COPY swap"
    assert result.success is False
    # The check registered for the resumed run refused it (not the backstop).
    assert "held more than once" in str(result.error), result.error
    assert rows == PRIOR, rows
    _assert_no_registry_leak(job_id)


def test_resumed_overwrite_with_distinct_keys_is_not_refused(jobs, monkeypatch):
    _resumed(monkeypatch)
    result, rows, swaps, job_id = _csv_swap(monkeypatch, b"id,name\n1,a\n3,c\n", SWAP_ROUTE)
    assert swaps, "the run did not take the staged COPY swap"
    assert result.success, result.error
    assert rows == [(1, "a"), (3, "c")], rows
    _assert_no_registry_leak(job_id)


# ------------------------------------------------------------ (b) multi-stream


def _multi(store, tmp_path: Path, extra: dict, dup: bool) -> tuple:
    tag = uuid.uuid4().hex[:6]
    a, b = f"r5ma_{tag}", f"r5mb_{tag}"
    db = tmp_path / "multi.db"
    _sqlite(db, {a: [(1, "a"), (2, "b")],
                 b: [(1, "a"), (3, "x"), (3, "y")] if dup else [(1, "a"), (3, "x")]})
    _prior(a)
    _prior(b)
    mappings = [
        {"source": "id", "target": "id", "source_type": "INTEGER", "target_type": "INTEGER"},
        {"source": "name", "target": "name", "source_type": "TEXT", "target_type": "TEXT"},
    ]
    request = TransferRequest(
        source=EndpointConfig(kind="database", format="sqlite", database=str(db), table=a),
        destination=_pg_dest(a, extra), sync_mode="full_refresh_overwrite",
        stream_contracts=[{"name": n, "selected": True, "mappings": mappings} for n in (a, b)],
        schema_policy="propagate_columns", validation_mode="strict")
    job_id = "r5m" + uuid.uuid4().hex[:20]
    store.update_job_status(job_id, "pending", transfer_request={})
    result = UniversalTransferEngine().execute_tracked(request, job_id)
    return result, _rows_and_drop(a), _rows_and_drop(b), job_id


def test_multi_stream_overwrite_with_a_repeated_key_keeps_that_prior_table(jobs, tmp_path):
    result, rows_a, rows_b, job_id = _multi(jobs, tmp_path, {"dedupe_key": "id"}, dup=True)
    print("R5B", result.success, rows_a, rows_b, str(result.error)[:300])
    assert result.success is False
    assert rows_b == PRIOR, rows_b
    assert rows_a in (PRIOR, [(1, "a"), (2, "b")]), rows_a
    _assert_no_registry_leak(job_id)


def test_multi_stream_overwrite_with_distinct_keys_is_not_refused(jobs, tmp_path):
    result, rows_a, rows_b, job_id = _multi(jobs, tmp_path, {"dedupe_key": "id"}, dup=False)
    assert result.success, result.error
    assert (rows_a, rows_b) == ([(1, "a"), (2, "b")], [(1, "a"), (3, "x")])
    _assert_no_registry_leak(job_id)


def test_multi_stream_overwrite_without_a_key_is_unaffected(jobs, tmp_path):
    result, rows_a, rows_b, _job = _multi(jobs, tmp_path, {}, dup=True)
    assert result.success, result.error
    assert rows_b == [(1, "a"), (3, "x"), (3, "y")], rows_b


# ------------------------------------------------------------ (d) backstop


def test_declared_key_with_no_registered_check_refuses_the_swap(jobs, monkeypatch):
    """Any path that skips registration: the swap refuses instead of committing unchecked."""
    import services.dedupe_postwrite as dp

    monkeypatch.setattr(dp, "pg_overwrite_dedupe_guard", lambda *_a, **_k: None)
    result, rows, swaps, job_id = _csv_swap(monkeypatch, b"id,name\n1,a\n3,first\n3,LATEST\n", SWAP_ROUTE)
    print("R5D", result.success, rows, swaps, str(result.error)[:300])
    assert swaps, "the run did not take the staged COPY swap"
    assert result.success is False
    assert "no pre-commit dedupe check was registered" in str(result.error), result.error
    assert rows == PRIOR, rows
    _assert_no_registry_leak(job_id)


def test_no_declared_key_swap_is_never_refused_by_the_backstop(jobs, monkeypatch):
    extra = {"in_file_dedupe": "block", "duplicate_policy": "append"}
    result, rows, swaps, _job = _csv_swap(monkeypatch, b"id,name\n1,a\n3,c\n", extra)
    assert result.success, result.error
    assert rows == [(1, "a"), (3, "c")], rows
    print("R5D-none swaps", swaps)


def test_no_declared_key_overwrite_is_never_refused_by_the_backstop(jobs, tmp_path):
    result, rows, _job = _single(tmp_path, [(1, "a"), (3, "x"), (3, "y")], {})
    assert result.success, result.error
    assert rows == [(1, "a"), (3, "x"), (3, "y")], rows


def _swap(job_id: str) -> list[tuple]:
    """A staged swap of a live table on PostgreSQL inside one transaction; the rows after."""
    from services.dest_overwrite_swap import pg_swap_staged_dest

    table = f"r5s_{uuid.uuid4().hex[:8]}"
    _prior(table)
    _sql(f'CREATE TABLE public."{table}_stg" (id bigint, name text)',
         f"INSERT INTO public.\"{table}_stg\" VALUES (1,'a'),(3,'x'),(3,'y')")
    conn = routes._pg()
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            pg_swap_staged_dest(cur, schema="public", dest_table=table, staging_table=f"{table}_stg",
                                quote=lambda n: '"' + n.replace('"', '""') + '"', job_id=job_id)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
        rows = _sql(f'SELECT id, name FROM public."{table}" ORDER BY 1, 2',
                    f'DROP TABLE IF EXISTS public."{table}"', f'DROP TABLE IF EXISTS public."{table}_stg"')[0]
    return [(int(r[0]), str(r[1])) for r in rows]


def test_swap_refuses_for_a_declared_key_with_no_check_and_runs_without_one():
    from connectors import write_resilience as wr

    job = "r5swap" + uuid.uuid4().hex[:8]
    wr.declare_dedupe_key(job, ["id"])
    try:
        with pytest.raises(wr.PrecommitDedupeRefused, match="no pre-commit dedupe check"):
            _swap(job)
    finally:
        wr.discard_precommit_checks(job, job_done=True)
    assert job not in wr._DECLARED_DEDUPE
    # No declared key: the swap is the plain overwrite it always was.
    assert _swap("r5none" + uuid.uuid4().hex[:8]) == [(1, "a"), (3, "x"), (3, "y")]


def test_a_finished_load_keeps_the_jobs_declared_key():
    """PgOverwriteTransaction.finish drops the load's checks, not the job's declared key."""
    from connectors import write_resilience as wr

    job = "r5keep" + uuid.uuid4().hex[:8]
    wr.declare_dedupe_key(job, ["id"])
    try:
        wr.discard_precommit_checks(job)
        assert wr._DECLARED_DEDUPE.get(job) == ["id"]
    finally:
        wr.discard_precommit_checks(job, job_done=True)


# ------------------------------------------------------------ (c) spelling


class _Cur:
    connection = None


@pytest.mark.parametrize(("reg_schema", "reg_table", "schema", "table"), [
    ("", "orders", "public", "orders"),
    ('"public"', '"Orders"', "public", "orders"),
    ("Public", "ORDERS", '"public"', '"orders"'),
])
def test_check_lookup_normalises_schema_and_table_on_both_sides(reg_schema, reg_table, schema, table):
    from connectors import write_resilience as wr

    job = "r5c" + uuid.uuid4().hex[:8]
    wr.register_precommit_check(job, lambda _conn: "dup found", table=reg_table, schema=reg_schema)
    try:
        with pytest.raises(wr.PrecommitDedupeRefused, match="dup found"):
            wr.refuse_staged_overwrite_duplicates(_Cur(), schema, table, job_id=job)
    finally:
        wr._PRECOMMIT_CHECKS.pop(job, None)


@pytest.mark.parametrize("leftover_staging", [False, True])
def test_a_crashed_runs_staging_table_never_refuses_the_next_incremental_copy(tmp_path, leftover_staging):
    """The backstop guards a user's table, never ``_df_stg_<dest>`` (D402 round 5 review MED).

    An incremental COPY loads into ``_df_stg_<dest>`` with replace_destination.
    A staging table a crashed run left behind is swapped, and no check is
    registered for it. Refusing that swap would refuse every later run, since
    nothing reaps the staging table.
    """
    from connectors import write_resilience as wr
    from services.auto_create_lifecycle import bind_auto_create_job
    from services.copy_incremental import copy_sqlite_to_postgres_incremental
    from services.copy_upsert import staging_table_name

    db = tmp_path / "inc.db"
    conn = sqlite3.connect(db)
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)")
    conn.executemany("INSERT INTO t VALUES (?, ?)", [(1, "a"), (2, "b"), (3, "c")])
    conn.commit()
    conn.close()
    dest = f"d402r5s_{uuid.uuid4().hex[:8]}"
    stg = staging_table_name(dest)
    _sql(f'CREATE TABLE public."{dest}" (id bigint primary key, name text)',
         f"INSERT INTO public.\"{dest}\" VALUES (0,'z')")
    if leftover_staging:
        _sql(f'CREATE TABLE public."{stg}" (id bigint, name text)')
    job = "d402r5s" + uuid.uuid4().hex[:10]
    pg = pg_test_cfg()
    dest_cfg = {"host": pg["host"], "port": pg["port"], "database": pg["database"],
                "username": pg["username"], "password": pg["password"], "schema": "public", "ssl": False}
    wr.declare_dedupe_key(job, ["id"])  # as open_job_shell does for a declared key
    try:
        with bind_auto_create_job(job):
            copy_sqlite_to_postgres_incremental(
                source_cfg={"database": str(db)}, source_table="t", dest_cfg=dest_cfg,
                dest_schema="public", dest_table=dest, pairs=[("id", "id"), ("name", "name")],
                pg_ddls=["BIGINT", "TEXT"], sync_mode="incremental_append", cursor_column="id",
                watermark="0", pk_column="id")
    finally:
        wr.discard_precommit_checks(job, job_done=True)
        _sql(f'DROP TABLE IF EXISTS public."{stg}"')
        rows = _rows_and_drop(dest)
    assert rows == [(0, "z"), (1, "a"), (2, "b"), (3, "c")]
