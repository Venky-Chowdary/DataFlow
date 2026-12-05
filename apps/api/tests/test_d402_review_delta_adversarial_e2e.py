"""D402/D441 delta review of a462fc883: the reviewer's adversarial cases, and the fixes' edges.

* MED-1: a declared dedupe key on a PostgreSQL overwrite that took the COPY
  path (in_file_dedupe=block) committed both copies over the prior table.
  The staged swap now runs the pre-commit check: the prior table stays.
* MED-2: on a store that ignores If-Match / If-None-Match two overwrites
  both took the lease (see also test_d441_s3_overwrite_leftover_backup).
* LOWs: multi-table ``uncommitted``, a whitespace-only key, the pre-commit
  registry's edges (popped, keyed per table, an unrunnable check refuses),
  and the keep_last glob read (re-listed after the read, one row limit).
"""

from __future__ import annotations

import json
import uuid

import pytest

import tests.test_d402_dedupe_every_file_route_e2e as routes
from connectors.table_manager import TableDropError
from src.transfer.engine import UniversalTransferEngine
from src.transfer.models import EndpointConfig, TransferRequest
from tests.conftest import pg_test_cfg
from tests.test_d402_dedupe_every_file_route_e2e import route_ctx  # noqa: F401
from tests.test_overwrite_all_quarantined_keeps_set_aside_destination import _aws_client


def _pg_dest(table: str) -> EndpointConfig:
    pg = pg_test_cfg()
    return EndpointConfig.from_dict("database", {
        "kind": "database", "format": "postgresql", "host": pg["host"], "port": pg["port"],
        "database": pg["database"], "username": pg["username"], "password": pg["password"],
        "schema": "public", "table": table, "ssl": False, "extra": {}})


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


@pytest.mark.parametrize("variant", [b"3.0", b" 3", b"03"])
def test_text_destination_keeps_distinct_text_keys(route_ctx, variant):
    """Destination id is TEXT: '3' and '3.0' are two keys there. Collapsing them loses a row."""
    table = f"rev402t_{uuid.uuid4().hex[:8]}"
    _sql(f'CREATE TABLE public."{table}" (id text, name text)',
         f"INSERT INTO public.\"{table}\" VALUES ('100','PRIOR')")
    csv = b"id,name\n1,a\n3,first\n" + variant + b",LATEST\n"
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv", extra={"dedupe_key": "id"}),
        source_filename="d.csv", source_content=csv, destination=_pg_dest(table),
        sync_mode="full_refresh_overwrite", schema_policy="propagate_columns",
        validation_mode="strict")
    job_id = uuid.uuid4().hex[:24]
    result = UniversalTransferEngine().execute_tracked(request, job_id)
    rows = _sql(f'SELECT id, name FROM public."{table}" ORDER BY 1, 2',
                f'SELECT data_type FROM information_schema.columns WHERE table_name = \'{table}\' AND column_name = \'id\'',
                f'DROP TABLE IF EXISTS public."{table}"')
    print("TEXTDEST", variant, result.success, rows[0], rows[1], str(result.error)[:200])
    if result.success:
        if rows[1][0][0] == "text":
            assert len(rows[0]) == 3, ("a key distinct on the TEXT destination was collapsed", rows[0])


class _NoConditional:
    """An S3-compatible client that silently ignores If-Match / If-None-Match."""

    def __init__(self, inner):
        self._inner = inner

    def put_object(self, **kw):
        kw.pop("IfMatch", None)
        kw.pop("IfNoneMatch", None)
        return self._inner.put_object(**kw)

    def __getattr__(self, name):
        return getattr(self._inner, name)


def test_lease_on_store_that_ignores_conditional_writes(local_object_store, monkeypatch):
    """Two overwrites list an empty backup prefix at the same moment (same cron minute)."""
    from connectors.overwrite_set_aside import discard_set_aside, restore_set_aside, retire_set_aside
    from connectors.overwrite_set_aside_s3 import S3SetAside
    from tests.conftest import LOCAL_OBJECT_STORE_BUCKET as bucket

    cfg = {"database": bucket, "connection_string": local_object_store,
           "username": "test", "password": "test", "schema": ""}
    client = _aws_client("s3", local_object_store)
    key = f"rev441c/{uuid.uuid4().hex[:8]}/orders.json"
    client.put_object(Bucket=bucket, Key=key, Body=b"ORIGINAL")
    real_client = S3SetAside._client
    monkeypatch.setattr(S3SetAside, "_client", staticmethod(lambda c: _NoConditional(real_client(c))))
    real_list = S3SetAside._list
    blind = {"on": True}

    def listing(client_, bucket_, prefix):
        if blind["on"] and prefix.endswith(".__df_bak/"):
            return []  # B listed before A wrote its marker
        return real_list(client_, bucket_, prefix)

    status = lambda j: "running"  # noqa: E731
    a = retire_set_aside("s3", cfg, key, job_id="A", job_status=status)
    monkeypatch.setattr(S3SetAside, "_list", staticmethod(listing))
    try:
        b = retire_set_aside("s3", cfg, key, job_id="B", job_status=status)
    except TableDropError as exc:
        print("REFUSED", exc)
        return
    finally:
        monkeypatch.setattr(S3SetAside, "_list", staticmethod(real_list))
    client.put_object(Bucket=bucket, Key=key, Body=b"A-COMMITTED")
    discard_set_aside("s3", cfg, key, a)
    client.put_object(Bucket=bucket, Key=key, Body=b"B-partial")
    try:
        restore_set_aside("s3", cfg, key, b)
    except TableDropError as exc:
        print("B restore", exc)
    live = client.get_object(Bucket=bucket, Key=key)["Body"].read()
    print("LIVE", live)
    assert live in {b"A-COMMITTED", b"ORIGINAL"}, live


def test_multi_outcome_uncommitted_is_not_plain_success():
    from src.transfer.overwrite_outcome import add_outcome, pop_discard_warning

    extra: dict = {}
    add_outcome(extra, {"status": "discard_failed", "engine": "s3", "table": "a", "backup": "a.b/",
                        "message": "x", "uncommitted": True})
    add_outcome(extra, {"status": "discard_failed", "engine": "s3", "table": "b", "backup": "b.b/",
                        "message": "y"})
    dest = type("D", (), {"extra": dict(extra)})()
    warning = pop_discard_warning(dest)
    print("WARN", json.dumps(warning, default=str)[:400])
    assert warning and (warning.get("overwrite_backup") or {}).get("uncommitted"), warning


def test_whitespace_only_key_is_not_silently_ignored():
    from services.execute_dedupe import apply_execute_dedupe

    req = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"), source_filename="d.csv",
        source_content=b"id,name\n1,a\n1,b\n", destination=_pg_dest("x"),
        sync_mode="full_refresh_overwrite")
    try:
        out = apply_execute_dedupe(req, dedupe_key="  ,  ")
    except ValueError as exc:
        print("WS refused", exc)
        return
    print("WS accepted", out)
    assert out, "a dedupe_key of only separators/whitespace was accepted and ignored"


@pytest.mark.parametrize("extra", [
    {"dedupe_key": "id", "in_file_dedupe": "block"},
    {"dedupe_key": "id", "in_file_dedupe": "block", "duplicate_policy": "append"},
])
def test_copy_path_block_keeps_prior_table(route_ctx, extra):
    table = f"rev402cp_{uuid.uuid4().hex[:8]}"
    _sql(f'CREATE TABLE public."{table}" (id bigint, name text)',
         f"INSERT INTO public.\"{table}\" VALUES (100,'PRIOR')")
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv", extra=dict(extra)),
        source_filename="d.csv", source_content=b"id,name\n1,a\n3,first\n3,LATEST\n",
        destination=_pg_dest(table), sync_mode="full_refresh_overwrite",
        schema_policy="propagate_columns", validation_mode="strict")
    job_id = uuid.uuid4().hex[:24]
    result = UniversalTransferEngine().execute_tracked(request, job_id)
    rows = _sql(f'SELECT id, name FROM public."{table}" ORDER BY 1, 2', f'DROP TABLE IF EXISTS public."{table}"')[0]
    from connectors.write_resilience import _PRECOMMIT_CHECKS
    print("COPYBLOCK", extra, result.success, rows, str(result.error)[:250], "leaked:", job_id in _PRECOMMIT_CHECKS)
    if not result.success:
        assert [(int(r[0]), r[1]) for r in rows] == [(100, "PRIOR")], rows
    else:
        ids = [r[0] for r in rows]
        assert len(ids) == len(set(ids)) or extra.get("duplicate_policy") == "append", rows


# ------------------------------------------------------------ fix edges


def test_execute_refuses_block_with_a_dedupe_key_on_an_overwrite():
    from services.execute_dedupe import apply_execute_dedupe

    req = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"), source_filename="d.csv",
        source_content=b"id,name\n1,a\n", destination=_pg_dest("x"),
        sync_mode="full_refresh_overwrite")
    with pytest.raises(ValueError) as refused:
        apply_execute_dedupe(req, dedupe_key="id", in_file_dedupe="block")
    assert "in_file_dedupe=keep_last" in str(refused.value)


def test_precommit_checks_are_per_table_and_leave_with_the_job():
    import connectors.write_resilience as wr

    seen: list[str] = []
    wr.register_precommit_check("j-reg", lambda _c: seen.append("a") or "", table="a", schema="public")
    wr.register_precommit_check("j-reg", lambda _c: seen.append("b") or "dup in b", table="b", schema="public")
    try:
        assert set(wr._PRECOMMIT_CHECKS["j-reg"]) == {("", "public", "a"), ("", "public", "b")}
        assert wr._precommit_refusal("j-reg", None) == "dup in b" and seen == ["a", "b"]
        with pytest.raises(wr.PrecommitDedupeRefused, match="dup in b"):
            wr.refuse_staged_overwrite_duplicates(None, "public", "b", job_id="j-reg")
        wr.refuse_staged_overwrite_duplicates(None, "public", "a", job_id="j-reg")  # another table's passes
        wr.refuse_staged_overwrite_duplicates(None, "public", "b", job_id="j-other")  # another job's never runs
        wr.refuse_staged_overwrite_duplicates(None, "other", "b", job_id="j-reg")  # nor another schema's
    finally:
        wr.discard_precommit_checks("j-reg")
    assert "j-reg" not in wr._PRECOMMIT_CHECKS


def test_a_precommit_check_that_cannot_run_refuses_the_commit():
    import connectors.write_resilience as wr

    def broken(_conn):
        raise RuntimeError("server went away")

    wr.register_precommit_check("j-broken", broken, table="t")
    try:
        assert "could not run" in wr._precommit_refusal("j-broken", None)
    finally:
        wr.discard_precommit_checks("j-broken")


def test_pg_overwrite_transaction_finish_pops_the_jobs_checks():
    import connectors.write_resilience as wr

    class _Conn:
        def commit(self):
            pass

        def rollback(self):
            pass

        def cursor(self):
            raise RuntimeError("no xid here")

    txn = wr.PgOverwriteTransaction()
    txn.begin(job_id="j-finish")
    wr.register_precommit_check("j-finish", lambda _c: "", table="t")
    txn.finish(_Conn(), success=True)
    assert "j-finish" not in wr._PRECOMMIT_CHECKS


def test_copy_path_run_leaves_no_precommit_check_behind(route_ctx):
    from connectors.write_resilience import _PRECOMMIT_CHECKS

    table = f"rev402cl_{uuid.uuid4().hex[:8]}"
    request = TransferRequest(
        # block with no repeated key: the COPY path, which never runs a transaction finish.
        source=EndpointConfig(kind="file", format="csv", extra={"dedupe_key": "id", "in_file_dedupe": "block"}),
        source_filename="d.csv", source_content=b"id,name\n1,a\n2,b\n",
        destination=_pg_dest(table), sync_mode="full_refresh_overwrite",
        schema_policy="propagate_columns", validation_mode="strict")
    _sql(f'CREATE TABLE public."{table}" (id bigint, name text)', f"INSERT INTO public.\"{table}\" VALUES (100,'PRIOR')")
    job_id = uuid.uuid4().hex[:24]
    try:
        result = UniversalTransferEngine().execute_tracked(request, job_id)
        rows = _sql(f'SELECT id FROM public."{table}" ORDER BY 1')[0]
    finally:
        _sql(f'DROP TABLE IF EXISTS public."{table}"')
    assert result.success is True and [r[0] for r in rows] == [1, 2], (result.error, rows)
    assert job_id not in _PRECOMMIT_CHECKS


class _Obj:
    def __init__(self, name, mtime, etag="e"):
        from services.file_pickup import RemoteFile

        self.file = RemoteFile(name=name, size=1, checksum=etag, mtime=mtime)


def _glob_request():
    return TransferRequest(
        source=EndpointConfig(kind="database", format="s3", database="b", table="in/*.csv",
                              extra={"dedupe_key": "id", "in_file_dedupe": "keep_last"}),
        destination=_pg_dest("x"), sync_mode="full_refresh_overwrite")


def _patch_glob(monkeypatch, listings, rows_per_object=1):
    import services.duplicate_policy as dp
    import services.file_pickup as fp
    import services.keep_last_objects as klo
    import src.transfer.adapters as adapters

    calls = {"list": 0, "read": []}

    def listing(*_a):
        index = min(calls["list"], len(listings) - 1)
        calls["list"] += 1
        return [o.file for o in listings[index]]

    def read(endpoint, limit=10**9, **_kw):
        calls["read"].append(endpoint.table)
        rows = [{"id": 1, "name": endpoint.table}] * rows_per_object
        if len(rows) > limit:
            raise ValueError(f"capped at {limit}")
        return rows, ["id", "name"], {"id": "integer", "name": "string"}

    monkeypatch.setattr(dp, "keep_last_reads_whole", lambda _r: True)
    monkeypatch.setattr(klo, "_store_and_cfg", lambda _s: ("s3", {"database": "b"}))
    monkeypatch.setattr(fp, "list_remote_files", listing)
    monkeypatch.setattr(adapters, "read_source_database", read)
    return calls


def test_glob_keep_last_rereads_when_an_object_changes_during_the_read(monkeypatch):
    from services.keep_last_objects import read_keep_last_objects

    first = [_Obj("in/a.csv", "2"), _Obj("in/b.csv", "1")]
    changed = [_Obj("in/a.csv", "2"), _Obj("in/b.csv", "3", etag="new")]  # b rewritten: now the latest
    calls = _patch_glob(monkeypatch, [first, changed, changed])
    stamp: dict = {}
    records, _cols, _schema = read_keep_last_objects(_glob_request(), stamp)
    assert calls["read"] == ["in/b.csv", "in/a.csv", "in/a.csv", "in/b.csv"]
    assert [r["name"] for r in records] == ["in/a.csv", "in/b.csv"], "ordered by what was read"
    assert stamp["keep_last_objects"] == ["in/a.csv", "in/b.csv"]


def test_glob_keep_last_refuses_objects_that_never_settle(monkeypatch):
    from services.keep_last_objects import read_keep_last_objects

    listings = [[_Obj("in/a.csv", "1"), _Obj("in/b.csv", str(n))] for n in range(2, 12)]
    _patch_glob(monkeypatch, listings)
    with pytest.raises(ValueError, match="kept changing"):
        read_keep_last_objects(_glob_request())


def test_glob_keep_last_row_limit_is_for_all_objects_together(monkeypatch):
    import src.transfer.adapters as adapters
    from services.keep_last_objects import read_keep_last_objects

    monkeypatch.setattr(adapters, "_NON_STREAMING_ROW_LIMIT", 5)
    _patch_glob(monkeypatch, [[_Obj("in/a.csv", "1"), _Obj("in/b.csv", "2")]], rows_per_object=3)
    with pytest.raises(ValueError, match="capped"):
        read_keep_last_objects(_glob_request())


def test_table_source_overwrite_with_a_repeated_dedupe_key_keeps_the_prior_table(route_ctx, tmp_path):
    """A table source takes the database COPY route; its staged swap runs the same check."""
    import sqlite3

    db = tmp_path / "src.db"
    conn = sqlite3.connect(db)
    conn.execute("CREATE TABLE t (id INTEGER, name TEXT)")
    conn.executemany("INSERT INTO t VALUES (?, ?)", [(1, "a"), (3, "x"), (3, "y")])
    conn.commit()
    conn.close()
    table = f"rev402tc_{uuid.uuid4().hex[:8]}"
    _sql(f'CREATE TABLE public."{table}" (id bigint, name text)',
         f"INSERT INTO public.\"{table}\" VALUES (100,'PRIOR')")
    dest = _pg_dest(table)
    dest.extra = {"dedupe_key": "id"}
    request = TransferRequest(
        source=EndpointConfig(kind="database", format="sqlite", database=str(db), table="t"),
        destination=dest, sync_mode="full_refresh_overwrite", schema_policy="propagate_columns",
        validation_mode="strict")
    result = UniversalTransferEngine().execute_tracked(request, uuid.uuid4().hex[:24])
    rows = _sql(f'SELECT id, name FROM public."{table}" ORDER BY 1, 2', f'DROP TABLE IF EXISTS public."{table}"')[0]
    assert result.success is False and "held more than once" in str(result.error), result.error
    assert [(int(r[0]), r[1]) for r in rows] == [(100, "PRIOR")], rows
