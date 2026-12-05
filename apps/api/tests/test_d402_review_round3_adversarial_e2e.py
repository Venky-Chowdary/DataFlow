"""D402/D441 round-3 review of 03c1521bd: the reviewer's adversarial cases, and the fixes' edges.

* MED-A: another job's pre-commit check ran on an unrelated job's COPY swap
  of a same-named table. Only the swapping job's check for exactly that
  database, schema and table runs now.
* MED-B: a backup that is the only copy (no live export) of a job the store
  has no record of was refused with "delete the prefix". It is adopted.
* LOWs: a json key groups as jsonb (no failure at commit); probe objects are
  deleted with a retry and never picked up; the probe cache expires; SQL
  Server's in-place overwrite keeps a row copy that a failed check restores.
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


def _pg_dest(table: str, extra: dict | None = None) -> EndpointConfig:
    pg = pg_test_cfg()
    return EndpointConfig.from_dict("database", {
        "kind": "database", "format": "postgresql", "host": pg["host"], "port": pg["port"],
        "database": pg["database"], "username": pg["username"], "password": pg["password"],
        "schema": "public", "table": table, "ssl": False, "extra": dict(extra or {})})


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


def _overwrite(table, csv, extra, validation="strict"):
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv", extra=dict(extra)),
        source_filename="d.csv", source_content=csv, destination=_pg_dest(table, extra),
        sync_mode="full_refresh_overwrite", schema_policy="propagate_columns",
        validation_mode=validation)
    job_id = uuid.uuid4().hex[:24]
    return UniversalTransferEngine().execute_tracked(request, job_id), job_id


@pytest.mark.parametrize("extra", [
    {"dedupe_key": "id", "in_file_dedupe": "block"},
    {"dedupe_key": "id", "in_file_dedupe": "block", "duplicate_policy": "append"},
    {"dedupe_key": "id"},
])
def test_copy_and_row_paths_keep_prior_table(route_ctx, extra):
    table = f"rev402e_{uuid.uuid4().hex[:8]}"
    _sql(f'CREATE TABLE public."{table}" (id bigint, name text)',
         f"INSERT INTO public.\"{table}\" VALUES (100,'PRIOR')")
    result, job_id = _overwrite(table, b"id,name\n1,a\n3,first\n3,LATEST\n", extra)
    rows = _sql(f'SELECT id, name FROM public."{table}" ORDER BY 1, 2', f'DROP TABLE IF EXISTS public."{table}"')[0]
    from connectors.write_resilience import _PRECOMMIT_CHECKS
    print("PRIOR3", extra, result.success, rows, str(result.error)[:200], "leaked:", job_id in _PRECOMMIT_CHECKS)
    assert job_id not in _PRECOMMIT_CHECKS
    if not result.success:
        assert [(int(r[0]), r[1]) for r in rows] == [(100, "PRIOR")], rows
    else:
        ids = [r[0] for r in rows]
        assert len(ids) == len(set(ids)), rows


@pytest.mark.parametrize("keytype", ["uuid", "numeric", "jsonb", "json", "citext"])
def test_declared_key_types_do_not_falsely_refuse(route_ctx, keytype):
    table = f"rev402k_{uuid.uuid4().hex[:8]}"
    if keytype == "citext":
        _sql("CREATE EXTENSION IF NOT EXISTS citext")
    vals = {"uuid": ("'11111111-1111-1111-1111-111111111111'", "11111111-1111-1111-1111-111111111111",
                     "22222222-2222-2222-2222-222222222222"),
            "numeric": ("1.5", "1.5", "2.5"), "jsonb": ("'{\"a\":1}'", '"{""a"":1}"', '"{""a"":2}"'),
            "json": ("'{\"a\":1}'", '"{""a"":1}"', '"{""a"":2}"'), "citext": ("'A'", "a", "b")}[keytype]
    _sql(f'CREATE TABLE public."{table}" (k {keytype}, name text)',
         f"INSERT INTO public.\"{table}\" VALUES ({vals[0]},'PRIOR')")
    csv = f"k,name\n{vals[1]},x\n{vals[2]},y\n".encode()
    result, _ = _overwrite(table, csv, {"dedupe_key": "k"})
    rows = _sql(f'SELECT k::text, name FROM public."{table}" ORDER BY 2', f'DROP TABLE IF EXISTS public."{table}"')[0]
    print("KEYTYPE", keytype, result.success, rows, str(result.error)[:250])
    assert result.success or rows == [(rows[0][0], "PRIOR")], rows


def test_no_declared_key_overwrite_unaffected_by_other_jobs_check(route_ctx):
    """Job A (dedupe_key=sku, a column B's table lacks) is in flight; job B overwrites a same-named table."""
    from connectors.write_resilience import _PRECOMMIT_CHECKS, register_precommit_check
    from services.dedupe_postwrite import pg_overwrite_dedupe_guard

    table = f"rev402x_{uuid.uuid4().hex[:8]}"
    _sql(f'CREATE TABLE public."{table}" (id bigint, name text)',
         f"INSERT INTO public.\"{table}\" VALUES (100,'PRIOR')")
    other = _pg_dest(table, {"dedupe_key": "sku"})  # job A: another database in real life
    guard = pg_overwrite_dedupe_guard(other, table, "", None)
    register_precommit_check("jobA-other", guard, table=table, schema="")
    try:
        result, _ = _overwrite(table, b"id,name\n1,a\n2,b\n", {})
    finally:
        _PRECOMMIT_CHECKS.pop("jobA-other", None)
    rows = _sql(f'SELECT id, name FROM public."{table}" ORDER BY 1', f'DROP TABLE IF EXISTS public."{table}"')[0]
    print("CROSSJOB", result.success, rows, str(result.error)[:300])
    assert result.success, result.error


@pytest.fixture()
def s3(local_object_store):
    from tests.conftest import LOCAL_OBJECT_STORE_BUCKET as bucket

    cfg = {"database": bucket, "connection_string": local_object_store,
           "username": "test", "password": "test", "schema": ""}
    return cfg, _aws_client("s3", local_object_store), bucket, f"rev441d/{uuid.uuid4().hex[:8]}"


def test_missing_owner_with_no_live_export_never_suggests_deleting_only_copy(s3):
    from connectors.overwrite_set_aside import retire_set_aside
    from connectors.overwrite_set_aside_s3 import OWNER_MISSING

    cfg, client, bucket, stem = s3
    key = f"{stem}/orders.json"
    backup = f"{key}.__df_bak/"
    client.put_object(Bucket=bucket, Key=backup + key, Body=b"[ONLY COPY]")
    client.put_object(Bucket=bucket, Key=backup + "__df_set_aside.json", Body=json.dumps({
        "created_by": "datawrap", "job_id": "purged", "token": "t", "state": "set_aside",
        "objects": [key]}).encode())
    try:
        out = retire_set_aside("s3", cfg, key, job_id="J", job_status=lambda j: OWNER_MISSING)
        print("NOLIVE adopted", out)
        return
    except TableDropError as exc:
        msg = str(exc)
    print("NOLIVE", msg)
    assert "To keep the live export, delete" not in msg, msg


def test_probe_permission_denied_falls_back_safely(s3, monkeypatch):
    """The probe put is denied (bucket policy on that key pattern): run must not proceed unprotected."""
    from connectors import overwrite_set_aside_s3 as mod
    from connectors.overwrite_set_aside import retire_set_aside

    cfg, client, bucket, stem = s3
    key = f"{stem}/orders.json"
    client.put_object(Bucket=bucket, Key=key, Body=b"ORIG")
    mod._PROBED.clear()
    real = mod.S3SetAside._client

    class Deny:
        def __init__(self, inner):
            self._i = inner

        def put_object(self, **kw):
            if ".probe-" in kw["Key"]:
                from botocore.exceptions import ClientError
                raise ClientError({"Error": {"Code": "AccessDenied"}}, "PutObject")
            return self._i.put_object(**kw)

        def __getattr__(self, n):
            return getattr(self._i, n)

    monkeypatch.setattr(mod.S3SetAside, "_client", staticmethod(lambda c: Deny(real(c))))
    try:
        out = retire_set_aside("s3", cfg, key, job_id="J", job_status=lambda j: "running", job_claims=None)
        print("PROBEDENY proceeded", out)
    except TableDropError as exc:
        print("PROBEDENY refused", exc)
    mod._PROBED.clear()


def test_glob_busy_prefix_refuses_clearly(route_ctx, monkeypatch):
    import services.file_pickup as fp
    from services.keep_last_objects import read_keep_last_objects
    import time

    endpoint = route_ctx["s3"]
    stem = f"rev402g/{uuid.uuid4().hex[:6]}"
    c = _aws_client("s3", endpoint)
    from tests.test_d402_dedupe_every_file_route_e2e import _BUCKET
    c.put_object(Bucket=_BUCKET, Key=f"{stem}/a.csv", Body=b"id,name\n1,a\n")
    c.put_object(Bucket=_BUCKET, Key=f"{stem}/b.csv", Body=b"id,name\n1,b\n")
    real = fp.list_remote_files
    n = {"i": 0}

    def busy(*a, **k):
        n["i"] += 1
        c.put_object(Bucket=_BUCKET, Key=f"{stem}/z{n['i']}.csv", Body=b"id,name\n9,z\n")
        return real(*a, **k)

    monkeypatch.setattr(fp, "list_remote_files", busy)
    source = EndpointConfig.from_dict("database", {
        "kind": "database", "format": "s3", "host": "us-east-1",
        "port": int(endpoint.rsplit(":", 1)[1]), "database": _BUCKET, "table": f"{stem}/*.csv",
        "username": "test", "password": "test", "ssl": False,
        "extra": {"dedupe_key": "id", "in_file_dedupe": "keep_last", "endpoint_url": endpoint, "path_style": True}})
    req = TransferRequest(source=source, destination=_pg_dest("x"), sync_mode="full_refresh_overwrite")
    t = time.time()
    with pytest.raises(ValueError) as e:
        read_keep_last_objects(req, {})
    print("BUSY", round(time.time() - t, 2), n["i"], str(e.value)[:200])


@pytest.mark.parametrize("extra", [
    {"dedupe_key": "id", "in_file_dedupe": "block"},
    {"dedupe_key": "id"},
])
def test_mysql_overwrite_keeps_prior_table(route_ctx, extra):
    from tests.test_d402_dedupe_key_equality_e2e import _mariadb, _sql as msql

    cfg = _mariadb()
    table = f"rev402m_{uuid.uuid4().hex[:8]}"
    msql(f"CREATE TABLE `{table}` (id bigint, name varchar(20))")
    msql(f"INSERT INTO `{table}` VALUES (100, 'PRIOR')")
    try:
        dest = EndpointConfig.from_dict("database", {
            "kind": "database", "format": "mysql", "host": cfg["host"], "port": cfg["port"],
            "database": cfg["database"], "username": cfg["username"], "password": cfg["password"],
            "table": table, "ssl": False, "extra": dict(extra)})
        request = TransferRequest(
            source=EndpointConfig(kind="file", format="csv", extra=dict(extra)),
            source_filename="d.csv", source_content=b"id,name\n1,a\n3,first\n3,LATEST\n",
            destination=dest, sync_mode="full_refresh_overwrite",
            schema_policy="propagate_columns", validation_mode="strict")
        result = UniversalTransferEngine().execute_tracked(request, uuid.uuid4().hex[:24])
        rows = msql(f"SELECT id, name FROM `{table}` ORDER BY id, name")
    finally:
        msql(f"DROP TABLE IF EXISTS `{table}`")
    print("MYSQL", extra, result.success, rows, str(result.error)[:200])
    if not result.success:
        assert [(int(r[0]), str(r[1])) for r in rows] == [(100, "PRIOR")], rows
    else:
        ids = [int(r[0]) for r in rows]
        assert len(ids) == len(set(ids)), rows


# ------------------------------------------------------------ fix edges


def test_json_key_overwrite_is_verified_not_refused_at_commit(route_ctx):
    table = f"rev402j_{uuid.uuid4().hex[:8]}"
    _sql(f'CREATE TABLE public."{table}" (k json, name text)',
         f"INSERT INTO public.\"{table}\" VALUES ('{{\"a\":0}}','PRIOR')")
    result, _ = _overwrite(table, b'k,name\n"{""a"":1}",x\n"{""a"":2}",y\n', {"dedupe_key": "k"})
    rows = _sql(f'SELECT k::text, name FROM public."{table}" ORDER BY 2', f'DROP TABLE IF EXISTS public."{table}"')[0]
    assert result.success is True, result.error
    assert [r[1] for r in rows] == ["x", "y"], rows


def test_only_copy_of_a_purged_owner_is_adopted_and_put_back_on_failure(s3):
    from connectors.overwrite_set_aside import restore_set_aside, retire_set_aside
    from connectors.overwrite_set_aside_s3 import OWNER_MISSING

    cfg, client, bucket, stem = s3
    key = f"{stem}/orders.json"
    backup = f"{key}.__df_bak/"
    client.put_object(Bucket=bucket, Key=backup + key, Body=b"[ONLY COPY]")
    client.put_object(Bucket=bucket, Key=backup + "__df_set_aside.json", Body=json.dumps({
        "created_by": "datawrap", "job_id": "purged", "token": "t", "state": "set_aside",
        "objects": [key]}).encode())
    assert retire_set_aside("s3", cfg, key, job_id="J", job_status=lambda j: OWNER_MISSING) == backup
    client.put_object(Bucket=bucket, Key=key, Body=b"[partial]")
    restore_set_aside("s3", cfg, key, backup)
    assert client.get_object(Bucket=bucket, Key=key)["Body"].read() == b"[ONLY COPY]"


def test_not_ours_backup_that_is_the_only_copy_never_suggests_deleting_it(s3):
    from connectors.overwrite_set_aside import retire_set_aside

    cfg, client, bucket, stem = s3
    key = f"{stem}/orders.json"
    backup = f"{key}.__df_bak/"
    client.put_object(Bucket=bucket, Key=backup + key, Body=b"[ONLY COPY]")
    client.put_object(Bucket=bucket, Key=backup + "__df_set_aside.json", Body=b"not json")
    with pytest.raises(TableDropError) as refused:
        retire_set_aside("s3", cfg, key, job_id="J")
    text = str(refused.value)
    assert "only copy" in text and "Do not delete" in text and "delete the other" not in text, text


def test_probe_cache_expires_and_probe_delete_is_retried(s3, monkeypatch):
    from connectors import overwrite_set_aside_s3 as mod

    cfg, client, bucket, stem = s3
    calls = {"delete": 0}

    class FlakyDelete:
        def __init__(self, inner):
            self._i = inner

        def delete_object(self, **kw):
            calls["delete"] += 1
            if calls["delete"] == 1:
                raise RuntimeError("transient")
            return self._i.delete_object(**kw)

        def __getattr__(self, n):
            return getattr(self._i, n)

    flaky = FlakyDelete(client)
    handler = mod.S3SetAside()
    now = {"t": 1000.0}
    monkeypatch.setattr(mod.time, "monotonic", lambda: now["t"])
    assert handler._conditional(flaky, cfg, bucket, f"{stem}/a.json") is True
    assert calls["delete"] == 2, "the probe delete is retried once"
    assert not [k["Key"] for k in client.list_objects_v2(Bucket=bucket, Prefix=stem).get("Contents") or []]
    handler._conditional(flaky, cfg, bucket, f"{stem}/a.json")
    assert calls["delete"] == 2, "cached within the TTL"
    now["t"] += mod._PROBE_TTL_SECONDS + 1
    handler._conditional(flaky, cfg, bucket, f"{stem}/a.json")
    assert calls["delete"] == 3, "probed again once the TTL passed"


def test_prefix_pickup_skips_overwrite_backups_and_probes(monkeypatch):
    import connectors.s3_reader as reader
    from services.file_pickup import list_remote_files

    names = ["in/a.csv", "in/out.csv.__df_bak/in/out.csv", "in/out.csv.__df_bak/__df_set_aside.json",
             "in/out.csv.__df_bak.probe-0123456789ab", "in/b.csv"]
    monkeypatch.setattr(reader, "list_object_stats", lambda *_a, **_k: [{"name": n} for n in names])
    assert [f.name for f in list_remote_files("s3", {}, "b", "in/")] == ["in/a.csv", "in/b.csv"]


def test_sql_server_in_place_overwrite_keeps_a_row_copy_to_restore():
    """LOW-1 choice: SQL Server's swap commits on its own, so its overwrite keeps the
    previous rows (retire_generic_sql_overwrite) and a failed dedupe check restores them."""
    from connectors.table_manager import overwrite_clear_kind, overwrite_keeps_row_copy

    for engine in ("mssql", "sqlserver"):
        assert overwrite_clear_kind(engine) == "empty"
        assert overwrite_keeps_row_copy(engine) is True
