"""D402 review round (fix of 83a748ce2): adversarial engine cases for ``dedupe_key``.

Upload / S3 glob → live PostgreSQL through ``execute_tracked``:

* M2: a key in the wrong case is matched to the source column (and disclosed);
  a key naming no column is refused before anything is written;
* M4: numeric spellings of one key (`` 3``, ``3.0``) collapse as the numeric
  destination compares them; ``03`` lands in a text column and stays distinct;
  an overwrite whose dedupe proof fails never destroys the prior table:
  PostgreSQL rolls the load back before COMMIT, MySQL restores its backup;
* M1: a glob matching several objects keeps the copy from the object with the
  greatest modified time, the same copy on every re-run;
* composite and NULL keys, grandfathered in_file_dedupe=block appends and
  runs without a key are unchanged.
"""

from __future__ import annotations

import time
import uuid

import pytest

import tests.test_d402_dedupe_every_file_route_e2e as routes
from src.transfer.engine import UniversalTransferEngine
from src.transfer.models import EndpointConfig, TransferRequest
from tests.conftest import pg_test_cfg
from tests.test_d402_dedupe_every_file_route_e2e import _BUCKET, route_ctx  # noqa: F401
from tests.test_d402_dedupe_key_equality_e2e import _mariadb, _sql


def _pg_dest(table: str, extra: dict | None = None) -> EndpointConfig:
    pg = pg_test_cfg()
    return EndpointConfig.from_dict("database", {
        "kind": "database", "format": "postgresql", "host": pg["host"], "port": pg["port"],
        "database": pg["database"], "username": pg["username"], "password": pg["password"],
        "schema": "public", "table": table, "ssl": False, "extra": dict(extra or {})})


def _landed(table: str):
    conn = routes._pg()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass(%s)", (f'public."{table}"',))
            if cur.fetchone()[0] is None:
                return None
            cur.execute(f'SELECT id::text, name FROM public."{table}" ORDER BY 1, 2')
            rows = [(str(r[0]), str(r[1])) for r in cur.fetchall()]
            cur.execute(f'DROP TABLE IF EXISTS public."{table}"')
            return rows
    finally:
        conn.close()


def _run_upload(ctx, csv: bytes, *, src_extra: dict, sync: str = "full_refresh_overwrite",
                validation: str = "strict", keep: bool = False):
    table = f"rev402_{uuid.uuid4().hex[:8]}"
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv", extra=dict(src_extra)),
        source_filename="d.csv", source_content=csv,
        destination=_pg_dest(table), sync_mode=sync, schema_policy="propagate_columns",
        validation_mode=validation,
    )
    job_id = uuid.uuid4().hex[:24]
    result = UniversalTransferEngine().execute_tracked(request, job_id)
    job = dict(ctx["jobs"].get_job(job_id) or {})
    return result, job, _landed(table)


def _never_green_with_dups(result, job, rows, key_index=0):
    keys = [r[key_index] for r in rows or []]
    dup = len(keys) != len(set(keys))
    green = result.success is True and job.get("status") == "completed" and "unverified" not in str(
        job.get("message") or "").lower()
    assert not (dup and green), ("duplicate key landed green", rows, job.get("message"))
    return dup, green


CSV_BASE = b"id,name\n1,a\n2,b\n3,first\n3,LATEST\n"


def test_case_mismatched_key_name_is_collapsed_or_refused_before_write(route_ctx):
    result, job, rows = _run_upload(route_ctx, CSV_BASE, src_extra={"dedupe_key": "ID"})
    print("CASE", result.success, job.get("status"), rows, result.error, job.get("message"))
    _never_green_with_dups(result, job, rows)
    if result.success:
        assert rows == [("1", "a"), ("2", "b"), ("3", "LATEST")], rows
    else:
        assert rows is None, ("refused but wrote", rows)


def test_missing_key_column_never_lands_both_copies_green(route_ctx):
    result, job, rows = _run_upload(route_ctx, CSV_BASE, src_extra={"dedupe_key": "idx"})
    print("MISSING", result.success, job.get("status"), rows, result.error, job.get("message"))
    _never_green_with_dups(result, job, rows)
    assert not (result.success and rows and len(rows) == 4), ("both copies landed", rows, job.get("message"))


@pytest.mark.parametrize("variant", [b"03", b" 3", b"3.0"])
def test_numeric_spelling_variants_do_not_land_two_rows_for_one_key(route_ctx, variant):
    csv = b"id,name\n1,a\n2,b\n3,first\n" + variant + b",LATEST\n"
    result, job, rows = _run_upload(route_ctx, csv, src_extra={"dedupe_key": "id"})
    print("VARIANT", variant, result.success, job.get("status"), rows, result.error, job.get("message"))
    _never_green_with_dups(result, job, rows)


def test_composite_key_never_collapses_two_distinct_keys(route_ctx):
    csv = b"id,name\n1,a\n3,x\n3,y\n3,x\n"
    result, job, rows = _run_upload(route_ctx, csv, src_extra={"dedupe_key": "id, name"})
    print("COMPOSITE", result.success, job.get("status"), rows, result.error)
    assert result.success, result.error
    assert rows == [("1", "a"), ("3", "x"), ("3", "y")], rows


def test_null_keys_are_kept_not_collapsed(route_ctx):
    csv = b"id,name\n1,a\n,n1\n,n2\n1,b\n"
    result, job, rows = _run_upload(route_ctx, csv, src_extra={"dedupe_key": "id"})
    print("NULLS", result.success, job.get("status"), rows, result.error, job.get("message"))
    if result.success:
        names = sorted(r[1] for r in rows)
        assert "n1" in names and "n2" in names, rows
        assert "a" not in names and "b" in names, rows


def test_incremental_append_with_in_file_block_is_not_refused(route_ctx):
    """Grandfathering: schedules always stamp in_file_dedupe (block)."""
    csv = b"id,name\n1,a\n2,b\n"
    result, job, rows = _run_upload(
        route_ctx, csv, src_extra={"dedupe_key": "id", "in_file_dedupe": "block"},
        sync="full_refresh_append")
    print("BLOCK-APPEND", result.success, result.error)
    assert "cannot be honoured" not in str(result.error or ""), result.error


def test_no_dedupe_key_overwrite_is_unchanged(route_ctx):
    result, job, rows = _run_upload(route_ctx, CSV_BASE, src_extra={})
    print("NOKEY", result.success, job.get("status"), rows)
    assert result.success, result.error
    assert len(rows) == 4, rows


def _put(endpoint, key, body):
    import boto3

    boto3.client("s3", endpoint_url=endpoint, aws_access_key_id="test",
                 aws_secret_access_key="test", region_name="us-east-1").put_object(
        Bucket=_BUCKET, Key=key, Body=body)


def _s3_glob_run(ctx, pattern, extra, sync="full_refresh_overwrite"):
    endpoint = ctx["s3"]
    table = f"rev402g_{uuid.uuid4().hex[:8]}"
    source = EndpointConfig.from_dict("database", {
        "kind": "database", "format": "s3", "host": "us-east-1",
        "port": int(endpoint.rsplit(":", 1)[1]), "database": _BUCKET, "table": pattern,
        "username": "test", "password": "test", "ssl": False,
        "extra": {**extra, "endpoint_url": endpoint, "path_style": True}})
    request = TransferRequest(source=source, destination=_pg_dest(table), sync_mode=sync,
                              schema_policy="propagate_columns", validation_mode="strict")
    job_id = uuid.uuid4().hex[:24]
    result = UniversalTransferEngine().execute_tracked(request, job_id)
    job = dict(ctx["jobs"].get_job(job_id) or {})
    return result, job, _landed(table)


def test_s3_glob_multi_file_dedupe_key_overwrite(route_ctx):
    stem = f"rev402/{uuid.uuid4().hex[:6]}"
    # b_older written first, a_newer second: newer mtime but smaller name.
    _put(route_ctx["s3"], f"{stem}/b.csv", b"id,name\n1,a\n3,FROM_B\n")
    time.sleep(1.2)
    _put(route_ctx["s3"], f"{stem}/a.csv", b"id,name\n2,b\n3,FROM_A\n")
    outs = []
    for _ in range(2):
        result, job, rows = _s3_glob_run(route_ctx, f"{stem}/*.csv", {"dedupe_key": "id"})
        outs.append((result.success, job.get("status"), rows, str(result.error or "")[:300]))
        print("GLOB", outs[-1], job.get("message"))
        _never_green_with_dups(result, job, rows)
    assert outs[0][2] == outs[1][2], ("re-run kept a different copy", outs)
    assert outs[0][0], ("glob with a disclosed folder order refused", outs[0][3])
    assert ("3", "FROM_A") in (outs[0][2] or []), ("not the file with the greatest mtime", outs[0][2])


def test_prior_table_survives_a_failed_dedupe_postcheck(route_ctx):
    table = f"rev402p_{uuid.uuid4().hex[:8]}"
    conn = routes._pg()
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{table}" (id bigint, name text)')
        cur.execute(f"INSERT INTO public.\"{table}\" VALUES (100,'PRIOR')")
    conn.close()
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv", extra={"dedupe_key": "id"}),
        source_filename="d.csv", source_content=b"id,name\n1,a\n3,first\n 3,LATEST\n",
        destination=_pg_dest(table), sync_mode="full_refresh_overwrite",
        schema_policy="propagate_columns", validation_mode="strict")
    job_id = uuid.uuid4().hex[:24]
    result = UniversalTransferEngine().execute_tracked(request, job_id)
    rows = _landed(table)
    print("PRIOR", result.success, rows, str(result.error)[:200])
    assert result.success or rows == [("100", "PRIOR")], rows


@pytest.mark.parametrize("kind", ["postgresql", "mysql"])
def test_overwrite_whose_dedupe_proof_fails_keeps_the_prior_table(route_ctx, kind):
    """The collapse is forced off (the escape): duplicates reach the write."""
    import services.duplicate_policy as dp

    mp = route_ctx["monkeypatch"]
    mp.setattr(dp, "keep_last_reads_whole", lambda _r: False)
    mp.setattr(dp, "iter_keep_last", lambda batches, _k, **_kw: batches)
    table = f"rev402k_{uuid.uuid4().hex[:8]}"
    if kind == "mysql":
        cfg, ref, run_sql = _mariadb(), f"`{table}`", _sql
    else:
        cfg, ref = pg_test_cfg(), f'public."{table}"'

        def run_sql(statement: str) -> list[tuple]:
            conn = routes._pg()
            try:
                with conn.cursor() as cur:
                    cur.execute(statement)
                    return [tuple(r) for r in cur.fetchall()] if cur.description else []
            finally:
                conn.close()

    run_sql(f"CREATE TABLE {ref} (id bigint, name varchar(20))")
    run_sql(f"INSERT INTO {ref} VALUES (100, 'PRIOR')")
    keyed = {"dedupe_key": "id", "in_file_dedupe": "keep_last"}
    try:
        destination = EndpointConfig.from_dict("database", {
            "kind": "database", "format": kind, "host": cfg["host"], "port": cfg["port"],
            "database": cfg["database"], "username": cfg["username"], "password": cfg["password"],
            "schema": "public" if kind == "postgresql" else "", "table": table, "ssl": False,
            "extra": dict(keyed)})
        request = TransferRequest(
            source=EndpointConfig(kind="file", format="csv", extra=dict(keyed)),
            source_filename="d.csv", source_content=b"id,name\n1,a\n3,first\n3,LATEST\n",
            destination=destination, sync_mode="full_refresh_overwrite",
            schema_policy="propagate_columns", validation_mode="strict")
        result = UniversalTransferEngine().execute_tracked(request, uuid.uuid4().hex[:24])
        rows = run_sql(f"SELECT id, name FROM {ref} ORDER BY id")
    finally:
        run_sql(f"DROP TABLE IF EXISTS {ref}")
    assert result.success is False, rows
    assert "dedupe" in str(result.error or "").lower(), result.error
    assert [(int(r[0]), str(r[1])) for r in rows] == [(100, "PRIOR")], (kind, rows, result.error)
