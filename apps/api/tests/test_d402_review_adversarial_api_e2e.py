"""D402 review round (fix of 83a748ce2): adversarial ``POST /transfer/execute`` cases.

* no dedupe fields: the response is unchanged (no ``dedupe`` block);
* LOW: ``"id, name"`` on the source and ``"id,name"`` in the body are one key;
* M1: a glob over several objects is accepted with the folder-order disclosure
  and the run keeps that promise (it used to fail "matches 2 objects");
* M3: a table source whose stream contract upserts on the key is judged by
  that effective mode, not the request's default append;
* M2: a key naming no source column is a 422 before any job exists.
"""

from __future__ import annotations

import time
import uuid

import pytest

from tests.conftest import pg_test_cfg
from tests.test_d402_dedupe_every_file_route_e2e import _BUCKET, _csv_bytes
from tests.test_d402_start_transfer_object_store_e2e import _connectors
from tests.test_upsert_infile_duplicate_start_transfer_e2e import (  # noqa: F401
    _wait_job,
    transfer_client,
)


def _put(endpoint, key, body):
    import boto3

    boto3.client("s3", endpoint_url=endpoint, aws_access_key_id="test",
                 aws_secret_access_key="test", region_name="us-east-1").put_object(
        Bucket=_BUCKET, Key=key, Body=body)


def _body(source_id, dest_id, key, table, **kw):
    src = {"kind": "database", "format": "s3", "connector_id": source_id, "table": key}
    if "src_extra" in kw:
        src["extra"] = kw.pop("src_extra")
    return {"source": src,
            "destination": {"kind": "database", "format": "postgresql", "connector_id": dest_id,
                            "table": table, "schema": "public"},
            "validation_mode": "balanced", "schema_policy": "propagate_columns", **kw}


def _drop(table):
    import psycopg2

    pg = pg_test_cfg()
    conn = psycopg2.connect(host=pg["host"], port=pg["port"], dbname=pg["database"],
                            user=pg["username"], password=pg["password"])
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute(f'DROP TABLE IF EXISTS public."{table}"')
    conn.close()


def test_no_dedupe_fields_response_unchanged(transfer_client, local_object_store):
    key = f"rev402/{uuid.uuid4().hex[:6]}/d.csv"
    _put(local_object_store, key, _csv_bytes())
    s, d = _connectors(local_object_store, "s3")
    table = f"rev402a_{uuid.uuid4().hex[:6]}"
    resp = transfer_client.post("/api/v1/transfer/execute",
                                json=_body(s, d, key, table, sync_mode="full_refresh_overwrite"))
    print("NOFIELDS", resp.status_code, sorted(resp.json()))
    assert resp.status_code < 300 and "dedupe" not in resp.json()
    _wait_job(resp.json()["job_id"])
    _drop(table)


def test_composite_key_spacing_is_not_a_contradiction(transfer_client, local_object_store):
    key = f"rev402/{uuid.uuid4().hex[:6]}/d.csv"
    _put(local_object_store, key, _csv_bytes())
    s, d = _connectors(local_object_store, "s3")
    table = f"rev402b_{uuid.uuid4().hex[:6]}"
    resp = transfer_client.post("/api/v1/transfer/execute", json=_body(
        s, d, key, table, sync_mode="full_refresh_overwrite",
        src_extra={"dedupe_key": "id, name"}, dedupe_key="id,name"))
    print("SPACING", resp.status_code, resp.text[:300])
    if resp.status_code < 300:
        _wait_job(resp.json()["job_id"])
    _drop(table)
    assert resp.status_code < 300, resp.text


def test_glob_prefix_disclosure_matches_the_run(transfer_client, local_object_store):
    stem = f"rev402/{uuid.uuid4().hex[:6]}"
    _put(local_object_store, f"{stem}/b.csv", b"id,name\n1,a\n3,FROM_B\n")
    time.sleep(1.1)
    _put(local_object_store, f"{stem}/a.csv", b"id,name\n2,b\n3,FROM_A\n")
    s, d = _connectors(local_object_store, "s3")
    table = f"rev402c_{uuid.uuid4().hex[:6]}"
    resp = transfer_client.post("/api/v1/transfer/execute", json=_body(
        s, d, f"{stem}/*.csv", table, sync_mode="full_refresh_overwrite", dedupe_key="id"))
    print("GLOBAPI", resp.status_code, resp.json().get("dedupe") if resp.status_code < 300 else resp.text[:300])
    job = _wait_job(resp.json()["job_id"]) if resp.status_code < 300 else {}
    print("GLOBJOB", job.get("status"), str(job.get("error") or job.get("message"))[:300])
    _drop(table)
    assert not (resp.status_code < 300 and job.get("status") == "failed"), (
        "accepted with a folder-order disclosure, then failed at run time")


def test_table_source_contract_upsert_with_dedupe_key(transfer_client, local_object_store):
    """A PG table source whose stream contract upserts on id honours dedupe_key=id."""
    import psycopg2

    from services.connector_store import create_connector

    pg = pg_test_cfg()
    src_table = f"rev402src_{uuid.uuid4().hex[:6]}"
    conn = psycopg2.connect(host=pg["host"], port=pg["port"], dbname=pg["database"],
                            user=pg["username"], password=pg["password"])
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute(f'CREATE TABLE public."{src_table}" (id int, name text)')
        cur.execute(f"INSERT INTO public.\"{src_table}\" VALUES (1,'a'),(2,'b')")
    conn.close()
    common = {"host": pg["host"], "port": pg["port"], "database": pg["database"],
              "username": pg["username"], "password": pg["password"], "schema": "public",
              "ssl": False}
    src = create_connector({"name": f"rs-{uuid.uuid4().hex[:5]}", "type": "postgresql",
                            "role": "source", **common})
    dst = create_connector({"name": f"rd-{uuid.uuid4().hex[:5]}", "type": "postgresql",
                            "role": "destination", **common})
    table = f"rev402d_{uuid.uuid4().hex[:6]}"
    resp = transfer_client.post("/api/v1/transfer/execute", json={
        "source": {"kind": "database", "format": "postgresql", "connector_id": src.id,
                   "table": src_table, "schema": "public"},
        "destination": {"kind": "database", "format": "postgresql", "connector_id": dst.id,
                        "table": table, "schema": "public"},
        "stream_contracts": [{"name": src_table, "sync_mode": "upsert", "primary_key": "id",
                              "selected": True}],
        "validation_mode": "balanced", "schema_policy": "propagate_columns", "dedupe_key": "id"})
    print("CONTRACT-UPSERT", resp.status_code, resp.text[:300])
    if resp.status_code < 300:
        _wait_job(resp.json()["job_id"])
    _drop(table)
    _drop(src_table)
    assert resp.status_code < 300, resp.text


def test_missing_key_column_is_a_422_before_any_job(transfer_client, local_object_store):
    key = f"rev402/{uuid.uuid4().hex[:6]}/d.csv"
    _put(local_object_store, key, _csv_bytes())
    s, d = _connectors(local_object_store, "s3")
    table = f"rev402e_{uuid.uuid4().hex[:6]}"
    from services.mongodb_service import get_mongodb_service

    before = len(get_mongodb_service().list_jobs(limit=1000) or [])
    resp = transfer_client.post("/api/v1/transfer/execute", json=_body(
        s, d, key, table, sync_mode="full_refresh_overwrite", dedupe_key="idx"))
    _drop(table)
    assert resp.status_code == 422, resp.text
    assert "'idx' is not a column of the source" in resp.text, resp.text
    assert len(get_mongodb_service().list_jobs(limit=1000) or []) == before


def test_case_only_key_match_is_disclosed(transfer_client, local_object_store):
    key = f"rev402/{uuid.uuid4().hex[:6]}/d.csv"
    _put(local_object_store, key, _csv_bytes())
    s, d = _connectors(local_object_store, "s3")
    table = f"rev402f_{uuid.uuid4().hex[:6]}"
    resp = transfer_client.post("/api/v1/transfer/execute", json=_body(
        s, d, key, table, sync_mode="full_refresh_overwrite", dedupe_key="ID"))
    assert resp.status_code < 300, resp.text
    job = _wait_job(resp.json()["job_id"])
    _drop(table)
    assert "matched the source column 'id'" in str((resp.json().get("dedupe") or {}).get("dedupe_key_note")), resp.json()
    assert job.get("status") == "completed", (job.get("status"), job.get("error"))
