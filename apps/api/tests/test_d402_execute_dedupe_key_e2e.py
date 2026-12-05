"""D402 / D367 — ``dedupe_key`` alone is honoured on every way a run is asked for.

QA (build 70cb): an S3 CSV (id 3 twice) sent to PostgreSQL with
``full_refresh_overwrite`` and ``dedupe_key=id`` landed both copies of id 3
under a green "Row fidelity verified (31 rows)". Root cause:
``POST /transfer/execute`` had no ``dedupe_key`` field and ignored unknown
body keys, so the run was a plain overwrite. Behind it, the engine collapsed
only when ``in_file_dedupe=keep_last`` was also stamped (``start_transfer``
stamps it; nobody else did).

* REST ``/execute`` and form ``/run``: the key is honoured (one row per key,
  the last copy) and the collapse is disclosed in the response; a key the
  route cannot honour (append) is a 422 and no table is written.
* Engine: a request carrying only ``dedupe_key`` (on the source, the
  destination, or both) lands one row per key on S3, upload and SFTP; an
  append that carries one is refused before anything is written.
* D367: an overwrite rerun into the table it made (now with a PK on id) is
  not refused by the dry run as "duplicate keys", since keep_last collapses
  them first.
"""

from __future__ import annotations

import uuid

import pytest

import tests.test_d402_dedupe_every_file_route_e2e as routes
from src.transfer.engine import UniversalTransferEngine
from src.transfer.models import EndpointConfig, TransferRequest
from tests.conftest import pg_test_cfg
from tests.test_d402_dedupe_every_file_route_e2e import (  # noqa: F401
    _BUCKET,
    _csv_bytes,
    _expected,
    route_ctx,
)
from tests.test_d402_start_transfer_object_store_e2e import _connectors
from tests.test_upsert_infile_duplicate_start_transfer_e2e import (  # noqa: F401
    _wait_job,
    transfer_client,
)


def _sql(*statements: str) -> list[list[tuple]]:
    conn = routes._pg()
    out: list[list[tuple]] = []
    try:
        with conn.cursor() as cur:
            for sql in statements:
                cur.execute(sql)
                if cur.description:
                    out.append(cur.fetchall())
    finally:
        conn.close()
    return out


def _landed(table: str) -> list[tuple] | None:
    """(id, name) rows of ``table`` and drop it; None when it was never made."""
    exists = _sql(f"SELECT to_regclass('public.\"{table}\"')")[0][0][0]
    if exists is None:
        return None
    rows = _sql(f'SELECT id, name FROM public."{table}" ORDER BY id, name',
                f'DROP TABLE IF EXISTS public."{table}"')[0]
    return [(int(r[0]), str(r[1])) for r in rows]


def _put_csv(endpoint: str) -> str:
    import boto3

    key = f"d402/{uuid.uuid4().hex[:6]}/dups.csv"
    boto3.client(
        "s3", endpoint_url=endpoint, aws_access_key_id="test",
        aws_secret_access_key="test", region_name="us-east-1",
    ).put_object(Bucket=_BUCKET, Key=key, Body=_csv_bytes())
    return key


# ---------------------------------------------------------------------------
# REST: POST /transfer/execute (JSON) and POST /transfer/run (form)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("where", ["top_level", "source_extra"])
def test_execute_dedupe_key_overwrite_lands_one_row_per_key_and_discloses(
    transfer_client, local_object_store, where
) -> None:
    if not local_object_store:
        pytest.fail("moto is required for the S3 execute route")
    key = _put_csv(local_object_store)
    source_id, dest_id = _connectors(local_object_store, "s3")
    table = f"d402_ex_{uuid.uuid4().hex[:6]}"
    source = {"kind": "database", "format": "s3", "connector_id": source_id, "table": key}
    body = {
        "source": {**source, **({"extra": {"dedupe_key": "id"}} if where == "source_extra" else {})},
        "destination": {"kind": "database", "format": "postgresql", "connector_id": dest_id,
                        "table": table, "schema": "public"},
        "sync_mode": "full_refresh_overwrite", "validation_mode": "balanced",
        "schema_policy": "propagate_columns",
        **({"dedupe_key": "id"} if where == "top_level" else {}),
    }
    resp = transfer_client.post("/api/v1/transfer/execute", json=body)
    assert resp.status_code < 300, resp.text
    payload = resp.json()
    job = _wait_job(str(payload.get("job_id") or ""))
    rows = _landed(table)
    assert rows == _expected(), (where, None if rows is None else len(rows), job.get("message"))
    assert job.get("status") == "completed", (job.get("status"), job.get("error"))
    if where == "top_level":
        disclosed = payload.get("dedupe") or {}
        assert disclosed.get("dedupe_key") == "id", payload
        assert disclosed.get("in_file_dedupe") == "keep_last", payload
        assert "last row of each id" in str(disclosed.get("in_file_dedupe_note") or ""), payload


def test_execute_dedupe_key_on_append_is_refused_before_any_write(
    transfer_client, local_object_store
) -> None:
    if not local_object_store:
        pytest.fail("moto is required for the S3 execute route")
    key = _put_csv(local_object_store)
    source_id, dest_id = _connectors(local_object_store, "s3")
    table = f"d402_exa_{uuid.uuid4().hex[:6]}"
    resp = transfer_client.post("/api/v1/transfer/execute", json={
        "source": {"kind": "database", "format": "s3", "connector_id": source_id, "table": key},
        "destination": {"kind": "database", "format": "postgresql", "connector_id": dest_id,
                        "table": table, "schema": "public"},
        "sync_mode": "full_refresh_append", "validation_mode": "balanced",
        "schema_policy": "propagate_columns", "dedupe_key": "id",
    })
    assert resp.status_code == 422, resp.text
    assert "dedupe_key" in resp.text, resp.text
    assert _landed(table) is None, "an unhonoured dedupe_key must not write anything"


def test_run_form_dedupe_key_overwrite_lands_one_row_per_key(transfer_client) -> None:
    from services.connector_store import create_connector

    pg = pg_test_cfg()
    dest = create_connector({
        "name": f"d402-run-pg-{uuid.uuid4().hex[:6]}", "type": "postgresql",
        "role": "destination", "host": pg["host"], "port": pg["port"],
        "database": pg["database"], "username": pg["username"], "password": pg["password"],
        "schema": "public", "ssl": False,
    })
    table = f"d402_run_{uuid.uuid4().hex[:6]}"
    resp = transfer_client.post(
        "/api/v1/transfer/run",
        files={"file": ("dups.csv", _csv_bytes(), "text/csv")},
        data={"source_kind": "file", "source_format": "csv", "dest_kind": "database",
              "dest_format": "postgresql", "dest_connector_id": dest.id, "dest_table": table,
              "dest_schema": "public", "sync_mode": "full_refresh_overwrite",
              "schema_policy": "propagate_columns", "validation_mode": "balanced",
              "dedupe_key": "id"},
    )
    assert resp.status_code < 300, resp.text
    payload = resp.json()
    job = _wait_job(str(payload.get("job_id") or ""))
    rows = _landed(table)
    assert rows == _expected(), (None if rows is None else len(rows), job.get("message"))
    assert (payload.get("dedupe") or {}).get("in_file_dedupe") == "keep_last", payload


# ---------------------------------------------------------------------------
# Engine: a request that carries only dedupe_key
# ---------------------------------------------------------------------------

_KEY_ONLY = {
    "both": ({"dedupe_key": "id"}, {"dedupe_key": "id"}),
    "source_only": ({"dedupe_key": "id"}, {}),
    "destination_only": ({}, {"dedupe_key": "id"}),
}


def _engine_run(route: str, ctx: dict, shape: str, sync_mode: str, monkeypatch):
    src_extra, dst_extra = _KEY_ONLY[shape]
    monkeypatch.setattr(routes, "_DEDUPE", dict(src_extra))
    built = routes.ROUTES[route](ctx)
    pg = pg_test_cfg()
    table = f"d402_ko_{route}_{uuid.uuid4().hex[:6]}"
    request = TransferRequest(
        source=built.pop("source"),
        destination=EndpointConfig.from_dict("database", {
            "kind": "database", "format": "postgresql", "host": pg["host"], "port": pg["port"],
            "database": pg["database"], "username": pg["username"], "password": pg["password"],
            "schema": "public", "table": table, "ssl": False, "extra": dict(dst_extra)}),
        sync_mode=sync_mode, schema_policy="propagate_columns", validation_mode="strict", **built,
    )
    job_id = uuid.uuid4().hex[:24]
    result = UniversalTransferEngine().execute_tracked(request, job_id)
    return result, dict(ctx["jobs"].get_job(job_id) or {}), _landed(table)


@pytest.mark.parametrize("shape", list(_KEY_ONLY))
@pytest.mark.parametrize("route", ["s3", "upload", "sftp"])
def test_engine_dedupe_key_only_overwrite_lands_one_row_per_key(
    route, shape, route_ctx, monkeypatch
) -> None:
    result, job, rows = _engine_run(route, route_ctx, shape, "full_refresh_overwrite", monkeypatch)
    assert rows == _expected(), (route, shape, None if rows is None else len(rows), job.get("message"))
    assert result.success is True, (route, shape, result.error)
    assert job.get("status") == "completed", (route, shape, job.get("status"), job.get("error"))


@pytest.mark.parametrize("route", ["s3", "upload", "sftp"])
def test_engine_dedupe_key_on_append_is_refused_before_any_write(
    route, route_ctx, monkeypatch
) -> None:
    result, job, rows = _engine_run(route, route_ctx, "both", "full_refresh_append", monkeypatch)
    assert rows is None, (route, "an unhonoured dedupe_key wrote", rows and len(rows))
    assert result.success is False, route
    assert job.get("status") == "failed", (route, job.get("status"))
    assert "dedupe_key" in str(result.error or ""), result.error


# ---------------------------------------------------------------------------
# D367: the dry run collapses on the declared key before judging uniqueness
# ---------------------------------------------------------------------------


def test_d367_overwrite_into_a_pk_table_is_not_refused_as_duplicate_keys(
    transfer_client, local_object_store
) -> None:
    if not local_object_store:
        pytest.fail("moto is required for the S3 start_transfer route")
    key = _put_csv(local_object_store)
    source_id, dest_id = _connectors(local_object_store, "s3")
    table = f"d367_pk_{uuid.uuid4().hex[:6]}"
    _sql(f'CREATE TABLE public."{table}" (id bigint primary key, name text, note text, amount numeric)',
         f"INSERT INTO public.\"{table}\" VALUES (1, 'old', 'old', 1.0)")
    from src.ai.copilot.transfer_tools import start_transfer

    try:
        staged = start_transfer(
            source_connector_id=source_id, source_table=key, dest_connector_id=dest_id,
            dest_table=table, sync_mode="full_refresh_overwrite", dedupe_key="id",
        )
        assert staged.success, staged.error
        confirmed = transfer_client.post(
            "/api/v1/copilot/confirm", json={"ack_id": staged.output["ack_id"], "reason": "d367"})
        assert confirmed.status_code == 200, confirmed.text
        job = _wait_job(str(confirmed.json().get("job_id") or ""))
        assert job.get("status") == "completed", (job.get("status"), job.get("error"))
    finally:
        rows = _landed(table)
    assert rows == _expected(), (None if rows is None else len(rows))
