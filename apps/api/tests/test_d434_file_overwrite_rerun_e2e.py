"""D434 — a second overwrite into a CSV that Datawrap wrote runs like the first.

QA round 72: PG/SQL Server/Oracle/S3 → SFTP or S3 ``full_refresh_overwrite``
completed run 1 row-exact, then every re-plan of the same transfer profiled
the CSV run 1 had written (``sampled_profile``) and graded the source's typed
columns (``NUMERIC(12,2)``, ``TIMESTAMPTZ``, ``JSONB`` …) against types read
back off Datawrap's own text. Each one became a blocking ``lossy_cast``
mapping review and the job failed before it wrote: "N mapping(s) require
review before Execute". A saved PG → SFTP overwrite schedule went red from
run 2 on.

An overwrite replaces the object, so the file being replaced carries no
authority over the new write. This drives the real ``start_transfer`` →
confirm → job route three times into one SFTP file and one S3 object (moto's
S3 wire server) and reads every landed file back row for row.
"""

from __future__ import annotations

import csv
import io
import json
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from tests.test_upsert_infile_duplicate_start_transfer_e2e import (  # noqa: F401
    PG,
    _require_postgres,
    _wait_job,
    transfer_client,
)

pytestmark = pytest.mark.timeout(600)

_ROWS = 30


def _seed_source(table: str) -> None:
    pg = _require_postgres()
    try:
        with pg.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS public.{table}")
            cur.execute(
                f"CREATE TABLE public.{table} ("
                "id integer PRIMARY KEY, "
                "name varchar(40) NOT NULL, "
                "amount numeric(12,2), "
                "ratio double precision, "
                "ts timestamp, "
                "tstz timestamptz, "
                "payload jsonb)"
            )
            for i in range(1, _ROWS + 1):
                cur.execute(
                    f"INSERT INTO public.{table} VALUES "
                    "(%s, %s, %s, %s, %s, %s, %s)",
                    (
                        i,
                        f"row {i}",
                        Decimal(f"{i * 3}.{i % 100:02d}"),
                        i / 7.0,
                        f"2026-11-{(i % 27) + 1:02d} 10:{i % 60:02d}:00",
                        f"2026-11-{(i % 27) + 1:02d} 10:{i % 60:02d}:00+02:00",
                        json.dumps({"k": i, "tags": ["a", "b"], "nested": {"x": i / 2}}),
                    ),
                )
    finally:
        pg.close()


def _drop_source(table: str) -> None:
    pg = _require_postgres()
    try:
        with pg.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS public.{table}")
    finally:
        pg.close()


def _source_connector(token: str) -> str:
    from services.connector_store import create_connector

    return create_connector(
        {
            "name": f"d434-pg-{token}",
            "type": "postgresql",
            "role": "source",
            "host": PG["host"],
            "port": PG["port"],
            "database": PG["dbname"],
            "username": PG["user"],
            "password": PG["password"],
            "schema": "public",
            "ssl": False,
        }
    ).id


def _overwrite(transfer_client, source_id: str, table: str, dest_id: str, dest_table: str) -> dict:
    from src.ai.copilot.transfer_tools import start_transfer

    staged = start_transfer(
        source_connector_id=source_id,
        source_table=f"public.{table}",
        dest_connector_id=dest_id,
        dest_table=dest_table,
        sync_mode="full_refresh_overwrite",
        validation_mode="strict",
    )
    assert staged.success, staged.error
    plan = staged.output
    preflight = plan.get("preflight") or {}
    reviews = [
        m
        for m in plan.get("mappings") or []
        if isinstance(m, dict) and (m.get("requires_review") or m.get("review_required"))
    ]
    assert not reviews, reviews
    assert preflight.get("passed", True) is True, preflight.get("blockers")
    confirmed = transfer_client.post(
        "/api/v1/copilot/confirm",
        json={"ack_id": staged.output["ack_id"], "reason": "d434"},
    )
    assert confirmed.status_code == 200, confirmed.text
    job_id = str(confirmed.json().get("job_id") or "")
    assert job_id, confirmed.json()
    job = _wait_job(job_id)
    assert str(job.get("status") or "") == "completed", {
        "status": job.get("status"),
        "error": job.get("error") or job.get("message"),
    }
    return job


def _assert_csv_rows(text: str) -> None:
    rows = list(csv.DictReader(io.StringIO(text)))
    assert len(rows) == _ROWS, len(rows)
    by_id = {int(r["id"]): r for r in rows}
    assert sorted(by_id) == list(range(1, _ROWS + 1))
    for i in range(1, _ROWS + 1):
        row = by_id[i]
        assert row["name"] == f"row {i}"
        # NUMERIC(12,2): the exact text, scale included ("3.10", never "3.1").
        assert row["amount"] == f"{i * 3}.{i % 100:02d}", row["amount"]
        # DOUBLE PRECISION round-trips exactly through its shortest repr.
        assert float(row["ratio"]) == i / 7.0, row["ratio"]
        assert json.loads(row["payload"]) == {"k": i, "tags": ["a", "b"], "nested": {"x": i / 2}}
        day, minute = (i % 27) + 1, i % 60
        ts = datetime.fromisoformat(row["ts"].replace(" ", "T"))
        assert ts == datetime(2026, 11, day, 10, minute), row["ts"]
        tstz = datetime.fromisoformat(row["tstz"].replace(" ", "T").replace("Z", "+00:00"))
        assert tstz == datetime(2026, 11, day, 8, minute, tzinfo=timezone.utc), row["tstz"]


def _sftp_connector(server, token: str) -> str:
    from services.connector_store import create_connector

    cfg = server.endpoint_config("/exports/d434.csv")
    Path(server.local_path("/exports")).mkdir(parents=True, exist_ok=True)
    return create_connector(
        {
            "name": f"d434-sftp-{token}",
            "type": "sftp",
            "role": "destination",
            "host": cfg["host"],
            "port": cfg["port"],
            "database": cfg["database"],
            "username": cfg["username"],
            "password": cfg["password"],
            "host_key": server.host_key,
            "ssl": False,
        }
    ).id


def test_sftp_csv_overwrite_reruns_like_run_one(transfer_client, local_sftp) -> None:
    if local_sftp is None:
        pytest.fail("In-process SFTP is required for the D434 overwrite re-run")
    token = uuid.uuid4().hex[:8]
    table = f"d434_src_{token}"
    _seed_source(table)
    try:
        dest_id = _sftp_connector(local_sftp, token)
        source_id = _source_connector(token)
        landed = Path(local_sftp.local_path("/exports/d434.csv"))
        for _run in range(3):
            _overwrite(transfer_client, source_id, table, dest_id, "d434.csv")
            _assert_csv_rows(landed.read_text(encoding="utf-8"))
    finally:
        _drop_source(table)


def test_s3_csv_overwrite_reruns_like_run_one(transfer_client, local_object_store) -> None:
    if not local_object_store:
        pytest.fail("The local S3 endpoint is required for the D434 overwrite re-run")
    import boto3

    from tests.conftest import LOCAL_OBJECT_STORE_BUCKET

    token = uuid.uuid4().hex[:8]
    table = f"d434_src_{token}"
    _seed_source(table)
    try:
        from services.connector_store import create_connector

        dest_id = create_connector(
            {
                "name": f"d434-s3-{token}",
                "type": "s3",
                "role": "destination",
                "host": "us-east-1",
                "port": int(local_object_store.rsplit(":", 1)[1]),
                "database": LOCAL_OBJECT_STORE_BUCKET,
                "username": "test",
                "password": "test",
                "schema": "",
                "ssl": False,
                "endpoint_url": local_object_store,
                "path_style": True,
            }
        ).id
        source_id = _source_connector(token)
        reader = boto3.client(
            "s3",
            endpoint_url=local_object_store,
            aws_access_key_id="test",
            aws_secret_access_key="test",
            region_name="us-east-1",
        )
        key = f"d434/{token}/export.csv"
        for _run in range(3):
            _overwrite(transfer_client, source_id, table, dest_id, key)
            body = reader.get_object(Bucket=LOCAL_OBJECT_STORE_BUCKET, Key=key)["Body"]
            _assert_csv_rows(body.read().decode("utf-8"))
    finally:
        _drop_source(table)


def _schedule_beat(schedule_id: str) -> dict:
    """One beat, built from the stored schedule exactly as the runner builds it."""
    from services.mongodb_service import get_mongodb_service
    from services.schedule_runner import _resolve_connector_for_schedule, build_schedule_request
    from services.schedule_store import get_schedule
    from src.transfer.engine import UniversalTransferEngine

    sched = get_schedule(schedule_id)
    request = build_schedule_request(
        sched,
        _resolve_connector_for_schedule(sched.source_connector_id, sched),
        _resolve_connector_for_schedule(sched.dest_connector_id, sched),
        triggered_by="schedule",
    )
    job_id = uuid.uuid4().hex[:24]
    get_mongodb_service().update_job_status(job_id, "pending", transfer_request={})
    UniversalTransferEngine().execute_tracked(request, job_id)
    return get_mongodb_service().get_job(job_id) or {}


def test_sftp_overwrite_schedule_runs_two_and_three_like_run_one(
    transfer_client, local_sftp
) -> None:
    """QAR72-S31: a saved PG → SFTP overwrite schedule failed every beat after the first."""
    if local_sftp is None:
        pytest.fail("In-process SFTP is required for the D434 overwrite schedule")
    from src.ai.copilot.schedule_tools import create_schedule

    token = uuid.uuid4().hex[:8]
    table = f"d434_src_{token}"
    _seed_source(table)
    try:
        dest_id = _sftp_connector(local_sftp, token)
        source_id = _source_connector(token)
        staged = create_schedule(
            source_connector_id=source_id,
            source_table=f"public.{table}",
            dest_connector_id=dest_id,
            dest_table="d434.csv",
            cadence="daily at 03:17 UTC",
            sync_mode="full_refresh_overwrite",
            validation_mode="strict",
            name=f"d434-{token}",
        )
        assert staged.success, staged.error
        confirmed = transfer_client.post(
            "/api/v1/copilot/confirm",
            json={"ack_id": staged.output["ack_id"], "reason": "d434"},
        )
        assert confirmed.status_code == 200, confirmed.text
        schedule_id = confirmed.json()["schedule_id"]
        landed = Path(local_sftp.local_path("/exports/d434.csv"))
        for beat in range(1, 4):
            job = _schedule_beat(schedule_id)
            assert str(job.get("status") or "") == "completed", {
                "beat": beat,
                "status": job.get("status"),
                "error": job.get("error") or job.get("message"),
            }
            _assert_csv_rows(landed.read_text(encoding="utf-8"))
    finally:
        _drop_source(table)
