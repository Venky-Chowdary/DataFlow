"""DW-D319: plan_transfer then POST /transfer/run must keep a leading zero.

QA (S3 CSV → Postgres): 29 integers plus ``007`` / ``0042``, including when
those values sit on rows 29–30. The plan mapped INTEGER → BIGINT. Without a
risk acceptance the run stopped on ``VARCHAR → BIGINT``. With one, it wrote
7 and 42. The plan has to map text, say an integer column would drop the
zero, and both runs have to store ``007``.
"""

from __future__ import annotations

import json
import sqlite3
import uuid

import pytest

from tests.conftest import LOCAL_OBJECT_STORE_BUCKET
from tests.test_upsert_infile_duplicate_start_transfer_e2e import (  # noqa: F401
    _wait_job,
    transfer_client,
)

_ACCEPTANCE = {
    "approved_by": "qa@example.com",
    "reason": "hold out values that are not integers",
    "execution_policy": "CAST_AND_CONTINUE",
    "on_cast_failure": "quarantine",
    "columns": ["qty"],
}


def _csv() -> bytes:
    lines = ["id,qty"]
    for i in range(1, 61):
        if i == 29:
            lines.append(f"{i},007")
        elif i == 30:
            lines.append(f"{i},0042")
        elif i == 31:
            lines.append(f"{i},+007")
        else:
            lines.append(f"{i},{i}")
    return ("\n".join(lines) + "\n").encode()


def _qty_mapping(planned) -> dict:
    body = planned.output or {}
    mappings = (
        body.get("engine_mappings")
        or body.get("mappings")
        or (body.get("plan") or {}).get("mappings")
        or []
    )
    qty = next((m for m in mappings if m.get("target") == "qty" or m.get("source") == "qty"), None)
    assert qty, body.keys()
    return qty


def _assert_plan_keeps_text(planned) -> None:
    from services.type_system import normalize_logical_type

    assert planned.success, planned.error
    qty = _qty_mapping(planned)
    assert normalize_logical_type(str(qty.get("target_type") or "")) in {"string", "text"}, qty
    assert normalize_logical_type(str(qty.get("source_type") or "")) in {"string", "text"}, qty
    warnings = []
    out = planned.output or {}
    for bucket in (
        out.get("warnings"),
        (out.get("preflight") or {}).get("warnings"),
        ((out.get("plan") or {}).get("preflight") or {}).get("warnings"),
    ):
        warnings.extend(w for w in (bucket or []) if isinstance(w, dict))
    text = " ".join(str(w.get("message") or "") for w in warnings)
    assert "007" in text and "leading zero" in text, warnings
    assert "VARCHAR → BIGINT" not in text and "VARCHAR -> BIGINT" not in text


def test_plan_then_run_keeps_leading_zeros(transfer_client, local_object_store, tmp_path):
    if not local_object_store:
        pytest.skip("moto is required for the S3 plan_transfer route")
    import boto3
    from services.connector_store import create_connector
    from src.ai.copilot.transfer_tools import plan_transfer

    key = f"d319/{uuid.uuid4().hex[:6]}/codes.csv"
    boto3.client(
        "s3", endpoint_url=local_object_store, aws_access_key_id="test",
        aws_secret_access_key="test", region_name="us-east-1",
    ).put_object(Bucket=LOCAL_OBJECT_STORE_BUCKET, Key=key, Body=_csv())
    token = uuid.uuid4().hex[:6]
    src = create_connector({
        "name": f"d319-s3-{token}", "type": "s3", "role": "source",
        "host": "us-east-1", "port": int(local_object_store.rsplit(":", 1)[1]),
        "database": LOCAL_OBJECT_STORE_BUCKET, "username": "test", "password": "test",
        "schema": "", "ssl": False, "endpoint_url": local_object_store, "path_style": True,
    })
    db_path = tmp_path / "d319.db"
    dst = create_connector({
        "name": f"d319-sqlite-{token}", "type": "sqlite", "role": "destination",
        "database": str(db_path),
    })

    def _run(table: str, acceptance: dict | None) -> None:
        planned = plan_transfer(
            source_connector_id=src.id, source_table=key,
            dest_connector_id=dst.id, dest_table=table,
            sync_mode="full_refresh_overwrite", validation_mode="balanced",
        )
        _assert_plan_keeps_text(planned)
        data = {
            "source_kind": "database",
            "source_format": "s3",
            "source_connector_id": src.id,
            "source_table": key,
            "dest_kind": "database",
            "dest_format": "sqlite",
            "dest_connector_id": dst.id,
            "dest_table": table,
            "sync_mode": "full_refresh_overwrite",
            "validation_mode": "balanced",
        }
        if acceptance is not None:
            data["risk_acceptance"] = json.dumps(acceptance)
        resp = transfer_client.post("/api/v1/transfer/run", data=data)
        assert resp.status_code < 300, resp.text
        job = _wait_job(str(resp.json().get("job_id") or ""))
        assert str(job.get("status") or "").startswith("completed"), (
            job.get("status"), job.get("error"),
        )
        with sqlite3.connect(db_path) as db:
            types = {r[1]: str(r[2]).upper() for r in db.execute(f"PRAGMA table_info({table})")}
            stored = {str(i): str(v) for i, v in db.execute(f"SELECT id, qty FROM {table}")}
        assert "INT" not in types.get("qty", ""), types
        assert stored["29"] == "007", stored
        assert stored["30"] == "0042", stored
        assert stored["31"] == "+007", stored
        assert "7" not in {stored["29"], stored["30"], stored["31"]}

    _run(f"d319_plain_{token}", None)
    _run(f"d319_signed_{token}", _ACCEPTANCE)


def test_run_without_mappings_skips_acceptance_and_fails_on_the_blocker(
    transfer_client, tmp_path, caplog
):
    """No mappings plus risk_acceptance is 200. The job still refuses 007.

    Strict mode holds the cell out at write ("keeps a leading zero") instead
    of stopping at a preflight "Blocking issues" gate. Nothing is written.
    """
    import logging

    # An existing BIGINT column cannot hold 007. The acceptance names qty but
    # is not applied, because this run has no mappings yet, so it must not
    # clear the refusal.
    db_path = tmp_path / "blocked.db"
    with sqlite3.connect(db_path) as db:
        db.execute("CREATE TABLE t (id INTEGER, qty BIGINT)")
    lines = ["id,qty"]
    for i in range(1, 30):
        lines.append(f"{i},{i}")
    lines.append("30,007")
    caplog.set_level(logging.WARNING)
    resp = transfer_client.post(
        "/api/v1/transfer/run",
        data={
            "source_kind": "file",
            "source_format": "csv",
            "dest_kind": "database",
            "dest_format": "sqlite",
            "dest_database": str(db_path),
            "dest_table": "t",
            "sync_mode": "full_refresh_append",
            "validation_mode": "strict",
            "async_mode": "true",
            "risk_acceptance": json.dumps({
                **_ACCEPTANCE,
                "columns": ["qty"],
            }),
        },
        files={"file": ("codes.csv", ("\n".join(lines) + "\n").encode(), "text/csv")},
    )
    assert resp.status_code == 200, resp.text
    assert "risk_acceptance" not in resp.text.lower()
    job = _wait_job(str(resp.json().get("job_id") or ""))
    assert str(job.get("status") or "") == "failed", (job.get("status"), job.get("error"))
    error = str(job.get("error") or "")
    assert "risk_acceptance" not in error.lower(), error
    assert "keeps a leading zero" in error and "007" in error, error
    with sqlite3.connect(db_path) as db:
        written = db.execute("SELECT COUNT(*) FROM t").fetchone()[0]
    assert written == 0, written
    assert any(
        "risk_acceptance was not applied" in r.getMessage()
        for r in caplog.records
    ), [r.getMessage() for r in caplog.records]


def _d467_csv() -> bytes:
    """Plain integers, then a leading-zero identifier past the 50-row plan sample."""
    lines = ["id,qty"]
    for i in range(1, 200):
        lines.append(f"{i},{i}")
    lines.append("200,007")
    lines.append("201,+007")
    lines.append("202,-007")
    return ("\n".join(lines) + "\n").encode()


def test_d467_row_200_is_quarantined_and_the_plan_names_its_sample(
    transfer_client, local_object_store, tmp_path
):
    """S3 plan samples 50 rows, so row 200 is BIGINT. The run must not store 7.

    ``/transfer/run`` is the operator path. Execute and a schedule call the
    same engine write, which is what quarantines the cell.
    """
    if not local_object_store:
        pytest.skip("moto is required for the S3 plan_transfer route")
    import boto3
    from services.connector_store import create_connector
    from services.type_system import normalize_logical_type
    from src.ai.copilot.transfer_tools import plan_transfer

    key = f"d467/{uuid.uuid4().hex[:6]}/late.csv"
    boto3.client(
        "s3", endpoint_url=local_object_store, aws_access_key_id="test",
        aws_secret_access_key="test", region_name="us-east-1",
    ).put_object(Bucket=LOCAL_OBJECT_STORE_BUCKET, Key=key, Body=_d467_csv())
    token = uuid.uuid4().hex[:6]
    src = create_connector({
        "name": f"d467-s3-{token}", "type": "s3", "role": "source",
        "host": "us-east-1", "port": int(local_object_store.rsplit(":", 1)[1]),
        "database": LOCAL_OBJECT_STORE_BUCKET, "username": "test", "password": "test",
        "schema": "", "ssl": False, "endpoint_url": local_object_store, "path_style": True,
    })
    db_path = tmp_path / "d467.db"
    dst = create_connector({
        "name": f"d467-sqlite-{token}", "type": "sqlite", "role": "destination",
        "database": str(db_path),
    })
    table = f"d467_{token}"
    planned = plan_transfer(
        source_connector_id=src.id, source_table=key,
        dest_connector_id=dst.id, dest_table=table,
        sync_mode="full_refresh_overwrite", validation_mode="balanced",
    )
    assert planned.success, planned.error
    qty = _qty_mapping(planned)
    assert normalize_logical_type(str(qty.get("target_type") or qty.get("type") or "")) == "integer", qty
    out = planned.output or {}
    warnings = [w for w in (out.get("warnings") or []) if isinstance(w, dict)]
    sample = next((w for w in warnings if w.get("id") == "plan_sample_size"), None)
    assert sample, warnings
    message = str(sample.get("message") or "")
    assert "50" in message and "sampled rows" in message, message
    engine_mappings = out.get("engine_mappings") or []
    # Confidence is a Decimal. The run only needs the typed carry.
    wire_mappings = [
        {
            "source": m.get("source_column") or m.get("source"),
            "target": m.get("target_column") or m.get("target"),
            "source_type": m.get("source_type") or "",
            "target_type": m.get("target_type") or "",
            "transform": m.get("transform") or "",
            "confidence": 1.0,
        }
        for m in engine_mappings
        if isinstance(m, dict)
    ]
    resp = transfer_client.post(
        "/api/v1/transfer/run",
        data={
            "source_kind": "database",
            "source_format": "s3",
            "source_connector_id": src.id,
            "source_table": key,
            "dest_kind": "database",
            "dest_format": "sqlite",
            "dest_connector_id": dst.id,
            "dest_table": table,
            "sync_mode": "full_refresh_overwrite",
            "validation_mode": "balanced",
            "mappings_json": json.dumps(wire_mappings),
        },
    )
    assert resp.status_code < 300, resp.text
    job = _wait_job(str(resp.json().get("job_id") or ""))
    assert str(job.get("status") or "").startswith("completed"), (
        job.get("status"), job.get("error"),
    )
    with sqlite3.connect(db_path) as db:
        stored = {int(i): v for i, v in db.execute(f"SELECT id, qty FROM {table}")}
    assert stored.get(1) in {1, "1"}
    assert 200 not in stored and 201 not in stored and 202 not in stored, {
        k: stored.get(k) for k in (200, 201, 202)
    }
    rejected = (job.get("destination_summary") or {}).get("rejected_details") or []
    reasons = " ".join(str(r.get("reason") or "") for r in rejected).lower()
    assert "leading zero" in reasons, rejected[:3]
    held = {int(r.get("row") or 0) for r in rejected}
    assert {200, 201, 202} <= held, rejected
