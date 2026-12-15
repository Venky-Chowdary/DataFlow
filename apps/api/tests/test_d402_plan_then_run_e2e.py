"""DW-D402: the plan's dedupe_key reaches every route that does not repeat it.

QA R402 (job 6b2091c72a78d1be17b27a49): plan_transfer with dedupe_key=id, then
POST /api/v1/transfer/run with no dedupe_key and no plan_id, wrote 31 rows and
both copies of id 3. plan_transfer returns no plan_id, so /run cannot load a
saved policy. The same omission on start_transfer and on a schedule must keep
one row per key.
"""

from __future__ import annotations

import uuid

from tests.test_d402_dedupe_every_file_route_e2e import _expected
from tests.test_d402_schedule_dedupe_key_e2e import _assert_landed_last_copy, _drop, _run, _stage
from tests.test_d402_start_transfer_object_store_e2e import _connectors
from tests.test_upsert_infile_duplicate_start_transfer_e2e import (  # noqa: F401
    _wait_job,
    transfer_client,
)


def _plan(source_id: str, dest_id: str, key: str, table: str):
    from src.ai.copilot.transfer_tools import plan_transfer

    planned = plan_transfer(
        source_connector_id=source_id,
        source_table=key,
        dest_connector_id=dest_id,
        dest_table=table,
        sync_mode="full_refresh_overwrite",
        dedupe_key="id",
        schema_policy="propagate_columns",
        validation_mode="balanced",
    )
    assert planned.success, planned.error
    body = planned.output or {}
    assert body.get("dedupe_key") == "id", body.keys()
    assert "last row" in str(body.get("in_file_dedupe_note") or "")
    assert not body.get("plan_id")
    return body


def test_plan_then_start_without_repeating_the_key_keeps_one_row(
    transfer_client, local_object_store
) -> None:
    key = _stage(local_object_store)
    source_id, dest_id = _connectors(local_object_store, "s3")
    table = f"d402_plan_start_{uuid.uuid4().hex[:6]}"
    _plan(source_id, dest_id, key, table)
    from src.ai.copilot.transfer_tools import start_transfer

    staged = start_transfer(
        source_connector_id=source_id,
        source_table=key,
        dest_connector_id=dest_id,
        dest_table=table,
        sync_mode="full_refresh_overwrite",
        schema_policy="propagate_columns",
        validation_mode="balanced",
    )
    assert staged.success, staged.error
    plan = staged.output.get("plan") or {}
    assert plan.get("dedupe_key") == "id", plan.keys()
    confirmed = transfer_client.post(
        "/api/v1/copilot/confirm",
        json={"ack_id": staged.output["ack_id"], "reason": "d402"},
    )
    assert confirmed.status_code == 200, confirmed.text
    job = _wait_job(str(confirmed.json().get("job_id") or ""))
    from tests.test_d402_execute_dedupe_key_e2e import _landed

    try:
        rows = _landed(table)
        assert job.get("status") == "completed", (job.get("status"), job.get("error"))
        assert rows == _expected(), [r for r in (rows or []) if r[0] == 3]
    finally:
        _drop(table)


def test_plan_then_rest_run_without_key_or_plan_id_keeps_one_row(
    transfer_client, local_object_store
) -> None:
    """QA R402 field set: connectors, table, overwrite, no dedupe_key, no plan_id."""
    key = _stage(local_object_store)
    source_id, dest_id = _connectors(local_object_store, "s3")
    table = f"d402_plan_run_{uuid.uuid4().hex[:6]}"
    _plan(source_id, dest_id, key, table)
    resp = transfer_client.post(
        "/api/v1/transfer/run",
        data={
            "source_kind": "database",
            "source_format": "s3",
            "source_connector_id": source_id,
            "source_table": key,
            "dest_kind": "database",
            "dest_format": "postgresql",
            "dest_connector_id": dest_id,
            "dest_table": table,
            "dest_schema": "public",
            "sync_mode": "full_refresh_overwrite",
            "schema_policy": "propagate_columns",
            "validation_mode": "balanced",
        },
    )
    assert resp.status_code < 300, resp.text
    payload = resp.json()
    assert (payload.get("dedupe") or {}).get("dedupe_key") == "id", payload
    job = _wait_job(str(payload.get("job_id") or ""))
    from tests.test_d402_execute_dedupe_key_e2e import _landed

    try:
        rows = _landed(table)
        assert job.get("status") == "completed", (job.get("status"), job.get("error"))
        assert rows == _expected(), [r for r in (rows or []) if r[0] == 3]
    finally:
        _drop(table)


def test_plan_then_schedule_without_repeating_the_key_keeps_one_row(
    transfer_client, local_object_store
) -> None:
    key = _stage(local_object_store)
    source_id, dest_id = _connectors(local_object_store, "s3")
    table = f"d402_plan_sched_{uuid.uuid4().hex[:6]}"
    _plan(source_id, dest_id, key, table)
    from src.ai.copilot.schedule_tools import create_schedule

    staged = create_schedule(
        source_connector_id=source_id,
        source_table=key,
        dest_connector_id=dest_id,
        dest_table=table,
        sync_mode="full_refresh_overwrite",
        cadence="daily at 03:17 UTC",
        schema_policy="propagate_columns",
        validation_mode="balanced",
        name=f"d402-plan-{uuid.uuid4().hex[:6]}",
    )
    assert staged.success, staged.error
    confirmed = transfer_client.post(
        "/api/v1/copilot/confirm",
        json={"ack_id": staged.output["ack_id"], "reason": "d402"},
    )
    assert confirmed.status_code == 200, confirmed.text
    schedule_id = str(confirmed.json().get("schedule_id") or "")
    assert schedule_id, confirmed.json()
    try:
        job, rows = _run(schedule_id)
        _assert_landed_last_copy(job, rows)
    finally:
        _drop(table)
