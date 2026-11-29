"""D384 AC-1: on Datawrap Cloud a rehearsal extracts to a destination Cloud allows, and succeeds.

QA (Nov 16, prod): rehearsal exr_1acc64d8bb57 of exs_d83afe4bdf3a failed every
table because its extract was a local file export, which Cloud refuses. The
earlier fix (3ac094704) only refuses such a rehearsal up front with the real
reason (AC-2); with no export bucket configured a Cloud rehearsal still could
never run, and the operator could not choose where its extracts go.

A system can now pick an extract destination: a saved S3-compatible bucket
connection of its workspace. Each extract is the same file export (same
bytes, same dialect the verifier reads), uploaded to that bucket and read
back from it, so the rehearsal is proven on Cloud with no export bucket and
no local disk.
"""

from __future__ import annotations

import hashlib

import pytest

from tests.exit_background_guard import _no_exit_background_work_outlives_a_test  # noqa: F401
from tests.test_exit_rehearsal_e2e import _run, _system, world  # noqa: F401 - fixture

BUCKET = "tenant-exit-bucket"


@pytest.fixture
def cloud_with_a_picked_bucket(world, monkeypatch):
    import boto3
    from moto import mock_aws

    from services import export_target

    monkeypatch.setenv("DATAWRAP_LOCAL_FILE_DESTINATIONS", "off")
    monkeypatch.setenv("DATAWRAP_SQLITE_DESTINATION", "on")  # the fixture's source is a SQLite file
    for name in ("DATAWRAP_EXPORT_BUCKET", "DATAFLOW_EXPORT_BUCKET", "DATAFLOW_S3_ENDPOINT",
                 "DATAWRAP_S3_ENDPOINT", "AWS_ENDPOINT_URL"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    connections = {
        "bucket-conn": ({"type": "s3", "database": BUCKET, "username": "tenant-key", "password": "tenant-secret",
                         "host": "us-east-1", "region": "us-east-1"}, "Tenant exit bucket", "s3"),
        "pg-conn": ({"type": "postgresql", "database": "app"}, "App database", "postgresql"),
    }
    seen: list[tuple[str, str]] = []

    def settings(connector_id, workspace_id):
        seen.append((connector_id, workspace_id))
        if workspace_id != "ws1" or connector_id not in connections:
            return {}, "", ""
        cfg, name, kind = connections[connector_id]
        return dict(cfg), name, kind

    monkeypatch.setattr(export_target, "_s3_settings", settings)
    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket=BUCKET)
        yield {"s3": s3, "connections": connections, "seen": seen}


def test_a_cloud_rehearsal_into_a_picked_bucket_is_proven(world, cloud_with_a_picked_bucket):
    from services.exit_completeness import merkle_root

    s3 = cloud_with_a_picked_bucket["s3"]
    system = _system(tables=[{"name": "orders"}, {"name": "events"}],
                     extract_target={"connector_id": "bucket-conn", "prefix": "exits/core"})
    assert system["extract_target"] == {"connector_id": "bucket-conn", "connector_name": "Tenant exit bucket",
                                        "bucket": BUCKET, "prefix": "exits/core"}
    out = _run(system)
    assert out["verdict"] == "proven", (out["verdict_reason"], [(t["name"], t["reason"]) for t in out["tables"]])
    assert {t["status"] for t in out["tables"]} == {"proven"}
    parts = out["seal"]["parts"]
    assert len(parts) == 2 and out["seal"]["merkle_root"] == merkle_root(parts)
    for part in parts:
        assert part["storage"] == "object_store" and part["verified_on_read"] is True
        assert part["object_key"].startswith("exits/core/ws1/")
        assert part["export_target"]["bucket"] == BUCKET
        body = s3.get_object(Bucket=BUCKET, Key=part["object_key"])["Body"].read()
        assert hashlib.sha256(body).hexdigest() == part["sha256"] and len(body) == part["size_bytes"]
    # Every lookup of the connection was inside the system's own workspace.
    assert {ws for _cid, ws in cloud_with_a_picked_bucket["seen"]} == {"ws1"}


def test_a_part_altered_in_the_picked_bucket_breaks_the_seal(world, cloud_with_a_picked_bucket):
    s3 = cloud_with_a_picked_bucket["s3"]

    def overwrite(rehearsal):
        from services.parity_state import job_store

        key = job_store().get_job(rehearsal["tables"][0]["job_id"])["destination_summary"]["object_key"]
        body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        s3.put_object(Bucket=BUCKET, Key=key, Body=body.replace(b"order 1\"", b"order X\""))

    out = _run(_system(tables=[{"name": "orders"}], extract_target={"connector_id": "bucket-conn"}),
               tamper=overwrite)
    table = out["tables"][0]
    assert out["verdict"] == "incomplete"
    assert "seal" in {d["kind"] for d in table["differences"]}


def test_only_an_s3_compatible_connection_of_the_workspace_can_be_picked(world, cloud_with_a_picked_bucket):
    from services.exit_inventory import ExitInvalid

    with pytest.raises(ExitInvalid) as not_s3:
        _system(extract_target={"connector_id": "pg-conn"})
    assert "S3-compatible" in str(not_s3.value) and "App database is a postgresql connection" in str(not_s3.value)
    with pytest.raises(ExitInvalid) as missing:
        _system(extract_target={"connector_id": "elsewhere"})
    assert "not found in this workspace" in str(missing.value)


def test_a_picked_bucket_deleted_after_saving_refuses_before_start(world, cloud_with_a_picked_bucket):
    from services import exit_store
    from services.exit_inventory import ExitInvalid, rehearsals_of
    from services.exit_rehearsal import start

    system = _system(tables=[{"name": "orders"}], extract_target={"connector_id": "bucket-conn"})
    del cloud_with_a_picked_bucket["connections"]["bucket-conn"]
    with pytest.raises(ExitInvalid) as raised:
        start(system, actor="owner@example.com")
    assert "not found in this workspace" in str(raised.value)
    assert rehearsals_of(system["id"]) == []
    assert not exit_store.get(exit_store.SYSTEMS, system["id"]).get("running_rehearsal_id")


def test_without_a_pick_the_refusal_offers_picking_one(world, cloud_with_a_picked_bucket):
    from services.exit_inventory import ExitInvalid
    from services.exit_rehearsal import start

    with pytest.raises(ExitInvalid) as raised:
        start(_system(tables=[{"name": "orders"}]), actor="owner@example.com")
    message = str(raised.value)
    assert "Pick an extract destination" in message and "S3-compatible" in message
    assert "see the server log" not in message


def test_the_route_saves_the_pick(world, cloud_with_a_picked_bucket):
    from fastapi.testclient import TestClient

    from src.main import app

    system = _system(tables=[{"name": "orders"}])
    res = TestClient(app).patch(f"/api/v1/exit/systems/{system['id']}",
                                json={"extract_target": {"connector_id": "bucket-conn"}})
    assert res.status_code == 200, res.text
    assert res.json()["extract_target"]["bucket"] == BUCKET


def test_a_run_whose_picked_bucket_is_gone_never_falls_back_to_a_disk(world, cloud_with_a_picked_bucket, monkeypatch):
    from services.export_target import PREFIX_KEY, TARGET_KEY, bind_export_target, bound_export_target
    from src.transfer.job_scope import start_refusal
    from src.transfer.models import EndpointConfig, TransferRequest

    monkeypatch.setenv("DATAWRAP_LOCAL_FILE_DESTINATIONS", "on")  # self-hosted: the disk would accept it
    request = TransferRequest(
        source=EndpointConfig(kind="database", format="sqlite", table="orders"),
        destination=EndpointConfig(kind="file_export", format="jsonl", extra={TARGET_KEY: "gone", PREFIX_KEY: ""}),
        workspace_id="ws1",
    )
    with bind_export_target(request.destination, "ws1"):
        assert bound_export_target() is None
        assert start_refusal(request) == "The extract destination connection was not found in this workspace."


# --- Review round -----------------------------------------------------------------------------


def test_a_deleted_bucket_refuses_the_rehearsal_before_any_row_is_read(world, cloud_with_a_picked_bucket):
    from services import exit_store
    from services.exit_inventory import ExitInvalid, rehearsals_of
    from services.exit_rehearsal import start

    s3 = cloud_with_a_picked_bucket["s3"]
    system = _system(tables=[{"name": "orders"}], extract_target={"connector_id": "bucket-conn"})
    s3.delete_bucket(Bucket=BUCKET)
    with pytest.raises(ExitInvalid) as raised:
        start(system, actor="owner@example.com")
    assert str(raised.value) == (
        f"The bucket {BUCKET} of Tenant exit bucket was not found. Create it, or pick another extract destination."
    )
    assert rehearsals_of(system["id"]) == []
    assert not exit_store.get(exit_store.SYSTEMS, system["id"]).get("running_rehearsal_id")


def test_a_target_that_failed_to_bind_never_falls_back_even_if_a_second_lookup_works(
        world, cloud_with_a_picked_bucket, monkeypatch):
    from services import export_target
    from services.export_target import TARGET_KEY, UNBOUND_TARGET, bind_export_target, bound_export_target
    from services.file_export_append import land_export_bytes
    from src.transfer.job_scope import start_refusal
    from src.transfer.models import EndpointConfig, TransferRequest

    real = export_target.resolve_export_target
    calls = {"n": 0}

    def flaky(*a, **k):
        calls["n"] += 1
        if calls["n"] == 1:
            raise ValueError("The extract destination connection was not found in this workspace.")
        return real(*a, **k)

    monkeypatch.setattr(export_target, "resolve_export_target", flaky)
    monkeypatch.setenv("DATAWRAP_EXPORT_BUCKET", "deployment-bucket")  # the fallback that must not be used
    destination = EndpointConfig(kind="file_export", format="jsonl", extra={TARGET_KEY: "bucket-conn"})
    request = TransferRequest(source=EndpointConfig(kind="database", format="sqlite", table="orders"),
                              destination=destination, workspace_id="ws1")
    with bind_export_target(destination, "ws1"):
        assert bound_export_target() is None
        assert start_refusal(request) == UNBOUND_TARGET
        with pytest.raises(ValueError) as raised:
            land_export_bytes(destination, b'{"id": 1}\n', job_id="job-x", sync_mode="full_refresh_overwrite",
                              export_name="orders.jsonl")
        assert str(raised.value) == UNBOUND_TARGET
