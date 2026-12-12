"""D402: a run must not silently discard the saved plan's dedupe policy."""

import pytest
from fastapi.testclient import TestClient

from services.transfer_plan_service import merge_plan_into_run as real_merge_plan_into_run
from tests.test_plan_job_link_best_effort import started_runs  # noqa: F401


def test_chat_consent_preserves_dedupe_from_proposal():
    from src.ai.copilot.followup import promote_proposal
    from src.ai.copilot.working_memory import PilotProposal

    args = {
        "source_table": "dups.csv", "dedupe_key": "id",
        "sync_mode": "full_refresh_overwrite",
    }
    assert promote_proposal(PilotProposal(tool="plan_transfer", args=args)) == (
        "start_transfer", args
    )


@pytest.mark.parametrize(
    "policies,requested,expected",
    [
        ({"dedupe_key": "id, name"}, {"dedupe_key": "id,name"}, "id,name"),
        ({"dedupe_key": "id"}, {}, "id"),
        ({}, {"dedupe_key": "id"}, "id"),
    ],
)
def test_plan_and_run_dedupe_key_agree(policies, requested, expected):
    from services.execute_dedupe import resolve_plan_dedupe

    assert resolve_plan_dedupe(policies, **requested)["dedupe_key"] == expected


@pytest.mark.parametrize(
    "policies,requested",
    [
        ({"dedupe_key": "id"}, {"dedupe_key": "other"}),
        ({"dedupe_key_equality": "exact"}, {"dedupe_key_equality": "destination"}),
        ({"in_file_dedupe": "block"}, {"in_file_dedupe": "keep_last"}),
        ({"dedupe_key": ["id"]}, {}),
    ],
)
def test_conflicting_or_invalid_saved_dedupe_refuses(policies, requested):
    from services.execute_dedupe import resolve_plan_dedupe

    with pytest.raises(ValueError, match="saved plan|Saved plan"):
        resolve_plan_dedupe(policies, **requested)


@pytest.mark.parametrize(
    "source_kind,source_format,mode,allowed",
    [
        ("file", "csv", "full_refresh_append", False),
        ("database", "postgresql", "full_refresh_overwrite", False),
        ("file", "csv", "full_refresh_overwrite", True),
        ("file", "csv", "upsert", True),
    ],
)
def test_explicit_keep_last_never_bypasses_route_checks(
    source_kind, source_format, mode, allowed
):
    from services.execute_dedupe import apply_execute_dedupe
    from src.transfer.models import EndpointConfig, TransferRequest

    request = TransferRequest(
        source=EndpointConfig(kind=source_kind, format=source_format),
        destination=EndpointConfig(kind="database", format="sqlite"),
        sync_mode=mode,
    )
    if not allowed:
        with pytest.raises(ValueError, match="dedupe_key"):
            apply_execute_dedupe(request, dedupe_key="id", in_file_dedupe="keep_last")
        return
    disclosure = apply_execute_dedupe(request, dedupe_key="id", in_file_dedupe="keep_last")
    assert disclosure["dedupe_key"] == "id"
    if mode == "full_refresh_overwrite":
        assert "last row of each id" in disclosure["in_file_dedupe_note"]


@pytest.mark.parametrize("with_contract", [False, True])
def test_keep_last_without_declared_key_requires_contract_key(with_contract):
    from services.execute_dedupe import apply_execute_dedupe
    from src.transfer.models import EndpointConfig, TransferRequest

    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"),
        destination=EndpointConfig(kind="database", format="sqlite"),
        sync_mode="full_refresh_overwrite",
        stream_contracts=(
            [{"name": "data", "sync_mode": "full_refresh_overwrite", "primary_key": "id"}]
            if with_contract else []
        ),
    )
    if not with_contract:
        with pytest.raises(ValueError, match="no dedupe key"):
            apply_execute_dedupe(request, in_file_dedupe="keep_last")
    else:
        apply_execute_dedupe(request, in_file_dedupe="keep_last")
        assert request.destination.extra["in_file_dedupe"] == "keep_last"
        assert "dedupe_key" not in request.destination.extra


@pytest.mark.parametrize("route", ["execute", "run"])
def test_keyless_keep_last_is_refused_before_job(started_runs, route):
    from src.main import app

    client = TestClient(app, raise_server_exceptions=False)
    if route == "execute":
        response = client.post("/api/v1/transfer/execute", json={
            "source": {"kind": "file", "format": "csv"},
            "destination": {
                "kind": "database", "format": "sqlite", "database": "destination",
                "table": "dest_table",
            },
            "sync_mode": "full_refresh_overwrite", "in_file_dedupe": "keep_last",
            "skip_preflight": True, "async_mode": True, "enforce_contract": False,
            "plan_id": "plan-link",
        })
    else:
        response = client.post("/api/v1/transfer/run", data={
            "source_kind": "file", "source_format": "csv",
            "dest_kind": "database", "dest_format": "sqlite",
            "dest_database": "destination", "dest_table": "dest_table",
            "sync_mode": "full_refresh_overwrite", "in_file_dedupe": "keep_last",
            "skip_preflight": "true", "async_mode": "true", "plan_id": "plan-link",
        }, files={"file": ("source.csv", b"id\n1\n1\n", "text/csv")})
    assert response.status_code == 422, response.text
    assert "no dedupe key" in response.text
    assert not started_runs.created


@pytest.mark.parametrize("route", ["execute", "run"])
@pytest.mark.parametrize("conflict", [False, True])
def test_saved_plan_dedupe_is_honoured_or_conflict_refused(
    started_runs, monkeypatch, route, conflict
):
    from services import transfer_plan_service, transfer_plan_store
    from src.main import app

    captured = []
    monkeypatch.setattr(
        transfer_plan_service, "merge_plan_into_run",
        lambda *_a, **_k: {
            "mappings": [{"source": "id", "target": "id"}],
            "column_types": {},
            "policies": {"dedupe_key": "id", "sync_mode": "full_refresh_overwrite"},
        },
    )
    monkeypatch.setattr(
        started_runs, "_create_pending_job",
        lambda self, request: captured.append(request) or "job-link",
    )
    monkeypatch.setattr(transfer_plan_store, "attach_job", lambda *_a, **_k: None)
    client = TestClient(app, raise_server_exceptions=False)
    explicit = "other" if conflict else ""
    if route == "execute":
        response = client.post("/api/v1/transfer/execute", json={
            "source": {"kind": "file", "format": "csv"},
            "destination": {
                "kind": "database", "format": "sqlite", "database": "destination",
                "table": "dest_table",
            },
            "sync_mode": "full_refresh_overwrite", "dedupe_key": explicit,
            "skip_preflight": True, "async_mode": True, "enforce_contract": False,
            "plan_id": "plan-link",
        })
    else:
        response = client.post("/api/v1/transfer/run", data={
            "source_kind": "file", "source_format": "csv",
            "dest_kind": "database", "dest_format": "sqlite",
            "dest_database": "destination", "dest_table": "dest_table",
            "sync_mode": "full_refresh_overwrite", "dedupe_key": explicit,
            "skip_preflight": "true", "async_mode": "true", "plan_id": "plan-link",
        }, files={"file": ("source.csv", b"id,other\n1,a\n1,b\n", "text/csv")})
    if conflict:
        assert response.status_code == 422, response.text
        assert not captured
    else:
        assert response.status_code == 200, response.text
        assert captured[0].source.extra["dedupe_key"] == "id"
        assert captured[0].source.extra["in_file_dedupe"] == "keep_last"
        assert response.json()["dedupe"]["dedupe_key"] == "id"


@pytest.mark.parametrize("route", ["execute", "run"])
def test_persisted_plan_policy_reaches_job(started_runs, monkeypatch, tmp_path, route):
    from services import transfer_plan_service, transfer_plan_store
    from src.main import app

    monkeypatch.setattr(transfer_plan_store, "STORE_PATH", tmp_path / "plans.json")
    monkeypatch.setattr(transfer_plan_service, "merge_plan_into_run", real_merge_plan_into_run)
    plan = transfer_plan_store.create_plan({
        "name": "d402",
        "source": {"kind": "file", "format": "csv"},
        "destination": {"kind": "database", "format": "sqlite"},
        "policies": {"dedupe_key": "id", "sync_mode": "full_refresh_overwrite"},
    })
    transfer_plan_store.add_mapping_revision(plan.id, {
        "mappings": [
            {"source": "id", "target": "id", "confidence": 1.0},
            {"source": "name", "target": "name", "confidence": 1.0},
        ],
        "transforms": [], "validation": {"passed": True},
    })
    captured = []
    monkeypatch.setattr(
        started_runs, "_create_pending_job",
        lambda self, request: captured.append(request) or "job-link",
    )
    client = TestClient(app, raise_server_exceptions=False)
    if route == "execute":
        response = client.post("/api/v1/transfer/execute", json={
            "source": {"kind": "file", "format": "csv"},
            "destination": {
                "kind": "database", "format": "sqlite", "database": "destination",
                "table": "dest_table",
            },
            "sync_mode": "full_refresh_overwrite", "skip_preflight": True,
            "async_mode": True, "enforce_contract": False, "plan_id": plan.id,
        })
    else:
        response = client.post("/api/v1/transfer/run", data={
            "source_kind": "file", "source_format": "csv",
            "dest_kind": "database", "dest_format": "sqlite",
            "dest_database": str(tmp_path / "dest.sqlite"), "dest_table": "dest_table",
            "sync_mode": "full_refresh_overwrite", "skip_preflight": "true",
            "async_mode": "true", "plan_id": plan.id,
        }, files={"file": ("source.csv", b"id,name\n1,first\n1,last\n", "text/csv")})
    assert response.status_code == 200, response.text
    assert captured[0].source.extra["dedupe_key"] == "id"
    assert captured[0].destination.extra["in_file_dedupe"] == "keep_last"
    if route == "run":
        import sqlite3
        import uuid

        import src.transfer.engine as engine_mod
        from src.transfer.engine import UniversalTransferEngine
        from tests.test_property2_golden_path_never_blocked import _FakeMongo

        monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: _FakeMongo())
        result = UniversalTransferEngine().execute_tracked(captured[0], uuid.uuid4().hex[:24])
        assert result.success, result.error
        with sqlite3.connect(tmp_path / "dest.sqlite") as db:
            assert db.execute("SELECT id, name FROM dest_table").fetchall() == [(1, "last")]


@pytest.mark.parametrize("route", ["execute", "run"])
@pytest.mark.parametrize("explicit_keep_last", [False, True])
def test_saved_dedupe_rejects_an_unsupported_run_before_job(
    started_runs, monkeypatch, route, explicit_keep_last
):
    from services import transfer_plan_service
    from src.main import app

    monkeypatch.setattr(
        transfer_plan_service, "merge_plan_into_run",
        lambda *_a, **_k: {
            "mappings": [{"source": "id", "target": "id"}],
            "column_types": {}, "policies": {
                "dedupe_key": "id",
                **({"in_file_dedupe": "keep_last"} if explicit_keep_last else {}),
            },
        },
    )
    client = TestClient(app, raise_server_exceptions=False)
    if route == "execute":
        response = client.post("/api/v1/transfer/execute", json={
            "source": {"kind": "file", "format": "csv"},
            "destination": {
                "kind": "database", "format": "sqlite", "database": "destination",
                "table": "dest_table",
            },
            "sync_mode": "full_refresh_append", "skip_preflight": True,
            "async_mode": True, "enforce_contract": False, "plan_id": "plan-link",
        })
    else:
        response = client.post("/api/v1/transfer/run", data={
            "source_kind": "file", "source_format": "csv",
            "dest_kind": "database", "dest_format": "sqlite",
            "dest_database": "destination", "dest_table": "dest_table",
            "sync_mode": "full_refresh_append", "skip_preflight": "true",
            "async_mode": "true", "plan_id": "plan-link",
        }, files={"file": ("source.csv", b"id\n1\n1\n", "text/csv")})
    assert response.status_code == 422, response.text
    assert "dedupe_key" in response.text
    assert not started_runs.created
