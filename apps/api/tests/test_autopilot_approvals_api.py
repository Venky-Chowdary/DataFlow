"""The approval inbox over HTTP, and who is allowed to delegate authority.

A parked schedule is only actionable if the control that clears it exists, names
the decider, refuses to cross a workspace boundary, and separates the ordinary
"approve this one run" from the far more powerful "sign for every later run".
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

import pytest

_API_ROOT = Path(__file__).resolve().parents[1]
if str(_API_ROOT) not in sys.path:
    sys.path.insert(0, str(_API_ROOT))

from fastapi.testclient import TestClient

import services.schedule_store as store
from services.schedule_approvals import build_approval_request, open_approval_request
from services.standing_authorization import (
    SCOPE_NET_ADDITIVE_DRIFT,
    SCOPE_SCHEMA_DRIFT,
    binding_from_schedule,
)

ACTOR = "dana.architect@example.com"
REASON = "Nightly finance load is signed off for the current mapping."


@pytest.mark.parametrize("evidence", [
    {"hard_breaking": [{"kind": "narrow_type", "column": "amount"}]},
    {"schema_evolution": {"hard_breaking": [{"kind": "primary_key_change", "column": "id"}]}},
    {"schema_evolution": {"compatibility": "none"}},
    {"breaking": [{"kind": "unknown_future_change", "column": "amount"}]},
])
def test_generic_drift_code_cannot_offer_approval_for_hard_evidence(evidence):
    from services.drift_approval import build_source_drift_approval

    approval = build_source_drift_approval(
        message="Schema change requires review", codes=["schema_drift"],
        job_id="hard-schema", evidence=evidence,
    )

    assert approval is not None
    assert approval["requested_scopes"] == []
    assert approval["approvable"] is False


@pytest.mark.parametrize("placement", ["direct", "schema_evolution", "schema_findings"])
def test_resolver_key_widen_pause_remains_approvable(placement):
    from services.drift_approval import build_source_drift_approval
    from services.schema_drift import resolve_schema_evolution

    evolution = resolve_schema_evolution(
        {"additive": [{"kind": "widen_type", "column": "id", "key": True}], "breaking": []},
        schema_policy="propagate_columns",
    )
    assert evolution["should_pause"] is True
    assert evolution["hard_breaking"] == []
    assert evolution["reasons"] == ["key_widen_needs_acknowledgement"]
    assert evolution["compatibility"] != "none"
    evidence = evolution
    if placement == "schema_evolution":
        evidence = {"schema_evolution": evolution}
    elif placement == "schema_findings":
        evidence = {"schema_findings": [{"schema_evolution": evolution}]}

    approval = build_source_drift_approval(
        message="Key widening requires acknowledgement", codes=["schema_drift"],
        evidence=evidence,
    )
    assert approval is not None
    assert approval["approvable"] is True
    assert approval["requested_scopes"] == [SCOPE_SCHEMA_DRIFT]


@pytest.mark.parametrize("kind", ["narrow_type", "primary_key_change", "unknown_future_change"])
def test_resolver_hard_pause_remains_unapprovable(kind):
    from services.drift_approval import build_source_drift_approval
    from services.schema_drift import resolve_schema_evolution

    evolution = resolve_schema_evolution(
        {"additive": [], "breaking": [{"kind": kind, "column": "id"}]},
        schema_policy="propagate_columns",
    )
    assert evolution["should_pause"] is True
    assert evolution["hard_breaking"]
    approval = build_source_drift_approval(
        message="Breaking schema change requires review", codes=["schema_drift"],
        evidence={"schema_evolution": evolution},
    )
    assert approval is not None
    assert approval["approvable"] is False
    assert approval["requested_scopes"] == []


@pytest.mark.parametrize("kind", ["drop", "rename"])
def test_generic_drift_keeps_soft_changes_reviewable(kind):
    from services.drift_approval import build_source_drift_approval

    approval = build_source_drift_approval(
        message="Mapped source changed", codes=["schema_drift"],
        evidence={"breaking": [{"kind": kind, "column": "note"}]},
    )
    assert approval["approvable"] is True
    assert approval["requested_scopes"] == [SCOPE_SCHEMA_DRIFT]


def test_preflight_schema_evidence_preserves_hard_findings_without_row_samples():
    from services.drift_approval import build_source_drift_approval, schema_evidence_from_preflight

    findings = schema_evidence_from_preflight({"gates": [
        {"id": "schema_drift", "details": {"classification": {"additive": [{"kind": "add_column", "column": "note"}]}}},
        {"id": "schema_drift", "details": {
            "hard_breaking": [{"kind": "narrow_type", "column": "amount"}],
            "sample_rows": [{"private": "not evidence"}],
        }},
    ]})
    assert len(findings) == 2
    assert all("sample_rows" not in finding for finding in findings)
    approval = build_source_drift_approval(
        message="Mixed changes", codes=["schema_drift"], evidence={"schema_findings": findings},
    )
    assert approval["approvable"] is False


@pytest.fixture
def client(tmp_path, monkeypatch) -> TestClient:
    monkeypatch.setattr(store, "STORE_PATH", tmp_path / "schedules_api.json")
    monkeypatch.setattr(store, "_mongo_backend", lambda: None)
    from src.main import app

    return TestClient(app)


@pytest.fixture
def parked(client) -> Any:
    sched = store.create_schedule({
        "name": "Excel to Snowflake",
        "source_connector_id": "src-xlsx",
        "source_table": "revenue",
        "dest_connector_id": "dst-snow",
        "dest_table": "FINANCE.REVENUE",
        "interval": "daily",
        "mappings": [{"source": "amount", "target": "AMOUNT"}],
    })
    request = build_approval_request(
        kind="source_drift",
        code="SOURCE_SCHEMA_DRIFT",
        finding="Source schema drift: column region was renamed",
        corrective_action="Confirm the mapping, then accept the new shape.",
        binding=binding_from_schedule(sched),
        requested_scopes=[SCOPE_NET_ADDITIVE_DRIFT, SCOPE_SCHEMA_DRIFT],
    )
    open_approval_request(sched.id, request)
    return sched, request


def test_every_control_the_refusal_points_at_is_registered():
    from src.routers.schedules_router import router

    paths = {getattr(r, "path", "") for r in router.routes}
    for expected in (
        "/schedules/approvals/open",
        "/schedules/{schedule_id}/approval",
        "/schedules/{schedule_id}/approvals/{approval_id}/approve",
        "/schedules/{schedule_id}/approvals/{approval_id}/reject",
        "/schedules/{schedule_id}/authorization",
    ):
        assert expected in paths, f"{expected} is not registered"


def test_a_parked_schedule_is_visible_without_opening_it(client, parked):
    sched, request = parked
    row = next(
        s for s in client.get("/api/v1/schedules/").json() if s["id"] == sched.id
    )
    assert row["needs_approval"] is True
    assert row["approval_id"] == request["id"]
    assert row["approval_code"] == "SOURCE_SCHEMA_DRIFT"
    assert row["approvable"] is True
    assert row["authorized"] is False

    inbox = client.get("/api/v1/schedules/approvals/open").json()
    assert inbox["count"] == 1
    assert [r["approval"]["id"] for r in inbox["approvals"]] == [request["id"]]
    assert inbox["approvals"][0]["schedule_name"] == "Excel to Snowflake"

    detail = client.get(f"/api/v1/schedules/{sched.id}/approval")
    assert detail.status_code == 200
    assert detail.json()["approval"]["corrective_action"]


def test_approving_names_the_decider_and_re_arms_the_run(client, parked):
    sched, request = parked
    res = client.post(
        f"/api/v1/schedules/{sched.id}/approvals/{request['id']}/approve",
        json={"reason": REASON, "schema_drift": True},
        headers={"X-Actor": ACTOR},
    )
    assert res.status_code == 200, res.text
    body = res.json()
    assert body["approval"]["resolved_by"] == ACTOR
    assert body["approval"]["status"] == "approved"
    assert body["authorization"]["max_uses"] == 1, "approve-once must not be standing"
    assert body["schedule"]["approval_request"]["status"] == "approved"
    row = next(
        s for s in client.get("/api/v1/schedules/").json() if s["id"] == sched.id
    )
    assert row["needs_approval"] is False


def test_a_decision_without_a_recorded_reason_is_rejected(client, parked):
    sched, request = parked
    res = client.post(
        f"/api/v1/schedules/{sched.id}/approvals/{request['id']}/approve",
        json={"reason": "ok"},
        headers={"X-Actor": ACTOR},
    )
    assert res.status_code == 422


def test_an_anonymous_decision_is_refused(client, parked):
    """An audit trail with no name on it is not an audit trail."""
    sched, request = parked
    res = client.post(
        f"/api/v1/schedules/{sched.id}/approvals/{request['id']}/approve",
        json={"reason": REASON, "schema_drift": True},
    )
    assert res.status_code == 400
    reloaded = store.get_schedule(sched.id)
    assert reloaded is not None
    assert reloaded.approval_request["status"] == "open"


def test_a_signed_in_operator_decides_without_naming_themselves_twice(client, parked):
    """The shipped client sends a session, not a hand-typed actor.

    With enforcement off the browser still signs in, so the verified identity is
    the decider — requiring ``X-Actor`` as well made the shipped approval control
    unusable in the default single-operator configuration.
    """
    sched, request = parked
    from src.routers import schedules_router

    class _State:
        user = {"email": "sam.operator@example.com", "role": "admin"}

    class _Req:
        state = _State()
        headers: dict[str, str] = {}

    assert schedules_router._decider(_Req()) == "sam.operator@example.com"
    assert schedules_router._decider(_Req(), authorize=True) == "sam.operator@example.com"
    assert sched.id and request["id"]


def test_a_session_role_still_binds_when_enforcement_is_off(client, monkeypatch):
    """Auth off is not authority on: a viewer session cannot decide."""
    from src.routers import schedules_router
    from src.services import auth_service

    monkeypatch.setattr(auth_service, "auth_required", lambda: False)

    class _State:
        user = {"email": "vic.viewer@example.com", "role": "viewer"}

    class _Req:
        state = _State()
        # Even a hand-typed actor cannot re-open a door the role closed.
        headers = {"X-Actor": ACTOR}

    with pytest.raises(Exception) as excinfo:
        schedules_router._decider(_Req())
    assert "403" in str(excinfo.value) or "denied" in str(excinfo.value).lower()


def test_an_unauthenticated_single_operator_may_still_name_themselves(client, parked):
    sched, request = parked
    res = client.post(
        f"/api/v1/schedules/{sched.id}/approvals/{request['id']}/approve",
        json={"reason": REASON, "schema_drift": True},
        headers={"X-Actor": ACTOR},
    )
    assert res.status_code == 200, res.text
    assert res.json()["approval"]["resolved_by"] == ACTOR


def test_approving_after_the_plan_moved_is_a_conflict_not_a_silent_sign_off(
    client, parked
):
    sched, request = parked
    store.update_schedule(sched.id, {"mappings": [{"source": "amount", "target": "NET"}]})
    res = client.post(
        f"/api/v1/schedules/{sched.id}/approvals/{request['id']}/approve",
        json={"reason": REASON, "schema_drift": True},
        headers={"X-Actor": ACTOR},
    )
    # The plan edit itself closes the finding (QA r12 Mongo D9), so a late
    # approve finds nothing open to sign instead of signing the old plan.
    assert res.status_code == 404
    assert "already resolved" in res.text
    reloaded = store.get_schedule(sched.id)
    assert reloaded is not None
    assert reloaded.approval_request.get("resolved_by") != ACTOR


def test_an_unknown_decision_is_not_found(client, parked):
    sched, _request = parked
    res = client.post(
        f"/api/v1/schedules/{sched.id}/approvals/appr-nope/approve",
        json={"reason": REASON},
        headers={"X-Actor": ACTOR},
    )
    assert res.status_code == 404


def test_rejecting_pauses_the_schedule(client, parked):
    sched, request = parked
    res = client.post(
        f"/api/v1/schedules/{sched.id}/approvals/{request['id']}/reject",
        json={"reason": "The upstream change is wrong."},
        headers={"X-Actor": ACTOR},
    )
    assert res.status_code == 200, res.text
    assert res.json()["approval"]["status"] == "rejected"
    assert client.get("/api/v1/schedules/approvals/open").json()["count"] == 0


def test_standing_authority_can_be_granted_then_revoked(client, parked):
    sched, _request = parked
    granted = client.post(
        f"/api/v1/schedules/{sched.id}/authorization",
        json={
            "reason": REASON,
            "scopes": [SCOPE_SCHEMA_DRIFT],
            "schema_drift": True,
            "expires_in_days": 14,
        },
        headers={"X-Actor": ACTOR},
    )
    assert granted.status_code == 200, granted.text
    assert granted.json()["authorization"]["actor"] == ACTOR

    row = next(s for s in client.get("/api/v1/schedules/").json() if s["id"] == sched.id)
    assert row["authorized"] is True

    revoked = client.delete(
        f"/api/v1/schedules/{sched.id}/authorization",
        headers={"X-Actor": ACTOR},
    )
    assert revoked.status_code == 200, revoked.text
    assert revoked.json()["authorization"]["revoked_by"] == ACTOR
    row = next(s for s in client.get("/api/v1/schedules/").json() if s["id"] == sched.id)
    assert row["authorized"] is False


def test_a_scope_nobody_may_delegate_is_refused_at_the_edge(client, parked):
    sched, _request = parked
    res = client.post(
        f"/api/v1/schedules/{sched.id}/authorization",
        json={"reason": REASON, "scopes": ["narrow_type"]},
        headers={"X-Actor": ACTOR},
    )
    assert res.status_code == 422
    reloaded = store.get_schedule(sched.id)
    assert reloaded is not None and not reloaded.standing_authorization


def test_delegating_authority_needs_more_than_permission_to_run_schedules(
    client, parked, monkeypatch
):
    """`schedule.manage` decides one run; minting standing authority is admin work."""
    from services.rbac import Permission, role_permissions
    from src.services import auth_service

    sched, request = parked
    monkeypatch.setattr(auth_service, "auth_required", lambda: True)
    editor = {"email": "eve.editor@example.com", "role": "editor"}

    perms = role_permissions("editor")
    assert Permission.SCHEDULE_MANAGE in perms
    assert Permission.SCHEDULE_AUTHORIZE not in perms, (
        "an editor must not be able to sign for every future run"
    )
    assert Permission.SCHEDULE_AUTHORIZE in role_permissions("admin")

    # And the endpoint enforces exactly that distinction.
    from src.routers import schedules_router

    class _State:
        user = editor

    class _Req:
        state = _State()
        headers: dict[str, str] = {}

    assert schedules_router._decider(_Req()) == editor["email"]
    with pytest.raises(Exception) as excinfo:
        schedules_router._decider(_Req(), authorize=True)
    assert "403" in str(excinfo.value) or "denied" in str(excinfo.value).lower()
    assert sched.id and request["id"]


def test_accept_records_finding_schema_without_a_live_probe(client, tmp_path, monkeypatch):
    """Accept must not hang on Snowflake. The finding already has the shape."""
    ntz = {"joining_date": "TIMESTAMP_NTZ", "emp_id": "NUMBER"}
    sched = store.create_schedule({
        "name": "venky_schedule1",
        "source_connector_id": "src-sf",
        "source_table": "EMPLOYEE_EXCELDATA",
        "dest_connector_id": "dst-mysql",
        "dest_table": "SUNDAY0816",
        "interval": "hourly",
        "mappings": [{"source": c, "target": c} for c in ntz],
        "source_schema": ntz,
    })
    request = build_approval_request(
        kind="source_drift",
        code="SOURCE_SCHEMA_DRIFT",
        finding=(
            "Source schema changed since the last run in a way this transfer reads: "
            "joining_date: TIMESTAMP_NTZ → TIMESTAMP_NTZ (narrow_type)"
        ),
        corrective_action="Accept the new source shape as the baseline.",
        binding=binding_from_schedule(sched),
        evidence={
            "breaking": [{
                "kind": "narrow_type",
                "column": "joining_date",
                "old_type": "TIMESTAMP_NTZ",
                "new_type": "TIMESTAMP_NTZ",
            }],
            "current_schema": ntz,
            "current_columns": list(ntz),
        },
    )
    open_approval_request(sched.id, request)

    def _boom(*_a, **_k):
        raise AssertionError("Accept must not re-probe the warehouse")

    monkeypatch.setattr(
        "services.schedule_runner.probe_schedule_source_schema",
        _boom,
        raising=False,
    )
    monkeypatch.setattr(
        "src.routers.schedules_router._probe_source_schema_timed",
        _boom,
        raising=False,
    )

    res = client.post(f"/api/v1/schedules/{sched.id}/accept-source-schema")
    assert res.status_code == 200, res.text
    body = res.json()
    assert body["success"] is True
    assert body["recorded_from"] == "finding"
    assert body["approval_closed"] is True
    reloaded = store.get_schedule(sched.id)
    assert reloaded is not None
    assert reloaded.approval_request["status"] == "approved"
    assert reloaded.last_status != "needs_approval"
    assert reloaded.source_schema["joining_date"] == "TIMESTAMP_NTZ"


@pytest.mark.parametrize("current_key", [[], ["new_id"]])
def test_accept_source_schema_records_finding_primary_key(client, current_key):
    sched = store.create_schedule({
        "name": "primary key drift",
        "source_connector_id": "src",
        "source_table": "orders",
        "dest_connector_id": "dst",
        "dest_table": "orders",
        "source_schema": {"id": "INTEGER", "new_id": "INTEGER"},
        "source_primary_key": ["id"],
    })
    finding = build_approval_request(
        kind="source_drift",
        code="SOURCE_SCHEMA_DRIFT",
        finding="Primary key changed.",
        corrective_action="Review and accept the source schema.",
        binding=binding_from_schedule(sched),
        evidence={
            "current_schema": {"id": "INTEGER", "new_id": "INTEGER"},
            "current_columns": ["id", "new_id"],
            "current_primary_key": current_key,
        },
    )
    open_approval_request(sched.id, finding)

    res = client.post(f"/api/v1/schedules/{sched.id}/accept-source-schema")
    assert res.status_code == 200, res.text
    assert store.get_schedule(sched.id).source_primary_key == current_key


def test_accept_source_schema_keeps_underscored_key_and_column(client):
    schema = {"_id": "INTEGER", "_value": "TEXT", "name": "TEXT"}
    sched = store.create_schedule({
        "name": "underscored fields", "source_connector_id": "src", "source_table": "orders",
        "dest_connector_id": "dst", "dest_table": "orders",
        "source_schema": schema, "source_primary_key": ["_id"],
    })
    finding = build_approval_request(
        kind="source_drift", code="SOURCE_SCHEMA_DRIFT",
        finding="Review source shape.", corrective_action="Review the source schema.",
        binding=binding_from_schedule(sched),
        evidence={"current_schema": schema, "current_columns": list(schema),
                  "current_primary_key": ["_id"]},
    )
    open_approval_request(sched.id, finding)
    response = client.post(f"/api/v1/schedules/{sched.id}/accept-source-schema")
    assert response.status_code == 200, response.text
    saved = store.get_schedule(sched.id)
    assert saved.source_schema == schema
    assert saved.source_primary_key == ["_id"]


def test_accept_source_schema_refuses_incomplete_finding(client):
    schema = {"id": "INTEGER", "amount": "VARCHAR"}
    sched = store.create_schedule({
        "name": "partial source shape", "source_connector_id": "src", "source_table": "orders",
        "dest_connector_id": "dst", "dest_table": "orders", "source_schema": schema,
    })
    finding = build_approval_request(
        kind="source_drift", code="SOURCE_SCHEMA_DRIFT",
        finding="Review source shape.", corrective_action="Review the source schema.",
        binding=binding_from_schedule(sched),
        evidence={"current_schema": {"id": "INTEGER"}, "current_columns": list(schema)},
    )
    open_approval_request(sched.id, finding)
    response = client.post(f"/api/v1/schedules/{sched.id}/accept-source-schema")
    assert response.status_code == 502, response.text
    saved = store.get_schedule(sched.id)
    assert saved.source_schema == schema
    assert saved.approval_request["status"] == "open"


@pytest.mark.parametrize("invalid", [None, "", " ", {}, {"type": None}, []])
def test_accept_source_schema_rejects_missing_type(client, invalid):
    schema = {"id": "INTEGER", "amount": "VARCHAR"}
    sched = store.create_schedule({
        "name": "invalid source type", "source_connector_id": "src", "source_table": "orders",
        "dest_connector_id": "dst", "dest_table": "orders", "source_schema": schema,
    })
    finding = build_approval_request(
        kind="source_drift", code="SOURCE_SCHEMA_DRIFT",
        finding="Review source shape.", corrective_action="Review the source schema.",
        binding=binding_from_schedule(sched),
        evidence={"current_schema": {"id": "INTEGER", "amount": invalid}},
    )
    open_approval_request(sched.id, finding)
    response = client.post(f"/api/v1/schedules/{sched.id}/accept-source-schema")
    assert response.status_code == 502, response.text
    saved = store.get_schedule(sched.id)
    assert saved.source_schema == schema
    assert saved.approval_request["status"] == "open"


@pytest.mark.parametrize("invalid", [None, {}, [], "", "invalid"])
def test_accept_does_not_replace_invalid_finding_with_live_probe(client, monkeypatch, invalid):
    schema = {"id": "INTEGER"}
    sched = store.create_schedule({
        "name": "invalid finding schema", "source_connector_id": "src", "source_table": "orders",
        "dest_connector_id": "dst", "dest_table": "orders", "source_schema": schema,
    })
    finding = build_approval_request(
        kind="source_drift", code="SOURCE_SCHEMA_DRIFT",
        finding="Review source shape.", corrective_action="Review the source schema.",
        binding=binding_from_schedule(sched), evidence={"current_schema": invalid},
    )
    open_approval_request(sched.id, finding)
    def unexpected_probe(*_args):
        pytest.fail("malformed finding must not be replaced by a live probe")
    monkeypatch.setattr("src.routers.schedules_router._probe_source_schema_timed", unexpected_probe)
    response = client.post(f"/api/v1/schedules/{sched.id}/accept-source-schema")
    assert response.status_code == 502, response.text
    saved = store.get_schedule(sched.id)
    assert saved.source_schema == schema
    assert saved.approval_request["status"] == "open"


@pytest.mark.parametrize("invalid", [None, "", " ", {}, {"type": None}, []])
def test_accept_refuses_malformed_live_type_evidence(client, monkeypatch, invalid):
    schema = {"id": "INTEGER", "amount": "VARCHAR"}
    sched = store.create_schedule({
        "name": "invalid live schema", "source_connector_id": "src", "source_table": "orders",
        "dest_connector_id": "dst", "dest_table": "orders", "source_schema": schema,
    })
    finding = build_approval_request(
        kind="source_drift", code="SOURCE_SCHEMA_DRIFT",
        finding="Review source shape.", corrective_action="Review the source schema.",
        binding=binding_from_schedule(sched), evidence={},
    )
    open_approval_request(sched.id, finding)
    monkeypatch.setattr("services.schedule_runner._resolve_connector", lambda *_: object())
    monkeypatch.setattr("services.schedule_runner._endpoint_from_connector", lambda *_: object())
    monkeypatch.setattr("services.schedule_runner._apply_callable_schedule_source", lambda *_: None)
    monkeypatch.setattr("src.routers.schedules_router._probe_source_schema_timed", lambda *_: {
        "schema": {"id": "INTEGER", "amount": invalid},
    })
    response = client.post(f"/api/v1/schedules/{sched.id}/accept-source-schema")
    assert response.status_code == 502, response.text
    saved = store.get_schedule(sched.id)
    assert saved.source_schema == schema
    assert saved.approval_request["status"] == "open"


@pytest.mark.parametrize("from_finding", [True, False])
def test_accept_with_nested_type_declarations(client, monkeypatch, from_finding):
    schema = {"id": "INTEGER", "amount": "VARCHAR"}
    sched = store.create_schedule({
        "name": "nested finding schema", "source_connector_id": "src", "source_table": "orders",
        "dest_connector_id": "dst", "dest_table": "orders", "source_schema": schema,
    })
    nested = {"id": {"type": "INTEGER"}, "amount": {"data_type": "VARCHAR"}}
    finding = build_approval_request(
        kind="source_drift", code="SOURCE_SCHEMA_DRIFT",
        finding="Review source shape.", corrective_action="Review the source schema.",
        binding=binding_from_schedule(sched),
        evidence={"current_schema": nested} if from_finding else {},
    )
    open_approval_request(sched.id, finding)
    if not from_finding:
        monkeypatch.setattr("services.schedule_runner._resolve_connector", lambda *_: object())
        monkeypatch.setattr("services.schedule_runner._endpoint_from_connector", lambda *_: object())
        monkeypatch.setattr("services.schedule_runner._apply_callable_schedule_source", lambda *_: None)
        monkeypatch.setattr(
            "src.routers.schedules_router._probe_source_schema_timed", lambda *_: {"schema": nested},
        )
    response = client.post(f"/api/v1/schedules/{sched.id}/accept-source-schema")
    assert response.status_code == 200, response.text
    saved = store.get_schedule(sched.id)
    assert saved.source_schema == schema
    assert saved.approval_request["status"] == "approved"


@pytest.mark.parametrize(("current_key", "observed"), [
    ([], True), (["new_id"], True), (None, None), ([], False),
    ([], "false"), ([], None), ([], 1),
])
def test_accept_source_schema_records_live_probed_primary_key(
    client, monkeypatch, current_key, observed
):
    sched = store.create_schedule({
        "name": "live primary key",
        "source_connector_id": "src",
        "source_table": "orders",
        "dest_connector_id": "dst",
        "dest_table": "orders",
        "source_schema": {"id": "INTEGER", "new_id": "INTEGER"},
        "source_primary_key": ["id"],
    })
    finding = build_approval_request(
        kind="source_drift",
        code="SOURCE_SCHEMA_DRIFT",
        finding="Primary key changed.",
        corrective_action="Review the source schema.",
        binding=binding_from_schedule(sched),
        evidence={"current_primary_key": ["stale_id"]},
    )
    open_approval_request(sched.id, finding)
    monkeypatch.setattr("services.schedule_runner._resolve_connector", lambda *_: object())
    monkeypatch.setattr("services.schedule_runner._endpoint_from_connector", lambda *_: object())
    monkeypatch.setattr("services.schedule_runner._apply_callable_schedule_source", lambda *_: None)
    monkeypatch.setattr(
        "src.routers.schedules_router._probe_source_schema_timed",
        lambda *_: {
            "schema": {"id": "INTEGER", "new_id": "INTEGER"},
            "columns": ["id", "new_id"],
            "primary_key_columns": current_key,
            "primary_key_observed": observed,
        },
    )

    res = client.post(f"/api/v1/schedules/{sched.id}/accept-source-schema")
    if current_key is None or observed is not True:
        assert res.status_code == 502, res.text
        assert store.get_schedule(sched.id).source_primary_key == ["id"]
        assert store.get_schedule(sched.id).approval_request["status"] == "open"
        return
    assert res.status_code == 200, res.text
    assert store.get_schedule(sched.id).source_primary_key == current_key


@pytest.mark.parametrize("key_metadata", [
    "id", [None], [""], [1], ["id", "ID"], ["id", "missing"], ["missing"],
])
def test_accept_source_schema_rejects_malformed_primary_key_evidence(client, key_metadata):
    sched = store.create_schedule({
        "name": "invalid primary key evidence",
        "source_connector_id": "src",
        "source_table": "orders",
        "dest_connector_id": "dst",
        "dest_table": "orders",
        "source_schema": {"id": "INTEGER"},
        "source_primary_key": ["id"],
    })
    finding = build_approval_request(
        kind="source_drift",
        code="SOURCE_SCHEMA_DRIFT",
        finding="Primary key changed.",
        corrective_action="Review the source schema.",
        binding=binding_from_schedule(sched),
        evidence={"current_schema": {"id": "INTEGER"}, "current_primary_key": key_metadata},
    )
    open_approval_request(sched.id, finding)

    res = client.post(f"/api/v1/schedules/{sched.id}/accept-source-schema")
    assert res.status_code == 502
    reloaded = store.get_schedule(sched.id)
    assert reloaded.source_primary_key == ["id"]
    assert reloaded.approval_request["status"] == "open"


def test_same_declaration_park_is_released_for_the_next_beat(client):
    """The hourly cadence must not stay suppressed after a false NTZ narrow."""
    from datetime import datetime, timedelta, timezone

    from services.schedule_approvals import release_same_declaration_source_drift

    sched = store.create_schedule({
        "name": "venky_schedule1",
        "source_connector_id": "src-sf",
        "source_table": "EMPLOYEE_EXCELDATA",
        "dest_connector_id": "dst-mysql",
        "dest_table": "SUNDAY0816",
        "interval": "hourly",
        "enabled": True,
        "mappings": [{"source": "joining_date", "target": "joining_date"}],
    })
    past = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
    store.update_schedule(sched.id, {"next_run_at": past, "enabled": True})
    parked = open_approval_request(
        sched.id,
        build_approval_request(
            kind="source_drift",
            code="SOURCE_SCHEMA_DRIFT",
            finding="joining_date: TIMESTAMP_NTZ → TIMESTAMP_NTZ (narrow_type)",
            corrective_action="Accept the new source shape.",
            binding=binding_from_schedule(sched),
            evidence={
                "breaking": [{
                    "kind": "narrow_type",
                    "column": "joining_date",
                    "old_type": "TIMESTAMP_NTZ",
                    "new_type": "TIMESTAMP_NTZ",
                }],
            },
        ),
    )
    assert parked is not None
    assert sched.id not in {s.id for s in store.due_schedules()}
    assert release_same_declaration_source_drift() == 1
    assert sched.id in {s.id for s in store.due_schedules()}


def _create_new_maps():
    return [
        {
            "source": "id",
            "target": "id",
            "source_type": "BIGINT",
            "target_type": "BIGINT",
        }
    ]


def test_create_new_dest_exists_park_is_released_when_stamp_holds(client):
    from services.decision_kernel import build_artifact_from_mappings
    from services.schedule_approvals import release_create_new_dest_exists_false_refuse

    maps = _create_new_maps()
    stamped = build_artifact_from_mappings(
        maps,
        dest_db="snowflake",
        dest_fingerprint="",
        sync_mode="full_refresh_append",
        route_id="validate:snowflake",
        artifact_id="da_inline",
        created_at="1970-01-01T00:00:00+00:00",
    )
    sched = store.create_schedule({
        "name": "MySQL connectionCrown → newtable",
        "source_connector_id": "src-mysql",
        "source_table": "sample",
        "dest_connector_id": "dst-snow",
        "dest_table": "newtable",
        "interval": "hourly",
        "sync_mode": "full_refresh_append",
        "enabled": True,
        "mappings": maps,
        "approved_decision_artifact_hash": stamped.content_hash,
    })
    from datetime import datetime, timedelta, timezone

    past = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
    store.update_schedule(sched.id, {"next_run_at": past, "enabled": True})
    parked = open_approval_request(
        sched.id,
        build_approval_request(
            kind="run_refused",
            code="RUN_REFUSED",
            finding=(
                "Decision Artifact DDL identity diverged from current Map — "
                "re-run Validate before Execute."
            ),
            corrective_action="Open Validate for this job.",
            binding=binding_from_schedule(sched),
        ),
    )
    assert parked is not None
    assert sched.id not in {s.id for s in store.due_schedules()}
    assert release_create_new_dest_exists_false_refuse(dest_db="snowflake") == 1
    assert sched.id in {s.id for s in store.due_schedules()}


def test_create_new_dest_exists_park_stays_when_map_edited(client):
    from services.decision_kernel import build_artifact_from_mappings
    from services.schedule_approvals import release_create_new_dest_exists_false_refuse

    maps = _create_new_maps()
    stamped = build_artifact_from_mappings(
        maps,
        dest_db="snowflake",
        dest_fingerprint="",
        sync_mode="full_refresh_overwrite",
        route_id="validate:snowflake",
        artifact_id="da_inline",
        created_at="1970-01-01T00:00:00+00:00",
    )
    edited = [
        {
            "source": "id",
            "target": "id",
            "source_type": "BIGINT",
            "target_type": "VARCHAR(8)",
        }
    ]
    sched = store.create_schedule({
        "name": "edited map",
        "source_connector_id": "src-mysql",
        "source_table": "sample",
        "dest_connector_id": "dst-snow",
        "dest_table": "newtable",
        "interval": "hourly",
        "enabled": True,
        "mappings": edited,
        "approved_decision_artifact_hash": stamped.content_hash,
    })
    open_approval_request(
        sched.id,
        build_approval_request(
            kind="run_refused",
            code="RUN_REFUSED",
            finding=(
                "Decision Artifact DDL identity diverged from current Map — "
                "re-run Validate before Execute."
            ),
            corrective_action="Open Validate for this job.",
            binding=binding_from_schedule(sched),
        ),
    )
    assert release_create_new_dest_exists_false_refuse(dest_db="snowflake") == 0
    assert store.has_open_approval(store.get_schedule(sched.id))


def test_zero_retry_budget_park_releases_when_create_new_stamp_holds(client):
    from services.decision_kernel import build_artifact_from_mappings
    from services.schedule_approvals import release_create_new_dest_exists_false_refuse

    maps = _create_new_maps()
    stamped = build_artifact_from_mappings(
        maps,
        dest_db="snowflake",
        dest_fingerprint="",
        sync_mode="full_refresh_overwrite",
        route_id="validate:snowflake",
        artifact_id="da_inline",
        created_at="1970-01-01T00:00:00+00:00",
    )
    sched = store.create_schedule({
        "name": "budget mask",
        "source_connector_id": "src-mysql",
        "source_table": "sample",
        "dest_connector_id": "dst-snow",
        "dest_table": "newtable",
        "interval": "hourly",
        "enabled": True,
        "mappings": maps,
        "approved_decision_artifact_hash": stamped.content_hash,
    })
    open_approval_request(
        sched.id,
        build_approval_request(
            kind="run_refused",
            code="RUN_REFUSED",
            finding="Retry budget exhausted after 0 attempt(s).",
            corrective_action="Open Validate for this job and resolve the blocking check.",
            binding=binding_from_schedule(sched),
        ),
    )
    assert release_create_new_dest_exists_false_refuse(dest_db="snowflake") == 1
