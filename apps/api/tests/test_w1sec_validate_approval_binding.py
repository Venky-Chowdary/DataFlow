"""SEC-APPROVAL-1: Execute and schedule saves run only under a real Validate approval.

P1: Execute of a validated plan with the Validate stamps left out stamped its
    own preflight and wrote a column nobody approved.
P2: the approval did not bind the destination: Validate of table s1 ran into s2.
P3: a schedule save re-stamped whatever rows were saved.

The Studio flow (Validate, then Run with Validate's stamps) and a schedule saved
from a real Validate keep working.
"""

from __future__ import annotations

import json
import uuid

import pytest

from tests import g11_studio_flow as flow
from tests import r4_route_harness as h

pytestmark = pytest.mark.timeout(600)


@pytest.fixture
def client(tmp_path, monkeypatch):
    orig = monkeypatch.setenv

    def _setenv(name, value, prepend=None):
        if name == "DATAFLOW_SEED_DEMO" and value == "":
            value = "false"
        return orig(name, value, prepend)

    monkeypatch.setenv = _setenv
    h.isolate(tmp_path, monkeypatch)
    from fastapi.testclient import TestClient

    from src.main import app

    with TestClient(app) as c:
        yield c


def _world(token):
    h.pg_conn()
    s1, s2, schema = f"w1sec_s1_{token}", f"w1sec_s2_{token}", f"w1sec_{token}"
    for t in (s1, s2):
        h.execute("postgresql", f"CREATE TABLE {t} (id int PRIMARY KEY, v int)")  # nosec B608
        h.execute("postgresql", f"INSERT INTO {t} VALUES (1, 10), (2, 20)")  # nosec B608
    h.execute("postgresql", f"CREATE SCHEMA {schema}")
    for t in (s1, s2):
        h.execute("postgresql", f"CREATE TABLE {schema}.{t} (id bigint, v_ok bigint, v_evil bigint)")
    from services.connector_store import create_connector

    src = create_connector({"name": f"w1sec-src-{token}", "role": "source", "workspace_id": "",
                            "ssl": False, **h.dest_config("postgresql")})
    dst = create_connector({"name": f"w1sec-dst-{token}", "role": "destination", "workspace_id": "",
                            "ssl": False, **{**h.dest_config("postgresql"), "schema": schema}})
    source = {"kind": "database", "format": "postgresql", "connector_id": src.id,
              "database": h.PG["database"], "table": s1}
    destination = {"kind": "database", "format": "postgresql", "connector_id": dst.id,
                   "database": h.PG["database"], "schema": schema, "table": s1}
    maps = [{"source": "id", "target": "id", "confidence": 1.0, "source_type": "INTEGER", "target_type": "BIGINT"},
            {"source": "v", "target": "v_ok", "confidence": 1.0, "source_type": "INTEGER", "target_type": "BIGINT"}]
    return s1, s2, schema, source, destination, maps


def _drop(s1, s2, schema):
    for t in (s1, s2):
        h.drop_table("postgresql", t)
    h.execute("postgresql", f"DROP SCHEMA IF EXISTS {schema} CASCADE")


def _rows(schema, table, col):
    return h.query("postgresql", f"SELECT {col} FROM {schema}.{table} WHERE {col} IS NOT NULL")  # nosec B608


def _form(source, destination, plan_id, pf, mappings, *, stamps=True):
    proof = pf.get("proof_bundle") or {}
    artifact = proof.get("decision_artifact") or {}
    form = {
        "source_kind": "database", "source_format": source["format"],
        "source_connector_id": source.get("connector_id") or "", "source_database": source.get("database") or "",
        "source_table": source.get("table") or "",
        "dest_kind": "database", "dest_format": destination["format"],
        "dest_connector_id": destination.get("connector_id") or "",
        "dest_database": destination.get("database") or "",
        "dest_table": destination["table"], "dest_collection": destination["table"],
        "skip_preflight": "false", "async_mode": "false", "plan_id": plan_id,
        "mappings_json": json.dumps(mappings), "sync_mode": "full_refresh_append",
        "validation_mode": "strict", "schema_policy": "propagate_all",
    }
    if stamps:
        form.update({
            "approved_decision_artifact_hash": proof.get("decision_artifact_hash") or artifact["content_hash"],
            "approved_ddl_identity_hash": (proof.get("ddl_identity") or {}).get("ddl_identity_hash", ""),
            "decision_artifact_json": json.dumps(artifact),
        })
    return form


def _validate(client, source, destination, maps):
    plan_id, pf = flow.validate(
        client, source=source, destination=destination, columns=["id", "v"],
        types={"id": "INTEGER", "v": "INTEGER"}, mappings=maps,
        sync_mode="full_refresh_append", schema_policy="propagate_all")
    assert pf.get("passed") is True, flow.blockers(pf)
    return plan_id, pf


def _detail(resp):
    body = resp.json()
    return body.get("detail") if isinstance(body.get("detail"), dict) else body


def test_p1_a_validated_plan_without_its_stamps_is_refused_not_self_stamped(client):
    token = uuid.uuid4().hex[:8]
    s1, s2, schema, source, destination, maps = _world(token)
    try:
        plan_id, pf = _validate(client, source, destination, maps)
        evil = [dict(maps[0]), {**maps[1], "target": "v_evil"}]
        resp = client.post("/api/v1/transfer/run", data=_form(source, destination, plan_id, pf, evil, stamps=False))
        assert resp.status_code == 409, resp.text[:300]
        assert _detail(resp).get("code") == "validate_approval_required"
        assert _rows(schema, s1, "v_evil") == [] and _rows(schema, s1, "v_ok") == []
        # Control: the Studio flow, Validate's own stamps on the Map it approved, runs.
        ok = client.post("/api/v1/transfer/run",
                         data=_form(source, destination, plan_id, pf, pf.get("mappings") or maps))
        assert ok.status_code == 200 and _detail(ok).get("success") is True, ok.text[:400]
        assert len(_rows(schema, s1, "v_ok")) == 2
    finally:
        _drop(s1, s2, schema)


def test_p2_an_approval_for_table_s1_does_not_run_into_s2(client):
    token = uuid.uuid4().hex[:8]
    s1, s2, schema, source, destination, maps = _world(token)
    try:
        plan_id, pf = _validate(client, source, destination, maps)
        other = dict(destination, table=s2)
        resp = client.post("/api/v1/transfer/run", data=_form(source, other, plan_id, pf, pf.get("mappings") or maps))
        assert resp.status_code == 409, resp.text[:300]
        assert _detail(resp).get("code") == "validate_approval_destination"
        assert _rows(schema, s2, "v_ok") == []
    finally:
        _drop(s1, s2, schema)


def test_p2_binding_rules_unit():
    from services.validate_approvals import _binding_matches, binding_of

    rec = binding_of({"table": "s1", "connector_id": "c1"}, [{"name": "s1"}, {"name": "s2"}])
    assert _binding_matches(rec, binding_of({"table": "s1", "connector_id": "c1"},
                                            [{"name": "s2"}, {"name": "s1"}, {"name": "x", "selected": False}]))
    assert not _binding_matches(rec, binding_of({"table": "s2", "connector_id": "c1"}, [{"name": "s1"}, {"name": "s2"}]))
    assert not _binding_matches(rec, binding_of({"table": "s1", "connector_id": "c1"}, [{"name": "s1"}]))
    assert not _binding_matches(rec, binding_of({"table": "s1", "connector_id": "c2"}, [{"name": "s1"}, {"name": "s2"}]))
    single = binding_of({"table": "s1"}, [])
    assert _binding_matches(single, binding_of({"table": "s1"}, [{"name": "s1"}]))
    assert not _binding_matches(single, binding_of({"table": "s1"}, [{"name": "s2"}]))


@pytest.mark.parametrize("passed", [False, None, "true", 1])
def test_failed_validate_cannot_approve_schedule_or_execute(monkeypatch, passed):
    from fastapi import HTTPException

    import services.validate_approvals as ledger
    from services.conversion_contract import approved_mapping_ddl_fingerprint

    maps = [{"source": "id", "target": "id", "source_type": "INTEGER",
             "target_type": "BIGINT"}]
    stamp = "a" * 64
    row = {
        "decision_hashes": [stamp],
        "ddl_identity_hash": approved_mapping_ddl_fingerprint(maps, dest_db="postgresql"),
        "binding": ledger.binding_of({"table": "orders", "connector_id": "dest"}),
        "passed": passed,
    }
    monkeypatch.setattr(ledger, "approvals", lambda **_: [row])
    schedule = {
        "mappings": maps, "dest_connector_id": "dest", "dest_table": "orders",
        "approved_decision_artifact_hash": stamp,
    }
    assert not ledger.schedule_stamp_verified(schedule, dest_db="postgresql")
    request = {
        "approved_decision_artifact_hash": stamp,
        "destination": {"table": "orders", "connector_id": "dest"},
    }
    with pytest.raises(HTTPException) as excinfo:
        ledger.assert_execute_approved(request)
    assert excinfo.value.status_code == 409
    assert excinfo.value.detail["code"] == "validate_approval_failed"


def test_passing_validate_approves_same_schedule_and_execute(monkeypatch):
    import services.validate_approvals as ledger
    from services.conversion_contract import approved_mapping_ddl_fingerprint
    from services.decision_kernel import build_artifact_from_mappings

    maps = [{"source": "id", "target": "id", "source_type": "INTEGER",
             "target_type": "BIGINT"}]
    stamp = "b" * 64
    artifact = build_artifact_from_mappings(maps, dest_db="postgresql").to_dict()
    row = {
        "decision_hashes": [stamp], "passed": True,
        "ddl_identity_hash": approved_mapping_ddl_fingerprint(maps, dest_db="postgresql"),
        "binding": ledger.binding_of({"table": "orders", "connector_id": "dest"}),
        **{key: artifact[key] for key in ("mapping_value_hash", "source_columns", "sync_mode", "error_policy")},
    }
    monkeypatch.setattr(ledger, "approvals", lambda **_: [row])
    assert ledger.schedule_stamp_verified({
        "mappings": maps, "dest_connector_id": "dest", "dest_table": "orders",
        "approved_decision_artifact_hash": stamp,
    }, dest_db="postgresql")
    ledger.assert_execute_approved({
        "approved_decision_artifact_hash": stamp,
        "destination": {"table": "orders", "connector_id": "dest"},
    })


def test_recorded_connector_cannot_be_omitted_from_schedule_or_execute(monkeypatch):
    from fastapi import HTTPException

    import services.validate_approvals as ledger
    from services.decision_kernel import build_artifact_from_mappings

    maps = [{"source": "id", "target": "id", "source_type": "INTEGER",
             "target_type": "BIGINT"}]
    art = build_artifact_from_mappings(maps, dest_db="postgresql")
    artifact = art.to_dict()
    row = {
        "decision_hashes": [art.content_hash], "passed": True,
        "ddl_identity_hash": art.ddl.ddl_identity_hash,
        "binding": ledger.binding_of({"table": "orders", "connector_id": "dest"}),
        **{key: artifact[key] for key in ("mapping_value_hash", "source_columns", "sync_mode", "error_policy")},
    }
    monkeypatch.setattr(ledger, "approvals", lambda **_: [row])
    assert not ledger.schedule_stamp_verified({
        "mappings": maps, "dest_table": "orders",
        "approved_decision_artifact_hash": art.content_hash,
    }, dest_db="postgresql")
    with pytest.raises(HTTPException) as excinfo:
        ledger.assert_execute_approved({
            "approved_decision_artifact_hash": art.content_hash,
            "destination": {"table": "orders"},
        })
    assert excinfo.value.detail["code"] == "validate_approval_destination"


@pytest.mark.parametrize("changed", [
    {"schema": "private"}, {"schema": ""},
    {"database": "other"}, {"database": ""},
    {"schema": "PUBLIC"}, {"database": "WAREHOUSE"},
    {"table": "ORDERS"},
])
def test_recorded_database_and_schema_bind_schedule_and_execute(monkeypatch, changed):
    from fastapi import HTTPException

    import services.validate_approvals as ledger
    from services.decision_kernel import build_artifact_from_mappings

    maps = [{"source": "id", "target": "id", "source_type": "INTEGER",
             "target_type": "BIGINT"}]
    art = build_artifact_from_mappings(maps, dest_db="postgresql")
    artifact = art.to_dict()
    destination = {"table": "orders", "connector_id": "dest",
                   "schema": "public", "database": "warehouse"}
    row = {
        "decision_hashes": [art.content_hash], "passed": True,
        "ddl_identity_hash": art.ddl.ddl_identity_hash,
        "binding": ledger.binding_of(destination),
        **{key: artifact[key] for key in ("mapping_value_hash", "source_columns", "sync_mode", "error_policy")},
    }
    monkeypatch.setattr(ledger, "approvals", lambda **_: [row])
    assert ledger.schedule_stamp_verified({
        "mappings": maps, "dest_table": "orders", "dest_connector_id": "dest",
        "dest_schema": "public", "dest_database": "warehouse",
        "approved_decision_artifact_hash": art.content_hash,
    }, dest_db="postgresql")
    ledger.assert_execute_approved({
        "approved_decision_artifact_hash": art.content_hash, "destination": destination,
    })
    target = {**destination, **changed}
    schedule = {"mappings": maps, "dest_table": target["table"],
                "dest_connector_id": target["connector_id"], "dest_schema": target["schema"],
                "dest_database": target["database"], "approved_decision_artifact_hash": art.content_hash}
    assert not ledger.schedule_stamp_verified(schedule, dest_db="postgresql")
    with pytest.raises(HTTPException) as excinfo:
        ledger.assert_execute_approved({
            "approved_decision_artifact_hash": art.content_hash, "destination": target,
        })
    assert excinfo.value.detail["code"] == "validate_approval_destination"


def test_direct_preflight_records_destination_namespace(monkeypatch):
    import services.validate_approvals as ledger
    from src.routers.preflight_router import PreflightRequest, _record_validate_approval

    recorded = []
    monkeypatch.setattr(ledger, "record_validate", lambda *args, **kwargs: recorded.append(kwargs))
    body = PreflightRequest(
        columns=["id"], mappings=[], dest_table="orders", connector_id="dest",
        dest_database="warehouse", dest_schema="private",
    )
    _record_validate_approval(body, {})
    assert recorded[0]["binding"] == ledger.binding_of({
        "table": "orders", "connector_id": "dest",
        "database": "warehouse", "schema": "private",
    })


def test_passing_validate_for_another_table_cannot_rescue_failed_validate(monkeypatch):
    from fastapi import HTTPException

    import services.validate_approvals as ledger

    stamp = "c" * 64
    monkeypatch.setattr(ledger, "approvals", lambda **_: [
        {"decision_hashes": [stamp], "passed": False,
         "binding": ledger.binding_of({"table": "orders", "connector_id": "dest"})},
        {"decision_hashes": [stamp], "passed": True,
         "binding": ledger.binding_of({"table": "other", "connector_id": "dest"})},
    ])
    with pytest.raises(HTTPException) as excinfo:
        ledger.assert_execute_approved({
            "approved_decision_artifact_hash": stamp,
            "destination": {"table": "orders", "connector_id": "dest"},
        })
    assert excinfo.value.detail["code"] == "validate_approval_destination"


@pytest.mark.parametrize(("passed", "expected"), [
    (True, True), (False, False), ("true", False), (1, False), (None, False),
])
def test_approval_record_preserves_only_explicit_passing_boolean(monkeypatch, passed, expected):
    import services.validate_approvals as ledger

    rows = []

    class Collection:
        def insert_one(self, row):
            rows.append(row)

    monkeypatch.setattr(ledger, "_collection", lambda: Collection())
    ledger.record_validate(
        {"passed": passed, "proof_bundle": {"decision_artifact_hash": "d" * 64}},
        workspace_id="", binding={},
    )
    assert rows[0]["passed"] is expected


def test_persisted_failed_stamp_is_dropped_until_validate_passes(tmp_path, monkeypatch):
    import services.schedule_decision_stamp as schedule_stamp
    import services.validate_approvals as ledger
    from services.conversion_contract import approved_mapping_ddl_fingerprint
    from services.decision_kernel import build_artifact_from_mappings

    monkeypatch.setattr(ledger, "_collection", lambda: None)
    monkeypatch.setattr(ledger, "_path", lambda: tmp_path / "approvals.json")
    monkeypatch.setattr(schedule_stamp, "_engines", lambda _: ("postgresql", "postgresql"))
    maps = [{"source": "id", "target": "id", "source_type": "INTEGER",
             "target_type": "BIGINT"}]
    stamp = "e" * 64
    proof = {
        "decision_artifact_hash": stamp,
        "decision_artifact": build_artifact_from_mappings(maps, dest_db="postgresql").to_dict(),
        "ddl_identity": {
            "ddl_identity_hash": approved_mapping_ddl_fingerprint(maps, dest_db="postgresql"),
        },
    }
    binding = ledger.binding_of({"table": "orders", "connector_id": "dest"})
    payload = {
        "mappings": maps, "dest_connector_id": "dest", "dest_table": "orders",
        "approved_decision_artifact_hash": stamp,
    }
    ledger.record_validate({"passed": False, "proof_bundle": proof}, workspace_id="", binding=binding)
    refused = dict(payload)
    assert schedule_stamp.drop_unrecorded_stamp(refused)
    assert "approved_decision_artifact_hash" not in refused

    ledger.record_validate({"passed": True, "proof_bundle": proof}, workspace_id="", binding=binding)
    accepted = dict(payload)
    assert schedule_stamp.drop_unrecorded_stamp(accepted) is None
    assert accepted["approved_decision_artifact_hash"] == stamp


@pytest.mark.parametrize("change", [
    {"transform": "lower"}, {"code_crosswalk": {"a": "b"}}, {"source_type": "TEXT"},
])
def test_schedule_cannot_restamp_changed_mapping_or_legacy_record(monkeypatch, change):
    import services.validate_approvals as ledger
    from services.conversion_contract import approved_mapping_ddl_fingerprint
    from services.decision_kernel import build_artifact_from_mappings

    maps = [{"source": "id", "target": "id", "source_type": "INTEGER",
             "target_type": "BIGINT", "transform": "upper"}]
    artifact = build_artifact_from_mappings(maps, dest_db="postgresql").to_dict()
    row = {
        "passed": True,
        "ddl_identity_hash": approved_mapping_ddl_fingerprint(maps, dest_db="postgresql"),
        "binding": ledger.binding_of({"table": "orders", "connector_id": "dest"}),
        **{key: artifact[key] for key in ("mapping_value_hash", "source_columns", "sync_mode", "error_policy")},
    }
    monkeypatch.setattr(ledger, "approvals", lambda **_: [row])
    schedule = {"mappings": maps, "dest_connector_id": "dest", "dest_table": "orders",
                "approved_decision_artifact_hash": artifact["content_hash"]}
    assert ledger.schedule_stamp_verified(schedule, dest_db="postgresql")
    assert not ledger.schedule_stamp_verified(
        {**schedule, "mappings": [{**maps[0], **change}]}, dest_db="postgresql",
    )
    row.pop("mapping_value_hash")
    assert not ledger.schedule_stamp_verified(schedule, dest_db="postgresql")


def test_schedule_alignment_preserves_validated_source_fingerprint(monkeypatch):
    import services.schedule_decision_stamp as schedule_stamp
    import services.validate_approvals as ledger
    from services.decision_kernel import build_artifact_from_mappings, enforce_decision_artifact

    maps = [{"source": "id", "target": "id", "source_type": "INTEGER",
             "target_type": "BIGINT"}]
    art = build_artifact_from_mappings(
        maps, dest_db="postgresql", source_db="postgresql",
        source_fingerprint="validated-source", route_id="validate:postgresql",
    )
    artifact = art.to_dict()
    row = {
        "passed": True, "ddl_identity_hash": art.ddl.ddl_identity_hash,
        "binding": ledger.binding_of({"table": "orders", "connector_id": "dest"}),
        **{key: artifact[key] for key in ("mapping_value_hash", "source_columns", "sync_mode", "error_policy")},
    }
    monkeypatch.setattr(ledger, "approvals", lambda **_: [row])
    monkeypatch.setattr(schedule_stamp, "_engines", lambda _: ("postgresql", "postgresql"))
    schedule = {
        "mappings": maps, "dest_connector_id": "dest", "dest_table": "orders",
        "approved_decision_artifact_hash": art.content_hash,
    }
    schedule_stamp.align_schedule_decision_hash(schedule)
    assert schedule["approved_decision_artifact_hash"] == art.content_hash
    valid_error, valid_art = enforce_decision_artifact(
        mappings=maps, dest_db="postgresql", source_db="postgresql",
        approved_content_hash=schedule["approved_decision_artifact_hash"],
        source_fingerprint="validated-source", dest_fingerprint="live-dest",
        destination_table_exists=True, dest_column_names=["id"], source_column_names=["id"],
        live_column_types={"id": "bigint"},
    )
    assert valid_error is None and valid_art is not None
    error, accepted = enforce_decision_artifact(
        mappings=maps, dest_db="postgresql", source_db="postgresql",
        approved_content_hash=schedule["approved_decision_artifact_hash"],
        source_fingerprint="changed-source", dest_fingerprint="live-dest",
        destination_table_exists=True, dest_column_names=["id"], source_column_names=["id"],
        live_column_types={"id": "bigint"},
    )
    assert error and accepted is None


def _schedule_body(source, destination, maps, name, decision="", ddl=""):
    return {"name": name, "interval": "daily", "enabled": False,
            "source_connector_id": source["connector_id"], "source_table": source["table"],
            "dest_connector_id": destination["connector_id"], "dest_table": destination["table"],
            "sync_mode": "full_refresh_append", "mappings": maps,
            "approved_decision_artifact_hash": decision, "approved_ddl_identity_hash": ddl}


def test_p3_a_schedule_keeps_only_a_stamp_a_real_validate_gave_these_rows(client):
    from services.decision_kernel import build_artifact_from_mappings

    token = uuid.uuid4().hex[:8]
    s1, s2, schema, source, destination, maps = _world(token)
    try:
        # A self-computed hash for rows nobody validated is not an approval.
        evil = [dict(maps[0]), {**maps[1], "target": "v_evil"}]
        forged = build_artifact_from_mappings(
            evil, dest_db="postgresql", source_db="postgresql", source_fingerprint="", dest_fingerprint="",
            sync_mode="full_refresh_append", route_id="validate:postgresql", tenant_id="anonymous",
            artifact_id="da_inline", created_at="1970-01-01T00:00:00+00:00").content_hash
        r = client.post("/api/v1/schedules/", json=_schedule_body(source, destination, evil, f"w1sec-f-{token}", forged))
        assert r.status_code == 201, r.text[:300]
        assert r.json()["approved_decision_artifact_hash"] == ""
        assert any("not saved" in w for w in r.json().get("warnings") or []), r.json().get("warnings")
        # A Validate's own stamp on the rows it approved is kept.
        _plan_id, pf = _validate(client, source, destination, maps)
        proof = pf.get("proof_bundle") or {}
        decision = proof.get("decision_artifact_hash") or proof["decision_artifact"]["content_hash"]
        ddl = (proof.get("ddl_identity") or {}).get("ddl_identity_hash", "")
        rows = pf.get("mappings") or maps
        r = client.post("/api/v1/schedules/", json=_schedule_body(source, destination, rows, f"w1sec-v-{token}",
                                                                 decision, ddl))
        assert r.status_code == 201, r.text[:300]
        assert r.json()["approved_decision_artifact_hash"], r.json().get("warnings")
        sid = r.json()["id"]
        # Editing the rows does not carry the approval onto rows Validate never saw.
        p = client.patch(f"/api/v1/schedules/{sid}", json={"mappings": evil})
        assert p.status_code == 200, p.text[:300]
        assert p.json()["approved_decision_artifact_hash"] == "", p.json()
        # Nor does sending Validate's stamp for other rows.
        r = client.post("/api/v1/schedules/", json=_schedule_body(source, destination, evil, f"w1sec-x-{token}",
                                                                 decision, ddl))
        assert r.status_code == 201 and r.json()["approved_decision_artifact_hash"] == "", r.text[:300]
    finally:
        _drop(s1, s2, schema)
