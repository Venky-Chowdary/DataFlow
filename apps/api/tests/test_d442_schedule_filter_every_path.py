"""DW-D442 — a schedule keeps and applies the planned row filter on every path.

REST create/edit, every run kind, GitOps export/import, the Pilot's
create_schedule and the Schedules-page plan all carry the same canonical
filter; a route that cannot apply it is refused at save, at run and at Execute;
a row stored before schedules kept filters is flagged for its owner.
"""

from __future__ import annotations

import os
import sqlite3
import uuid
from concurrent.futures import Future

import pytest

from tests.test_mx324_parked_schedule_releases_claim import _isolate

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

_COLUMNS = ("id", "name", "city", "updated_at")
_NE7 = {"column": "id", "op": "ne", "value": 7}
_NE8 = {"column": "id", "op": "ne", "value": 8}
_COMPOUND = {
    "and": [
        {"column": "city", "op": "is_not_null"},
        {"or": [
            {"column": "name", "op": "regex", "value": "^n[0-9]+$"},
            {"column": "id", "op": "in", "value": [1, 2, 3]},
        ]},
        {"column": "id", "op": "not_in", "value": [4, 5]},
    ]
}


def _world(tmp_path, monkeypatch, rows: int = 30):
    _isolate(tmp_path, monkeypatch)
    from services.connector_store import create_connector
    from services.million_row_proof import ensure_memory_job_store_if_mongo_down

    ensure_memory_job_store_if_mongo_down()
    src_db, dst_db = tmp_path / "src.sqlite", tmp_path / "dst.sqlite"
    with sqlite3.connect(src_db) as c:
        c.execute(
            'CREATE TABLE "p0_src" (id INTEGER PRIMARY KEY, name TEXT, city TEXT, updated_at TEXT)'
        )
        c.executemany(
            'INSERT INTO "p0_src" VALUES (?,?,?,?)',
            [(i, f"n{i}", f"c{i}", f"2026-01-{(i % 28) + 1:02d}T00:00:00") for i in range(1, rows + 1)],
        )
    src = create_connector({"name": "P0 S", "type": "sqlite", "role": "source",
                            "connection_string": f"sqlite:///{src_db}", "workspace_id": ""})
    dst = create_connector({"name": "P0 D", "type": "sqlite", "role": "destination",
                            "connection_string": f"sqlite:///{dst_db}", "workspace_id": ""})
    return src, dst, dst_db


def _client():
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from services.api_errors import ApiError, api_error_handler
    from src.routers.schedules_router import router

    app = FastAPI()
    app.add_exception_handler(ApiError, api_error_handler)
    app.include_router(router)
    return TestClient(app)


def _mappings():
    return [{"source": c, "target": c, "confidence": 1.0, "target_type": "TEXT",
             "assignment_strategy": "identity_passthrough"} for c in _COLUMNS]


def _body(src, dst, dest_table, **extra):
    return {
        "name": f"p0 {dest_table} {uuid.uuid4().hex[:6]}", "source_connector_id": src.id,
        "source_table": "p0_src", "dest_connector_id": dst.id,
        "dest_table": dest_table, "interval": "daily",
        "sync_mode": "full_refresh_overwrite", "primary_key": "id", "enabled": True,
        "mappings": _mappings(), **extra,
    }


def _captured(monkeypatch, sid: str, attempt: int = 0):
    """(job_id, TransferRequest) the real dispatch path (manual run / cadence / retry) submits."""
    import services.schedule_runner as runner

    seen: dict = {}

    def fake_run(job_id, request, **_kw):
        seen["job_id"], seen["request"] = job_id, request
        fut: Future = Future()
        fut.set_result(None)
        return fut

    monkeypatch.setattr("src.transfer.background.run_transfer_async", fake_run)
    assert runner._dispatch_transfer(sid, attempt, allow_paused=True), "dispatch refused"
    return seen["job_id"], seen["request"]


def _captured_request(monkeypatch, sid: str, attempt: int = 0):
    return _captured(monkeypatch, sid, attempt)[1]


def _retry_path_request(sid: str):
    """What _dispatch_transfer(attempt>0) builds: the same build_schedule_request call."""
    import services.schedule_runner as runner
    from services.schedule_store import get_schedule

    sched = get_schedule(sid)
    src = runner._resolve_connector_for_schedule(sched.source_connector_id, sched)
    dst = runner._resolve_connector_for_schedule(sched.dest_connector_id, sched)
    return runner.build_schedule_request(sched, src, dst, triggered_by="schedule:retry")


def _run_dispatched(monkeypatch, sid: str):
    """Dispatch the schedule, then execute the submitted request under its own job id."""
    from src.transfer.engine import UniversalTransferEngine

    job_id, request = _captured(monkeypatch, sid)
    return request, UniversalTransferEngine().execute_tracked(request, job_id)


def _dest_ids(dst_db, table: str) -> list[int]:
    with sqlite3.connect(dst_db) as c:
        return sorted(int(r[0]) for r in c.execute(f'SELECT id FROM "{table}"'))


# ── AC-1 + AC-2 (REST): compound filter stored, returned, ridden by every run kind ──


def test_rest_compound_filter_is_stored_returned_and_ridden_by_manual_and_retry(tmp_path, monkeypatch):
    src, dst, _ = _world(tmp_path, monkeypatch)
    client = _client()
    created = client.post("/schedules/", json=_body(src, dst, "t_cmp", source_filter=_COMPOUND))
    assert created.status_code == 201, created.text
    sid = created.json()["id"]
    stored = created.json()["source_filter"]
    assert stored and stored.get("and"), stored
    assert client.get(f"/schedules/{sid}").json()["source_filter"] == stored
    assert _captured_request(monkeypatch, sid).source_filter == stored  # manual / cadence
    assert _retry_path_request(sid).source_filter == stored  # retry attempt


# ── AC-2 + AC-4 + PATCH edge: a real SQLite→SQLite run through the dispatch path ──


def test_sqlite_scheduled_run_writes_only_filtered_rows_and_patch_moves_next_run(tmp_path, monkeypatch):
    src, dst, dst_db = _world(tmp_path, monkeypatch)
    client = _client()
    created = client.post("/schedules/", json=_body(src, dst, "t_run", source_filter=_NE7))
    assert created.status_code == 201, created.text
    sid = created.json()["id"]

    request, result = _run_dispatched(monkeypatch, sid)
    assert request.source_filter == _NE7
    assert result.success, result.error
    ids = _dest_ids(dst_db, "t_run")
    assert len(ids) == 29 and 7 not in ids, ids
    summary = result.destination_summary or {}
    assert summary.get("rows_source_filtered") == 1, summary
    # AC-4: the proof's expected population is the filtered source (29), not 30.
    assert result.records_transferred == 29, result.records_transferred
    print("D442 summary:", {k: summary.get(k) for k in (
        "source_row_count", "rows_source_filtered", "rows_removed_on_read",
        "dest_count", "verification_status", "reconciliation_status")})

    patched = client.patch(f"/schedules/{sid}", json={"source_filter": _NE8})
    assert patched.status_code == 200, patched.text
    request2, result2 = _run_dispatched(monkeypatch, sid)
    assert request2.source_filter == _NE8
    assert result2.success, result2.error
    ids2 = _dest_ids(dst_db, "t_run")
    assert 8 not in ids2 and 7 in ids2 and len(ids2) == 29, ids2


# ── Edge: incremental schedule applies the filter inside the cursor window ──


def test_incremental_schedule_run_applies_filter(tmp_path, monkeypatch):
    src, dst, dst_db = _world(tmp_path, monkeypatch)
    client = _client()
    created = client.post("/schedules/", json=_body(
        src, dst, "t_inc", source_filter=_NE7, sync_mode="incremental_append",
        cursor_column="updated_at", cursor_semantics="insert_only",
    ))
    assert created.status_code == 201, created.text
    request, result = _run_dispatched(monkeypatch, created.json()["id"])
    assert request.source_filter == _NE7
    assert result.success, result.error
    assert 7 not in _dest_ids(dst_db, "t_inc")


# ── AC-3: every schedule type that cannot apply a filter refuses at save, naming it ──


@pytest.mark.parametrize("mode", ["cdc", "cdc_incremental", "full_refresh_mirror", "scd2"])
def test_unfilterable_sync_mode_with_filter_is_refused_422_at_save(tmp_path, monkeypatch, mode):
    src, dst, _ = _world(tmp_path, monkeypatch)
    from services.schedule_store import list_schedules

    before = len(list_schedules())
    res = _client().post("/schedules/", json=_body(src, dst, f"t_{mode}", sync_mode=mode,
                                                   source_filter=_NE7))
    assert res.status_code == 422, f"{mode}: {res.status_code} {res.text[:400]}"
    assert "SOURCE_FILTER_UNSUPPORTED_SYNC_MODE" in res.text and "source_filter" in res.text
    assert len(list_schedules()) == before


def test_a_per_stream_history_mode_refuses_the_filter_at_save(tmp_path, monkeypatch):
    src, dst, _ = _world(tmp_path, monkeypatch)
    contracts = [{"name": "p0_src", "selected": True, "sync_mode": "scd2"}]
    res = _client().post("/schedules/", json=_body(
        src, dst, "t_stream", sync_mode="upsert", stream_contracts=contracts, source_filter=_NE7))
    assert res.status_code == 422, res.text[:400]
    assert "scd2" in res.text


def test_patching_a_filtered_schedule_onto_mirror_is_refused(tmp_path, monkeypatch):
    src, dst, _ = _world(tmp_path, monkeypatch)
    client = _client()
    sid = client.post("/schedules/", json=_body(src, dst, "t_mv", source_filter=_NE7)).json()["id"]
    res = client.patch(f"/schedules/{sid}", json={"sync_mode": "full_refresh_mirror"})
    assert res.status_code == 422, res.text[:400]
    assert client.get(f"/schedules/{sid}").json()["sync_mode"] != "full_refresh_mirror"


def test_an_edit_that_leaves_the_route_alone_does_not_re_judge_it():
    from services.source_filter_gate import assert_schedule_source_filter

    row = {"source_filter": _NE7, "stream_contracts": []}
    assert_schedule_source_filter(row, "full_refresh_mirror", check_route=False)
    assert row["source_filter"] == _NE7


@pytest.mark.parametrize("mode", ["cdc", "full_refresh_mirror", "scd2"])
def test_a_stored_row_whose_route_cannot_filter_refuses_its_run(mode):
    from types import SimpleNamespace

    from services.schedule_runner import _scheduled_source_filter

    legacy = SimpleNamespace(source_filter=_NE7, sync_mode=mode, stream_contracts=[])
    with pytest.raises(ValueError, match="source_filter is not applied"):
        _scheduled_source_filter(legacy)


def test_execute_refuses_a_filter_on_a_cdc_run():
    """R8: Execute refuses what the schedule save refuses — CDC never reads source_filter."""
    from services.source_filter_gate import source_filter_gate, source_filter_refusal

    assert "cdc route" in source_filter_refusal(_NE7, "cdc_incremental")
    assert source_filter_gate(_NE7, "cdc")["status"] == "block"
    assert source_filter_refusal({}, "cdc") == ""
    assert source_filter_refusal(_NE7, "upsert") == ""


# ── Row-rule spellings the schedule body does not read are refused, never dropped ──


@pytest.mark.parametrize("extra", [
    {"data_rules": {"source_filter": _NE7}},
    {"row_filter": _NE7},
])
def test_unread_row_rule_keys_are_refused_not_dropped(tmp_path, monkeypatch, extra):
    src, dst, _ = _world(tmp_path, monkeypatch)
    client = _client()
    res = client.post("/schedules/", json=_body(src, dst, "t_ui", **extra))
    assert res.status_code == 422, res.text[:400]
    assert "source_filter" in res.text
    sid = client.post("/schedules/", json=_body(src, dst, "t_ui2")).json()["id"]
    assert client.patch(f"/schedules/{sid}", json=extra).status_code == 422


# ── Pilot create_schedule stores the filter its plan adopted ──


def _cleared_plan(**over):
    plan = {
        "source": {"connector_id": "s1", "connector_name": "S", "table": "p0_src", "kind": "table"},
        "destination": {"connector_id": "d1", "connector_name": "D", "table": "t_pilot",
                        "type": "sqlite"},
        "sync_mode": "full_refresh_overwrite",
        "engine_mappings": _mappings(),
        "preflight": {"run_id": "pf_d442", "passed": True, "blockers": [],
                      "proof_bundle": {"transfer_decision": {"decision": "approve"}}},
    }
    plan.update(over)
    return plan


def _stage_pilot(tmp_path, monkeypatch, plan, **kwargs):
    _isolate(tmp_path, monkeypatch)
    import src.ai.copilot.schedule_tools as tools
    from src.ai.copilot.query_tools import _tool_result

    monkeypatch.setattr(
        tools, "plan_transfer", lambda **_kw: _tool_result("plan_transfer", success=True, output=plan))
    return tools.create_schedule(source_connector_id="s1", source_table="p0_src",
                                 dest_connector_id="d1", dest_table="t_pilot",
                                 cadence="daily", **kwargs)


def test_pilot_create_schedule_stages_the_planned_filter(tmp_path, monkeypatch):
    out = _stage_pilot(tmp_path, monkeypatch, _cleared_plan(source_filter=_NE7), source_filter=_NE7)
    assert out.success, out.error
    from src.ai.copilot.ack_ledger import get_ack_ledger

    payload, _why = get_ack_ledger().get_pending_payload(out.output["ack_id"])
    assert payload["source_filter"] == _NE7
    assert out.output["preview"]["source_filter"] == _NE7


def test_pilot_create_schedule_refuses_a_filter_the_plan_lost(tmp_path, monkeypatch):
    out = _stage_pilot(tmp_path, monkeypatch, _cleared_plan(), source_filter=_NE7)
    assert not out.success
    assert "row filter did not reach the plan" in out.error


def test_schedules_page_plan_judges_the_filtered_route(monkeypatch):
    from services import schedule_planning
    from src.ai.copilot import transfer_tools
    from src.ai.copilot.query_tools import _tool_result

    seen: dict = {}

    def fake_plan(**kw):
        seen.update(kw)
        return _tool_result("plan_transfer", success=False, error="stop here")

    monkeypatch.setattr(transfer_tools, "plan_transfer", fake_plan)
    with pytest.raises(schedule_planning.SchedulePlanRefused):
        schedule_planning.plan_schedule_route({"source_table": "p0_src", "source_filter": _NE7})
    assert seen["source_filter"] == _NE7


# ── GitOps export / import must round-trip the filter ──


def test_gitops_export_import_round_trips_source_filter(tmp_path, monkeypatch):
    src, dst, _ = _world(tmp_path, monkeypatch)
    client = _client()
    created = client.post("/schedules/", json=_body(src, dst, "t_git", source_filter=_NE7))
    assert created.status_code == 201, created.text
    exported = client.get(f"/schedules/{created.json()['id']}/export?format=json")
    assert exported.status_code == 200, exported.text
    spec = exported.json()["spec"]
    assert spec.get("source_filter") == _NE7, sorted(spec)


def test_gitops_reimport_as_new_pipeline_keeps_the_filter(tmp_path, monkeypatch):
    src, dst, _ = _world(tmp_path, monkeypatch)
    client = _client()
    created = client.post("/schedules/", json=_body(src, dst, "t_git2", source_filter=_NE7))
    artifact = client.get(f"/schedules/{created.json()['id']}/export?format=json").json()
    spec = dict(artifact["spec"])
    spec.pop("id", None)
    spec["name"] = spec["name"] + " copy"
    spec["dest_table"] = "t_git2_copy"
    imported = client.post("/schedules/import", json={**artifact, "spec": spec,
                                                      "metadata": {"name": spec["name"]}})
    assert imported.status_code == 201, imported.text[:400]
    assert imported.json()["source_filter"] == _NE7, "re-applied pipeline lost its filter"


def test_every_schedule_field_has_a_gitops_classification():
    """A new field must be exported, or named runtime / observed / a human decision.

    Export is an allowlist, so an unclassified field silently vanished from every
    manifest round trip (source_filter, dedupe_key and the recipe binding did).
    """
    import dataclasses

    from services import gitops_manifest as gm
    from services.schedule_store import PipelineSchedule

    classified = (gm._SCHEDULE_DECLARATIVE_KEYS | gm._SCHEDULE_RUNTIME_KEYS
                  | gm._SCHEDULE_OBSERVED_KEYS | gm._SCHEDULE_DECISION_KEYS)
    fields = {f.name for f in dataclasses.fields(PipelineSchedule)}
    assert not fields - classified, sorted(fields - classified)
    assert not gm._SCHEDULE_DECLARATIVE_KEYS & gm._SCHEDULE_DECISION_KEYS


def test_gitops_export_keeps_dedupe_policy_and_leaves_out_sign_offs():
    from services.gitops_manifest import apply_schedule_spec, schedule_spec

    row = {"dedupe_key": "id", "in_file_dedupe": "keep_last", "duplicate_policy": "upsert",
           "source_filter": _NE7, "compliance_acknowledged": True, "version": 9}
    spec = schedule_spec(row)
    assert {k: spec[k] for k in ("dedupe_key", "in_file_dedupe", "duplicate_policy",
                                 "source_filter")} == {k: row[k] for k in (
        "dedupe_key", "in_file_dedupe", "duplicate_policy", "source_filter")}
    assert "compliance_acknowledged" not in spec and "version" not in spec
    # A sign-off the manifest author wrote in so many words is applied, not stripped.
    assert apply_schedule_spec({"compliance_acknowledged": True})["compliance_acknowledged"] is True
    assert "version" not in apply_schedule_spec({"version": 3})


# ── Rows stored before schedules kept a filter are flagged for their owner ──


def _seed_pre_d442_row(tmp_path, sid: str) -> None:
    """Rewrite one stored row as code before b91c52421 wrote it: no filter field."""
    import json

    path = tmp_path / "schedules.json"
    doc = json.loads(path.read_text(encoding="utf-8"))
    for row in doc["schedules"]:
        if row["id"] == sid:
            row.pop("source_filter", None)
            row.pop("source_filter_review", None)
    path.write_text(json.dumps(doc), encoding="utf-8")


def test_a_row_stored_before_filters_were_kept_is_flagged_and_stays_flagged(
    tmp_path, monkeypatch
):
    src, dst, _ = _world(tmp_path, monkeypatch)
    client = _client()
    sid = client.post("/schedules/", json=_body(src, dst, "t_old")).json()["id"]
    fresh = client.get(f"/schedules/{sid}").json()
    assert fresh["source_filter_review"] == "" and fresh["source_filter_notice"] == ""

    _seed_pre_d442_row(tmp_path, sid)
    flagged = client.get(f"/schedules/{sid}").json()
    assert flagged["source_filter_review"] == "required"
    assert "saved before schedules kept their row filter" in flagged["source_filter_notice"]
    # An unrelated edit rewrites the row; the marker must survive it.
    assert client.patch(f"/schedules/{sid}", json={"interval": "hourly"}).status_code == 200
    assert client.get(f"/schedules/{sid}").json()["source_filter_review"] == "required"
    listed = [r for r in client.get("/schedules/").json() if r["id"] == sid]
    assert listed and listed[0]["source_filter_review"] == "required"


@pytest.mark.parametrize("stated", [{}, _NE7])
def test_stating_a_filter_clears_the_legacy_notice(tmp_path, monkeypatch, stated):
    src, dst, _ = _world(tmp_path, monkeypatch)
    client = _client()
    sid = client.post("/schedules/", json=_body(src, dst, "t_old2")).json()["id"]
    _seed_pre_d442_row(tmp_path, sid)
    res = client.patch(f"/schedules/{sid}", json={"source_filter": stated})
    assert res.status_code == 200, res.text[:400]
    after = client.get(f"/schedules/{sid}").json()
    assert after["source_filter_review"] == "" and after["source_filter_notice"] == ""
    assert after["source_filter"] == stated
