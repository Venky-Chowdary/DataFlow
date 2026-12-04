"""DW-D442 delta review (round 3) of c628437d9.

The reviewer's probes, kept as regression tests:

* HIGH 1 — Studio replay validated with the schedule's row filter, then
  executed through ``/transfer/run`` without one; the approval did not bind the
  filter, so an unfiltered Execute ran on a filtered stamp.
* HIGH 2 — the destination audit evaluated the filter on a column the mapping
  transforms (``upper(city)``) and failed a correct run.
* MED 1 — a violating row this run wrote on a keyed / append mode was "not
  attributed" and the run stayed green over "An earlier run copied them".
* MED 2 — a filter column spelled in another case was saved raw and failed
  every run; the Pilot staged the raw spelling.
* LOWs — identity timestamps compare by value; a ladder that returned early
  says the audit did not run.
"""

from __future__ import annotations

import sqlite3

import pytest

from tests.test_d442_review_round2 import ID_NE_7, _body, _client, _ids, _run_doc, _world

# fidelity_campaign is written by the post-run fidelity observer in the
# background; it can land between the snapshot and the PATCH.
_VOLATILE = {"version", "updated_at", "next_run_at", "next_run_reason", "policy_history", "fidelity_campaign"}


def _stored(sid):
    from services import schedule_store as store

    d = store.get_schedule(sid).to_dict()
    return {k: v for k, v in d.items() if k not in _VOLATILE}


def _diff(a, b):
    return {k: (a.get(k), b.get(k)) for k in set(a) | set(b) if a.get(k) != b.get(k)}


def _stamp(sid):
    from services import schedule_store as store
    from services.schedule_decision_stamp import replay_decision_hashes

    rows = store._load_all()
    for i, s in enumerate(rows):
        if s.id == sid:
            h = sorted(replay_decision_hashes(s.to_dict()))[0]
            rows[i] = store.PipelineSchedule.from_dict({**s.to_dict(), "approved_decision_artifact_hash": h})
    store._save_all(rows)


_ECHO_CASES = {
    "overwrite_filtered": dict(source_filter=ID_NE_7),
    "cron": dict(interval="cron", cron="*/5 * * * *"),
    "rolling": dict(interval="every_15m"),
    "upsert_filtered_described": dict(sync_mode="upsert", source_filter=ID_NE_7, description="d"),
}


# ------------------------------------------------- echo loops (old HIGH 1, all 64 green)


@pytest.mark.parametrize("case", sorted(_ECHO_CASES))
@pytest.mark.parametrize("shape", ["detail_patch", "detail_put", "list_patch", "export_patch"])
@pytest.mark.parametrize("after_run", [False, True])
@pytest.mark.parametrize("stamped", [False, True])
def test_echo_changes_only_what_was_edited(tmp_path, monkeypatch, case, shape, after_run, stamped):
    src, dst, _ = _world(tmp_path, monkeypatch)
    client = _client()
    resp = client.post("/schedules/", json=_body(src, dst, "e", **_ECHO_CASES[case]))
    assert resp.status_code == 201, resp.text
    sid = resp.json()["id"]
    if stamped:
        _stamp(sid)
    if after_run:
        _run_doc(sid)
    if shape.startswith("detail"):
        body = client.get(f"/schedules/{sid}").json()
    elif shape == "list_patch":
        body = next(r for r in client.get("/schedules/").json() if r["id"] == sid)
    else:
        from services import schedule_store as store
        from services.gitops_manifest import schedule_spec

        body = schedule_spec(store.get_schedule(sid))
    before = _stored(sid)
    body["name"] = "edited"
    call = client.put if shape.endswith("put") else client.patch
    out = call(f"/schedules/{sid}", json=body)
    assert out.status_code == 200, out.text[:800]
    d = _diff(before, _stored(sid))
    d.pop("name", None)
    assert d == {}, d


# ------------------------------------------------- LOW: identity timestamps by value


def _reformat(ts: str, how: str) -> str:
    from datetime import datetime, timezone

    parsed = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    if how == "ms_z":  # what JavaScript's Date.toISOString() produces
        return parsed.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    if how == "z":
        return parsed.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    return parsed.astimezone(timezone.utc).isoformat()  # "+00:00"


@pytest.mark.parametrize("how", ["ms_z", "z", "offset"])
def test_identity_echo_with_reformatted_timestamp(tmp_path, monkeypatch, how):
    src, dst, _ = _world(tmp_path, monkeypatch)
    client = _client()
    sid = client.post("/schedules/", json=_body(src, dst, "ts")).json()["id"]
    body = client.get(f"/schedules/{sid}").json()
    body["created_at"] = _reformat(body["created_at"], how)
    body["name"] = "renamed"
    out = client.patch(f"/schedules/{sid}", json=body)
    assert out.status_code == 200, out.text[:300]
    assert out.json()["name"] == "renamed"


def test_identity_echo_with_a_different_instant_is_still_refused(tmp_path, monkeypatch):
    src, dst, _ = _world(tmp_path, monkeypatch)
    client = _client()
    sid = client.post("/schedules/", json=_body(src, dst, "ts2")).json()["id"]
    body = client.get(f"/schedules/{sid}").json()
    body["created_at"] = "2001-01-01T00:00:00Z"
    out = client.patch(f"/schedules/{sid}", json=body)
    assert out.status_code == 422 and "created_at" in out.text


# ------------------------------------------------- MED 1: attribution


def _ids_if_any(dst_db, table: str) -> set[int]:
    try:
        return _ids(dst_db, table)
    except sqlite3.OperationalError:
        return set()


def _declare_not_apply(monkeypatch):
    """The original defect: the run's proof names ``id ne 7``; the read never applied it."""
    import src.transfer.engine as engine_mod

    real = engine_mod.stamp_run_proof_context

    def _fake(dest_summary, request):
        real(dest_summary, request)
        if isinstance(dest_summary, dict):
            dest_summary["source_filter"] = dict(ID_NE_7)

    monkeypatch.setattr(engine_mod, "stamp_run_proof_context", _fake)


@pytest.mark.parametrize("mode", ["upsert", "full_refresh_append"])
def test_keyed_or_append_run_that_writes_a_violator_is_not_green(tmp_path, monkeypatch, mode):
    src, dst, dst_db = _world(tmp_path, monkeypatch)
    _declare_not_apply(monkeypatch)
    sid = _client().post("/schedules/", json=_body(src, dst, "kv", sync_mode=mode)).json()["id"]
    doc = _run_doc(sid)
    assert doc.get("status") != "completed", "this run wrote id 7 outside its filter and is green"
    audit = (doc.get("reconciliation") or {}).get("source_filter_audit") or {}
    assert audit.get("written_by_this_run") == 1, audit
    assert audit.get("sample_keys_written_by_this_run") == [{"id": 7}] or \
        [str(k["id"]) for k in audit["sample_keys_written_by_this_run"]] == ["7"]
    # The failed run's own new table is not left behind as if it were a copy.
    assert 7 not in _ids_if_any(dst_db, "kv")


@pytest.mark.parametrize("mode", ["upsert", "incremental_upsert"])
def test_second_keyed_run_that_writes_a_violator_is_not_green(tmp_path, monkeypatch, mode):
    src, dst, dst_db = _world(tmp_path, monkeypatch)
    extra = {"cursor_column": "id", "cursor_semantics": "monotonic_sequence"} if mode.startswith("incremental") else {}
    resp = _client().post("/schedules/", json=_body(src, dst, "kv2", sync_mode=mode, source_filter=ID_NE_7, **extra))
    assert resp.status_code == 201, resp.text
    sid = resp.json()["id"]
    first = _run_doc(sid)
    assert first.get("status") == "completed", first.get("error")
    assert 7 not in _ids(dst_db, "kv2")
    from services import schedule_store as store

    rows = store._load_all()
    for i, s in enumerate(rows):
        if s.id == sid:
            rows[i] = store.PipelineSchedule.from_dict({**s.to_dict(), "source_filter": {}})
    store._save_all(rows)
    _declare_not_apply(monkeypatch)
    doc = _run_doc(sid)
    if 7 in _ids(dst_db, "kv2"):
        assert doc.get("status") != "completed", "this run wrote id 7 outside its filter and is green"
        audit = (doc.get("reconciliation") or {}).get("source_filter_audit") or {}
        assert audit.get("written_by_this_run") == 1, audit


def test_an_unattributed_violator_is_not_blamed_on_an_earlier_run():
    from services.filter_destination_audit import attach, measure

    audit = measure([{"id": 7}, {"id": 8}], source_filter=ID_NE_7, mappings=[], target_cols=["id"],
                    key_cols=["id"], overwrite=False, written=None)
    assert audit["not_attributed"] == 1 and audit["already_at_destination"] == 0
    out = attach({"passed": True, "message": "Row fidelity verified"}, audit, filter_text="id ne 7")
    message = out["message"]
    assert "could not be attributed to this run or an earlier run" in message
    assert "An earlier run copied them" not in message
    assert out["passed"] is True


def test_a_pre_existing_violator_is_attributed_to_an_earlier_run():
    from services.filter_destination_audit import attach, measure

    audit = measure([{"id": 7}, {"id": 8}], source_filter=ID_NE_7, mappings=[], target_cols=["id"],
                    key_cols=["id"], overwrite=False, written=lambda row: False)
    out = attach({"passed": True, "message": "ok"}, audit, filter_text="id ne 7")
    assert "An earlier run copied them" in out["message"] and out["passed"] is True


# ------------------------------------------------- HIGH 2: transformed filter columns


def test_transformed_filter_column_does_not_fail_a_correct_overwrite(tmp_path, monkeypatch):
    """Filter on city, mapping upper-cases city: dest holds 'C1'.. while the filter says 'c1'."""
    src, dst, dst_db = _world(tmp_path, monkeypatch)
    from tests.test_d422_schedule_save_enforces_plan_blockers import _assigned

    maps = _assigned()
    for m in maps:
        if m["source"] == "city":
            m["transform"] = "upper"
            m["transform_override"] = True
    spec = {"column": "city", "op": "in", "value": ["c1", "c2", "c3"]}
    resp = _client().post("/schedules/", json=_body(src, dst, "tx", mappings=maps, source_filter=spec))
    assert resp.status_code == 201, resp.text
    doc = _run_doc(resp.json()["id"])
    with sqlite3.connect(dst_db) as c:
        cities = sorted(r[0] for r in c.execute('SELECT city FROM "tx"'))
    assert cities == ["C1", "C2", "C3"]
    assert doc.get("status") == "completed", doc.get("error")
    audit = (doc.get("reconciliation") or {}).get("source_filter_audit") or {}
    assert audit.get("measured") is False and audit.get("reason") == "filter_column_rewritten", audit
    assert audit.get("rewritten_columns") == ["city"]


@pytest.mark.parametrize("rewrite", [
    {"transform": "upper"},
    {"transform_recipe": {"ops": [{"op": "trim"}]}},
    {"target_type": "INTEGER", "source_type": "TEXT"},
    {"locale": "de-DE"},
])
def test_measure_does_not_judge_a_rewritten_filter_column(rewrite):
    from services.filter_destination_audit import measure

    mappings = [{"source": "id", "target": "id"}, {"source": "city", "target": "city", **rewrite}]
    out = measure([{"id": 1, "city": "C1"}], source_filter={"column": "city", "op": "eq", "value": "c1"},
                  mappings=mappings, target_cols=["id", "city"], key_cols=["id"], overwrite=True)
    assert out == {"measured": False, "reason": "filter_column_rewritten", "rewritten_columns": ["city"]}


def test_measure_still_judges_a_plain_copy_beside_a_rewritten_column():
    from services.filter_destination_audit import measure

    mappings = [{"source": "id", "target": "id"}, {"source": "city", "target": "city", "transform": "upper"}]
    out = measure([{"id": 7, "city": "C7"}], source_filter=ID_NE_7, mappings=mappings,
                  target_cols=["id", "city"], key_cols=["id"], overwrite=True)
    assert out["measured"] is True and out["written_by_this_run"] == 1


# ------------------------------------------------- typed comparison (merged F1)


def test_measure_compares_a_timestamp_carried_as_text_by_its_declared_type():
    """SQLite holds the PG timestamp as ``2026-12-01T00:00:10``; the filter's
    literal has a space. As text, ``'T' > ' '`` kept the bound row on ``lt``."""
    from services.filter_destination_audit import measure

    rows = [{"id": i, "updated_at": f"2026-12-01T00:00:{i:02d}"} for i in range(1, 10)]
    out = measure(rows, source_filter={"column": "updated_at", "op": "lt", "value": "2026-12-01 00:00:10"},
                  mappings=[], target_cols=["id", "updated_at"], key_cols=["id"], overwrite=True,
                  column_types={"updated_at": "TIMESTAMP"})
    assert out["measured"] is True and out["rows_outside_filter"] == 0, out


# ------------------------------------------------- LOW: an early ladder return says so


def test_a_ladder_that_returned_early_says_the_audit_did_not_run():
    from services.filter_destination_audit import note_not_run

    out = note_not_run({"passed": True, "message": "ok"}, {"source_filter": ID_NE_7},
                       "source_population_exceeds_budget")
    audit = out["source_filter_audit"]
    assert audit == {"measured": False, "reason": "ladder_did_not_read_the_destination",
                     "ladder_exit": "source_population_exceeds_budget"}
    assert any("were not checked against the row filter (id ne 7)" in w for w in out["warnings"])
    assert note_not_run({"passed": True}, {}, "x") == {"passed": True}


# ------------------------------------------------- HIGH 1: Execute binds the filter


def _approval(tmp_path, monkeypatch, validated_filter):
    from types import SimpleNamespace

    import services.validate_approvals as approvals
    from services.validate_approvals import binding_of, record_validate

    monkeypatch.setattr(approvals, "_collection", lambda: None)
    monkeypatch.setattr(approvals, "_path", lambda: tmp_path / "va.json")
    decision = "c" * 64
    record_validate({"proof_bundle": {"decision_artifact_hash": decision}}, workspace_id="",
                    binding=binding_of({}, [], table="t", connector_id="d", source_filter=validated_filter))

    def request(source_filter):
        return SimpleNamespace(approved_decision_artifact_hash=decision, approved_ddl_identity_hash="",
                               destination=SimpleNamespace(table="t", connector_id="d"), stream_contracts=[],
                               source_filter=source_filter)

    return request


def test_execute_with_a_filtered_validate_stamp_but_no_filter_is_refused(tmp_path, monkeypatch):
    """Studio replay: Validate read with the schedule's filter; Execute sent none."""
    from services.validate_approvals import assert_execute_approved

    request = _approval(tmp_path, monkeypatch, ID_NE_7)
    with pytest.raises(Exception) as err:
        assert_execute_approved(request({}))
    assert "row filter" in str(getattr(err.value, "detail", err.value))
    assert_execute_approved(request(dict(ID_NE_7)))  # the same filter executes


def test_execute_with_a_filter_on_an_unfiltered_validate_stamp_is_refused(tmp_path, monkeypatch):
    from services.validate_approvals import assert_execute_approved

    request = _approval(tmp_path, monkeypatch, {})
    with pytest.raises(Exception):
        assert_execute_approved(request(dict(ID_NE_7)))
    assert_execute_approved(request(None))


# ------------------------------------------------- MED 2: filter column spelling


def test_pilot_stages_the_plan_bound_filter_not_the_raw_spelling(tmp_path, monkeypatch):
    src, dst, _ = _world(tmp_path, monkeypatch)
    from src.ai.copilot.ack_ledger import get_ack_ledger
    from src.ai.copilot.schedule_tools import create_schedule

    res = create_schedule(source_connector_id=src.id, source_table="d442_src", dest_connector_id=dst.id,
                          dest_table="pil", sync_mode="upsert", primary_key="id", cadence="daily",
                          source_filter={"column": "ID", "op": "!=", "value": 7})
    out = res.output if hasattr(res, "output") else res
    ack = (out or {}).get("ack_id")
    assert ack, getattr(res, "error", None)
    payload = get_ack_ledger().get_pending_payload(ack)[0] or {}
    assert payload.get("source_filter") == {"column": "id", "op": "ne", "value": 7}


def test_schedule_filter_in_another_case_is_bound_and_runs(tmp_path, monkeypatch):
    src, dst, dst_db = _world(tmp_path, monkeypatch)
    resp = _client().post("/schedules/", json=_body(src, dst, "case", sync_mode="upsert",
                                                     source_filter={"column": "ID", "op": "!=", "value": 7}))
    assert resp.status_code == 201, resp.text
    assert resp.json()["source_filter"] == {"column": "id", "op": "ne", "value": 7}
    doc = _run_doc(resp.json()["id"])
    assert doc.get("status") == "completed", doc.get("error")
    assert 7 not in _ids(dst_db, "case")


def test_schedule_filter_on_an_unknown_column_is_refused_by_name(tmp_path, monkeypatch):
    src, dst, _ = _world(tmp_path, monkeypatch)
    resp = _client().post("/schedules/", json=_body(src, dst, "unk",
                                                     source_filter={"column": "nope", "op": "eq", "value": 1}))
    assert resp.status_code == 422, resp.text
    assert "nope" in resp.text


def test_a_case_mismatched_filter_patch_is_bound_too(tmp_path, monkeypatch):
    src, dst, _ = _world(tmp_path, monkeypatch)
    client = _client()
    sid = client.post("/schedules/", json=_body(src, dst, "pcase", sync_mode="upsert")).json()["id"]
    out = client.patch(f"/schedules/{sid}", json={"source_filter": {"column": "CITY", "op": "=", "value": "c1"}})
    assert out.status_code == 200, out.text
    assert out.json()["source_filter"] == {"column": "city", "op": "eq", "value": "c1"}
    bad = client.patch(f"/schedules/{sid}", json={"source_filter": {"column": "region", "op": "eq", "value": 1}})
    assert bad.status_code == 422 and "region" in bad.text and "city" in bad.text


def test_a_filter_column_the_catalog_could_not_answer_for_is_kept_as_sent(monkeypatch):
    """A source that did not answer within the probe budget is never a refusal, and
    never a guess: without the catalog ``ID`` is not folded onto the mapped ``id``
    (round 4 — it could be a twin column); the run matches it as it reads."""
    import services.upsert_key_door as door
    from services.schedule_filter_binding import bind_schedule_filter

    monkeypatch.setattr(door, "read_source_catalog", lambda *a, **k: None)
    bound = bind_schedule_filter({"source_connector_id": "c", "source_table": "t",
                                  "mappings": [{"source": "id", "target": "id"}],
                                  "source_filter": {"and": [{"column": "ID", "op": "!=", "value": 7},
                                                            {"column": "Region", "op": "eq", "value": "eu"}]}})
    assert bound == {"and": [{"column": "ID", "op": "ne", "value": 7},
                             {"column": "Region", "op": "eq", "value": "eu"}]}


# ------------------------------------------------- LOW: fidelity /check on a filtered schedule


def test_fidelity_check_of_a_filtered_schedule_is_refused_and_records_nothing(tmp_path, monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    import services.continuous_fidelity as fidelity
    from services import schedule_store as store
    from src.routers.fidelity_router import router

    src, dst, _ = _world(tmp_path, monkeypatch)
    sid = _client().post("/schedules/", json=_body(src, dst, "fid", source_filter=ID_NE_7)).json()["id"]
    called: list = []
    monkeypatch.setattr("src.routers.fidelity_router.run_and_record_campaign",
                        lambda *a, **k: called.append(1) or ({}, {}))
    app = FastAPI()
    app.include_router(router)
    resp = TestClient(app).post("/fidelity/check", json={"schedule_id": sid})
    assert resp.status_code == 409, resp.text
    assert resp.json()["detail"]["code"] == "FIDELITY_CHECK_FILTERED_SCHEDULE"
    assert called == [] and not store.get_schedule(sid).fidelity_campaign
    assert fidelity is not None


# ------------------------------------------------- HIGH 1 at the route: /transfer/run


def test_transfer_run_form_refuses_an_unfiltered_execute_on_a_filtered_validate(tmp_path, monkeypatch):
    """The form route Studio's Execute posts to carries ``source_filter_json`` into
    the approval check: without it a filtered Validate's stamp is refused."""
    from services.validate_approvals import assert_execute_approved

    request = _approval(tmp_path, monkeypatch, ID_NE_7)
    from src.routers.transfer_router import _validated_source_filter

    import json

    assert_execute_approved(request(_validated_source_filter(json.dumps(ID_NE_7))))
    with pytest.raises(Exception) as err:
        assert_execute_approved(request(_validated_source_filter("")))
    assert getattr(err.value, "status_code", None) == 409
    assert err.value.detail["code"] == "validate_approval_row_filter"
