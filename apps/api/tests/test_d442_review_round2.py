"""DW-D442 review round 2 — what the first fix (c58d179c8) left open.

The independent review's probes, kept as tests (in-process, SQLite):

* HIGH 1 — ``extra="forbid"`` refused a GET body sent back with one field
  edited (PATCH, PUT, a list row) and a create carrying a note. A field a read
  returns is now ignored with a warning, refused by name only when it tries to
  change an identity field; ``description`` is a kept field.
* HIGH 2 — a filter edit on an incremental/keyed schedule left the destination
  wrong under a green run (live legs in ``test_d442_schedule_source_filter_live``).
  The PATCH says what the next run does; the next incremental upsert is a full
  pass of the filtered source.
* MED 3 — a destination row outside the filter that an earlier run wrote is a
  named finding on a green run; a row this run wrote outside it fails the run.
* MED 4 — a Studio Validate that read the schedule's filter approves its save.
* LOW 6 — a non-object filter on a store update is refused naming source_filter.
"""

from __future__ import annotations

import sqlite3
import time

import pytest

from tests.test_d422_schedule_save_enforces_plan_blockers import _assigned, _client
from tests.test_mx324_parked_schedule_releases_claim import _isolate, _wait

ID_NE_7 = {"column": "id", "op": "ne", "value": 7}
ID_NE_8 = {"column": "id", "op": "ne", "value": 8}


def _world(tmp_path, monkeypatch):
    _isolate(tmp_path, monkeypatch)
    import services.validate_approvals as approvals

    monkeypatch.setattr(approvals, "_collection", lambda: None)
    monkeypatch.setattr(approvals, "_path", lambda: tmp_path / "validate_approvals.json")
    from services.connector_store import create_connector
    from services.million_row_proof import ensure_memory_job_store_if_mongo_down

    ensure_memory_job_store_if_mongo_down()
    src_db, dst_db = tmp_path / "src.sqlite", tmp_path / "dst.sqlite"
    with sqlite3.connect(src_db) as c:
        c.execute('CREATE TABLE "d442_src" (id INTEGER PRIMARY KEY, name TEXT, city TEXT)')
        c.executemany('INSERT INTO "d442_src" VALUES (?,?,?)',
                      [(i, f"n{i}", f"c{i}") for i in range(1, 31)])
    src = create_connector({"name": "R S", "type": "sqlite", "role": "source",
                            "connection_string": f"sqlite:///{src_db}", "workspace_id": ""})
    dst = create_connector({"name": "R D", "type": "sqlite", "role": "destination",
                            "connection_string": f"sqlite:///{dst_db}", "workspace_id": ""})
    return src, dst, dst_db


def _body(src, dst, dest_table, **extra):
    return {
        "name": f"rev {dest_table}", "source_connector_id": src.id,
        "source_table": "d442_src", "dest_connector_id": dst.id, "dest_table": dest_table,
        "interval": "daily", "sync_mode": "full_refresh_overwrite", "primary_key": "id",
        "enabled": True, "mappings": _assigned(), **extra,
    }


def _ids(dst_db, table: str) -> set[int]:
    with sqlite3.connect(dst_db) as c:
        return {int(r[0]) for r in c.execute(f'SELECT id FROM "{table}"').fetchall()}


def _run_doc(sid: str) -> dict:
    """The run's job doc, once the run has also released the schedule.

    The job doc turns terminal before the runner writes ``last_status`` and
    clears ``running_instance`` on the schedule; a test that reads the stored
    schedule next must not land between the two.
    """
    from services import schedule_runner
    from services import schedule_store as store

    doc = _wait(schedule_runner._run_schedule(sid, manual=True))
    for _ in range(400):
        held = store.get_schedule(sid)
        if held is None or not held.running_instance:
            break
        time.sleep(0.05)
    return doc


# ------------------------------------------------- HIGH 1: echo a read back


def test_patch_with_the_get_body_echoed_back_still_saves(tmp_path, monkeypatch):
    """GET -> edit name -> PATCH the same JSON (a common automation pattern)."""
    src, dst, _ = _world(tmp_path, monkeypatch)
    client = _client()
    sid = client.post("/schedules/", json=_body(src, dst, "echo")).json()["id"]
    got = client.get(f"/schedules/{sid}").json()
    got["name"] = "renamed by echo"
    resp = client.patch(f"/schedules/{sid}", json=got)
    assert resp.status_code == 200, resp.text[:600]
    assert client.get(f"/schedules/{sid}").json()["name"] == "renamed by echo"
    warning = next(w for w in resp.json()["warnings"] if w.startswith("Ignored read-only field(s)"))
    assert "created_at" in warning and "run_count" in warning and "id" in warning


def test_put_with_the_get_body_echoed_back_still_saves(tmp_path, monkeypatch):
    src, dst, _ = _world(tmp_path, monkeypatch)
    client = _client()
    sid = client.post("/schedules/", json=_body(src, dst, "echo2")).json()["id"]
    got = client.get(f"/schedules/{sid}").json()
    got["name"] = "renamed by put"
    resp = client.put(f"/schedules/{sid}", json=got)
    assert resp.status_code == 200, resp.text[:600]
    assert resp.json()["name"] == "renamed by put"


def test_list_summary_echo_toggle(tmp_path, monkeypatch):
    """A list row patched back with enabled flipped (dashboards / scripts)."""
    src, dst, _ = _world(tmp_path, monkeypatch)
    client = _client()
    sid = client.post("/schedules/", json=_body(src, dst, "echo3")).json()["id"]
    row = next(r for r in client.get("/schedules/").json() if r["id"] == sid)
    row["enabled"] = False
    resp = client.patch(f"/schedules/{sid}", json=row)
    assert resp.status_code == 200, resp.text[:600]
    assert resp.json()["enabled"] is False


def test_create_with_harmless_metadata_key(tmp_path, monkeypatch):
    src, dst, _ = _world(tmp_path, monkeypatch)
    client = _client()
    resp = client.post("/schedules/", json=_body(src, dst, "meta", description="nightly orders"))
    assert resp.status_code == 201, resp.text[:600]
    sid = resp.json()["id"]
    assert client.get(f"/schedules/{sid}").json()["description"] == "nightly orders"
    patched = client.patch(f"/schedules/{sid}", json={"description": "finance only"})
    assert patched.json()["description"] == "finance only"


def test_create_echoing_another_read_ignores_its_server_fields(tmp_path, monkeypatch):
    """A create built from another schedule's GET (a copy): its id, counters and
    timestamps are ignored with a warning, never refused or saved."""
    src, dst, _ = _world(tmp_path, monkeypatch)
    client = _client()
    first = client.post("/schedules/", json=_body(src, dst, "orig")).json()
    copy = {**client.get(f"/schedules/{first['id']}").json(), "name": "copy", "dest_table": "copy"}
    resp = client.post("/schedules/", json=copy)
    assert resp.status_code == 201, resp.text[:600]
    assert resp.json()["id"] != first["id"]
    assert any(w.startswith("Ignored read-only field(s)") for w in resp.json()["warnings"])


def test_a_truly_unknown_key_is_still_refused_by_name(tmp_path, monkeypatch):
    src, dst, _ = _world(tmp_path, monkeypatch)
    client = _client()
    resp = client.post("/schedules/", json=_body(src, dst, "typo", source_filtr=ID_NE_7))
    assert resp.status_code == 422 and "source_filtr" in resp.text
    sid = client.post("/schedules/", json=_body(src, dst, "typo2")).json()["id"]
    resp = client.patch(f"/schedules/{sid}", json={"source_filtr": ID_NE_7})
    assert resp.status_code == 422 and "source_filtr" in resp.text


@pytest.mark.parametrize("field, value", [("id", "sched-other"), ("created_at", "2020-01-01T00:00:00Z")])
def test_an_echo_that_changes_an_identity_field_is_refused_by_name(tmp_path, monkeypatch, field, value):
    src, dst, _ = _world(tmp_path, monkeypatch)
    client = _client()
    sid = client.post("/schedules/", json=_body(src, dst, "ident")).json()["id"]
    got = {**client.get(f"/schedules/{sid}").json(), field: value, "name": "should not save"}
    resp = client.patch(f"/schedules/{sid}", json=got)
    assert resp.status_code == 422, resp.text[:300]
    assert f"Read-only schedule field(s) cannot be changed: {field}" in resp.text
    assert client.get(f"/schedules/{sid}").json()["name"] != "should not save"


def test_the_read_only_set_is_derived_from_the_response_models():
    from src.routers.schedules_router import (
        ScheduleResponse,
        ScheduleSummaryResponse,
        ScheduleUpdate,
        read_only_schedule_fields,
    )
    from services.schedule_request_fields import IDENTITY_READ_ONLY

    returned = set(ScheduleResponse.model_fields) | set(ScheduleSummaryResponse.model_fields)
    assert read_only_schedule_fields() == returned
    assert IDENTITY_READ_ONLY <= returned - set(ScheduleUpdate.model_fields)


def _make_legacy(sid: str) -> None:
    from services import schedule_store as store

    rows = store._load_all()
    for i, s in enumerate(rows):
        if s.id == sid:
            legacy = s.to_dict()
            legacy.pop("source_filter")
            legacy.pop("source_filter_recorded")
            rows[i] = store.PipelineSchedule.from_dict(legacy)
    store._save_all(rows)


def test_echoing_an_unrecorded_pipeline_does_not_state_its_filter(tmp_path, monkeypatch):
    """The GET of a pipeline saved before filters were kept, sent back with a
    rename, echoes ``source_filter: {}`` — that is not the owner stating "none"."""
    src, dst, _ = _world(tmp_path, monkeypatch)
    client = _client()
    sid = client.post("/schedules/", json=_body(src, dst, "legacy-echo")).json()["id"]
    _make_legacy(sid)
    got = {**client.get(f"/schedules/{sid}").json(), "name": "renamed legacy"}
    assert client.patch(f"/schedules/{sid}", json=got).status_code == 200
    assert client.get(f"/schedules/{sid}").json()["source_filter_recorded"] is False
    # Claiming it recorded without stating a filter is refused, with the way out.
    flip = client.patch(f"/schedules/{sid}", json={"source_filter_recorded": True})
    assert flip.status_code == 422 and "send source_filter" in flip.text
    assert client.patch(f"/schedules/{sid}", json={"source_filter": {}}).json()["source_filter_recorded"] is True


def test_the_unrecorded_note_is_conditional(tmp_path, monkeypatch):
    from services.schedule_request_fields import SOURCE_FILTER_NOT_RECORDED_NOTE

    assert "If a row filter was sent when it was created, it was not kept" in SOURCE_FILTER_NOT_RECORDED_NOTE
    assert "Most pipelines never sent one" in SOURCE_FILTER_NOT_RECORDED_NOTE


# ------------------------------------------------------------- GitOps


def _manifest_roundtrip(tmp_path, monkeypatch, **extra):
    src, dst, _ = _world(tmp_path, monkeypatch)
    from services import schedule_store as store
    from services.gitops_manifest import apply_manifest, build_dataflow_manifest, schedule_spec

    client = _client()
    created = client.post("/schedules/", json=_body(src, dst, "gx", **extra))
    assert created.status_code == 201, created.text
    sid = created.json()["id"]
    before = schedule_spec(store.get_schedule(sid))
    manifest = build_dataflow_manifest(include_contracts=False)
    store.delete_schedule(sid)
    assert store.get_schedule(sid) is None
    out = apply_manifest(manifest)
    assert all(r.get("ok") for r in out.get("results", [])), out
    new_id = next(r["id"] for r in out["results"] if r.get("kind") == "PipelineSchedule")
    after = schedule_spec(store.get_schedule(new_id))
    diff = {k: (before.get(k), after.get(k)) for k in set(before) | set(after)
            if before.get(k) != after.get(k) and k != "id"}
    return before, after, diff


def test_gitops_export_import_round_trip_is_identical(tmp_path, monkeypatch):
    _b, after, diff = _manifest_roundtrip(tmp_path, monkeypatch, max_retries=3, notify_on_success=True,
                                          wait_for_verification=False, file_wait_seconds=12,
                                          verification_queue_wait_minutes=7, description="for finance")
    assert diff == {}, diff
    assert after.get("description") == "for finance"


def test_gitops_export_import_round_trip_keeps_the_filter(tmp_path, monkeypatch):
    _b, after, diff = _manifest_roundtrip(tmp_path, monkeypatch, source_filter=ID_NE_7)
    assert after.get("source_filter") == ID_NE_7
    assert diff == {}, diff


def test_gitops_old_export_with_runtime_keys_still_imports(tmp_path, monkeypatch):
    src, dst, _ = _world(tmp_path, monkeypatch)
    from services import schedule_store as store
    from services.gitops_manifest import apply_manifest

    spec = {**_body(src, dst, "old"), "id": "sched_oldexport1", "created_at": "2026-01-01T00:00:00Z",
            "next_run_at": "2026-01-02T00:00:00Z", "last_status": "completed", "run_count": 4,
            "interval_preset": "daily", "cadence_label": "Daily", "mapping_count": 3}
    out = apply_manifest({"apiVersion": "dataflow.io/v1", "kind": "DatawrapManifest",
                          "resources": [{"apiVersion": "dataflow.io/v1", "kind": "PipelineSchedule",
                                         "metadata": {"name": "old"}, "spec": spec}]})
    assert all(r.get("ok") for r in out.get("results", [])), out
    new_id = next(r["id"] for r in out["results"] if r.get("kind") == "PipelineSchedule")
    assert store.get_schedule(new_id) is not None


# ------------------------------------------------------------- LOW 6


def test_gitops_update_with_a_string_filter_gives_a_readable_refusal(tmp_path, monkeypatch):
    src, dst, _ = _world(tmp_path, monkeypatch)
    from services import schedule_store as store

    sid = _client().post("/schedules/", json=_body(src, dst, "gs")).json()["id"]
    with pytest.raises(Exception) as err:
        store.update_schedule(sid, {"source_filter": "id != 7"})
    assert "source_filter must be a filter object" in str(err.value), repr(err.value)
    assert store.get_schedule(sid).source_filter == {}


# ------------------------------------------------------------- HIGH 2: filter edits


@pytest.mark.parametrize("mode, extra, expect", [
    ("incremental_upsert", {"cursor_column": "id"}, ["full pass", "stay at the destination"]),
    ("incremental_append", {"cursor_column": "id"}, ["older than the watermark are not copied",
                                                      "stay at the destination"]),
    ("upsert", {}, ["stay at the destination"]),
    ("full_refresh_overwrite", {}, []),
])
def test_a_filter_edit_says_what_the_next_run_does(tmp_path, monkeypatch, mode, extra, expect):
    src, dst, _ = _world(tmp_path, monkeypatch)
    client = _client()
    created = client.post("/schedules/", json=_body(src, dst, f"edit_{mode}", sync_mode=mode,
                                                    source_filter=ID_NE_7, **extra))
    assert created.status_code == 201, created.text[:400]
    resp = client.patch(f"/schedules/{created.json()['id']}", json={"source_filter": ID_NE_8})
    assert resp.status_code == 200, resp.text[:400]
    text = " ".join(resp.json()["warnings"])
    for needle in expect:
        assert needle in text, (needle, resp.json()["warnings"])
    if not expect:
        assert "row filter changed" not in text and "stay at the destination" not in text
    # The same filter sent again is not a change.
    again = client.patch(f"/schedules/{created.json()['id']}", json={"source_filter": ID_NE_8})
    assert "stay at the destination" not in " ".join(again.json()["warnings"])


def test_a_changed_filter_makes_the_next_incremental_upsert_a_full_pass(monkeypatch):
    from types import SimpleNamespace

    from services import full_pass_rerun
    from services.schedule_request_fields import source_filter_digest

    monkeypatch.setattr(full_pass_rerun, "_route_watermark_stored", lambda req: True)
    monkeypatch.setattr(full_pass_rerun, "_last_written_run_failed", lambda sched: False)

    def _req():
        return SimpleNamespace(sync_mode="incremental_upsert", stream_contracts=[])

    sched = SimpleNamespace(source_filter={}, source_filter_run_digest=source_filter_digest(ID_NE_7),
                            last_job_id="", run_history=[])
    req = _req()
    scope = full_pass_rerun.apply_schedule_full_pass(req, sched, attempt=0)
    assert scope and scope["action"] == full_pass_rerun.FILTER_CHANGE_ACTION
    assert req.sync_mode == "upsert" and "row filter changed" in scope["reason"]
    # The filter the last completed run read under: a plain incremental beat.
    sched.source_filter = dict(ID_NE_7)
    assert full_pass_rerun.apply_schedule_full_pass(_req(), sched, attempt=0) is None
    # A schedule stored before the digest existed ran unfiltered: no full pass.
    legacy = SimpleNamespace(source_filter={}, source_filter_run_digest="", last_job_id="", run_history=[])
    assert full_pass_rerun.apply_schedule_full_pass(_req(), legacy, attempt=0) is None


def test_a_completed_run_records_the_filter_it_read_under(tmp_path, monkeypatch):
    src, dst, _ = _world(tmp_path, monkeypatch)
    from services import schedule_store as store
    from services.schedule_request_fields import source_filter_digest

    client = _client()
    sid = client.post("/schedules/", json=_body(src, dst, "dig", sync_mode="upsert",
                                                source_filter=ID_NE_7)).json()["id"]
    assert store.get_schedule(sid).source_filter_run_digest == ""
    assert _run_doc(sid).get("status") == "completed"
    assert store.get_schedule(sid).source_filter_run_digest == source_filter_digest(ID_NE_7)


# ------------------------------------------------- MED 3: rows outside the filter


def test_legacy_leak_then_filter_stated_fails_the_proof(tmp_path, monkeypatch):
    """A destination that holds id 7 from an earlier unfiltered run, then the
    filter is stated: the next run is green WITH a finding naming the row, the
    count and the remedy — never a plain "Row fidelity verified"."""
    src, dst, dst_db = _world(tmp_path, monkeypatch)
    client = _client()
    sid = client.post("/schedules/", json=_body(src, dst, "leak", sync_mode="upsert")).json()["id"]
    assert _run_doc(sid).get("status") == "completed"
    assert 7 in _ids(dst_db, "leak")
    resp = client.patch(f"/schedules/{sid}", json={"source_filter": ID_NE_7})
    assert resp.status_code == 200
    assert any("stay at the destination" in w for w in resp.json()["warnings"])
    doc = _run_doc(sid)
    assert doc.get("status") == "completed", doc.get("error")
    rec = doc.get("reconciliation") or {}
    audit = rec.get("source_filter_audit") or {}
    assert audit.get("measured") is True and audit.get("rows_outside_filter") == 1
    assert audit.get("written_by_this_run") == 0
    assert [str(k["id"]) for k in audit["sample_keys_already_at_destination"]] == ["7"]
    message = str(rec.get("message") or "")
    assert message.startswith("Finding: the destination holds 1 row(s) outside this pipeline's row filter")
    assert "full_refresh_overwrite" in message
    assert 7 in _ids(dst_db, "leak"), "an upsert never deletes; the finding says so"


def test_a_row_this_run_writes_outside_its_filter_fails_the_run(tmp_path, monkeypatch):
    """Simulate the original defect: the run's proof context names ``id ne 7``
    but the read did not apply it, so this run writes id 7 itself."""
    src, dst, dst_db = _world(tmp_path, monkeypatch)
    import src.transfer.engine as engine_mod

    real_stamp = engine_mod.stamp_run_proof_context

    def _declared_not_applied(dest_summary, request):
        real_stamp(dest_summary, request)
        if isinstance(dest_summary, dict):
            dest_summary["source_filter"] = dict(ID_NE_7)

    monkeypatch.setattr(engine_mod, "stamp_run_proof_context", _declared_not_applied)
    sid = _client().post("/schedules/", json=_body(src, dst, "leaky")).json()["id"]
    doc = _run_doc(sid)
    assert 7 in _ids(dst_db, "leaky")
    rec = doc.get("reconciliation") or {}
    assert doc.get("status") != "completed", "a run that wrote a filtered-out row was reported green"
    audit = rec.get("source_filter_audit") or {}
    assert audit.get("written_by_this_run") == 1, audit
    assert "This run wrote 1 row(s) its row filter (id ne 7) excludes" in str(rec.get("message") or "")


def test_measure_names_unmapped_filter_columns_and_renames_mapped_ones():
    from services.filter_destination_audit import measure, rename_filter_columns

    renamed, unmapped = rename_filter_columns(
        {"and": [ID_NE_7, {"column": "city", "op": "eq", "value": "c1"}]}, {"id": "ID", "city": "CITY"}
    )
    assert unmapped == [] and renamed == {"and": [{"column": "ID", "op": "ne", "value": 7},
                                                   {"column": "CITY", "op": "eq", "value": "c1"}]}
    out = measure([{"ID": 7}, {"ID": 8}], source_filter=ID_NE_7, mappings=[{"source": "id", "target": "ID"}],
                  target_cols=["ID"], key_cols=["ID"], overwrite=False, written=lambda r: False)
    assert out["rows_outside_filter"] == 1 and out["already_at_destination"] == 1
    gone = measure([{"ID": 7}], source_filter={"column": "region", "op": "eq", "value": "eu"},
                   mappings=[{"source": "id", "target": "ID"}], target_cols=["ID"], key_cols=["ID"],
                   overwrite=False)
    assert gone == {"measured": False, "reason": "filter_column_not_copied", "unmapped_columns": ["region"]}


def test_filter_on_a_column_the_source_does_not_have_is_not_a_green_empty_run(tmp_path, monkeypatch):
    src, dst, dst_db = _world(tmp_path, monkeypatch)
    client = _client()
    resp = client.post("/schedules/", json=_body(src, dst, "gone",
                                                 source_filter={"column": "nope", "op": "eq", "value": 1}))
    if resp.status_code != 201:
        return  # refused at save: fine
    doc = _run_doc(resp.json()["id"])
    if doc.get("status") == "completed":
        try:
            n = len(_ids(dst_db, "gone"))
        except sqlite3.OperationalError:
            n = 0
        assert n > 0, "a filter on a missing column emptied the run under a green status"


@pytest.mark.parametrize("mode", ["upsert", "full_refresh_overwrite", "full_refresh_append"])
def test_clean_filtered_run_keeps_its_proof_level(tmp_path, monkeypatch, mode):
    src, dst, dst_db = _world(tmp_path, monkeypatch)
    client = _client()
    resp = client.post("/schedules/", json=_body(src, dst, "clean", sync_mode=mode, source_filter=ID_NE_7))
    assert resp.status_code == 201, resp.text
    doc = _run_doc(resp.json()["id"])
    assert doc.get("status") == "completed"
    assert 7 not in _ids(dst_db, "clean")
    rec = doc.get("reconciliation") or {}
    audit = rec.get("source_filter_audit") or {}
    assert audit.get("measured") is True and audit.get("rows_outside_filter") == 0
    assert not str(rec.get("message") or "").startswith("Finding")


# ------------------------------------------------- MED 4: Studio replay


def test_studio_replay_patch_of_a_filtered_schedule_with_an_unfiltered_validate(tmp_path, monkeypatch):
    """Studio validates a replayed schedule with the schedule's filter (web:
    ``studioReplayFilterConfig`` on the preflight ``source_config``), so the
    approval it records names that filter and its PATCH saves. A Validate that
    read every row still does not approve a filtered schedule."""
    src, dst, _ = _world(tmp_path, monkeypatch)
    from services.validate_approvals import binding_of, record_validate, validated_filter

    client = _client()
    sid = client.post("/schedules/", json=_body(src, dst, "stu", source_filter=ID_NE_7)).json()["id"]
    unfiltered, filtered = "b" * 64, "c" * 64
    record_validate({"proof_bundle": {"decision_artifact_hash": unfiltered}}, workspace_id="",
                    binding=binding_of({}, [], table="stu", connector_id=dst.id, source_filter={}))
    refused = client.patch(f"/schedules/{sid}", json={"mappings": _assigned(),
                                                      "approved_decision_artifact_hash": unfiltered})
    assert refused.status_code == 422 and "row filter" in refused.text
    # What Studio's Validate now sends (the preflight router reads it with validated_filter).
    studio_source_config = {"type": "sqlite", "source_filter": dict(ID_NE_7)}
    record_validate({"proof_bundle": {"decision_artifact_hash": filtered}}, workspace_id="",
                    binding=binding_of({}, [], table="stu", connector_id=dst.id,
                                       source_filter=validated_filter(studio_source_config)))
    saved = client.patch(f"/schedules/{sid}", json={"mappings": _assigned(),
                                                    "approved_decision_artifact_hash": filtered})
    assert saved.status_code == 200, saved.text[:400]
    assert saved.json()["source_filter"] == ID_NE_7
