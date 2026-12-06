"""DW-D442 — a schedule keeps and applies the row filter the user planned.

QA rounds 80-83 (build 4871b969941b): POST /schedules with ``source_filter``
``id ne 7`` answered 200, GET /schedules/{id} had no filter, and every run
recorded ``transfer_request.source_filter = {}`` / ``rows_source_filtered 0``
and copied id 7 under "Row fidelity verified". Root cause: ``ScheduleCreate``
did not declare the field, Pydantic ignored the unknown key, the store had no
field for it and ``build_schedule_request`` never set it.

These tests run in-process on SQLite (no services). The live PostgreSQL /
MariaDB legs are ``test_d442_schedule_source_filter_live``.
"""

from __future__ import annotations

import dataclasses
import sqlite3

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
    src = create_connector({"name": "D442 S", "type": "sqlite", "role": "source",
                            "connection_string": f"sqlite:///{src_db}", "workspace_id": ""})
    dst = create_connector({"name": "D442 D", "type": "sqlite", "role": "destination",
                            "connection_string": f"sqlite:///{dst_db}", "workspace_id": ""})
    return src, dst, dst_db


def _body(src, dst, dest_table, **extra):
    return {
        "name": f"d442 {dest_table}", "source_connector_id": src.id,
        "source_table": "d442_src", "dest_connector_id": dst.id, "dest_table": dest_table,
        "interval": "daily", "sync_mode": "full_refresh_overwrite", "primary_key": "id",
        "enabled": True, "mappings": _assigned(), **extra,
    }


def _ids(dst_db, table: str) -> set[int]:
    with sqlite3.connect(dst_db) as c:
        return {int(r[0]) for r in c.execute(f'SELECT id FROM "{table}"').fetchall()}


def _run(sid: str) -> dict:
    from services import schedule_runner

    doc = _wait(schedule_runner._run_schedule(sid, manual=True))
    assert doc.get("status") == "completed", doc.get("error")
    return doc


# --- AC-1 / AC-2: stored, returned, applied on every run; PATCH takes effect ----


def test_rest_schedule_keeps_returns_and_applies_the_filter_then_a_patch(tmp_path, monkeypatch):
    src, dst, dst_db = _world(tmp_path, monkeypatch)
    client = _client()
    created = client.post("/schedules/", json=_body(src, dst, "sf1", source_filter=ID_NE_7))
    assert created.status_code == 201, created.text
    assert created.json()["source_filter"] == ID_NE_7
    sid = created.json()["id"]
    got = client.get(f"/schedules/{sid}").json()
    assert got["source_filter"] == ID_NE_7 and got["source_filter_recorded"] is True
    assert got["source_filter_note"] == ""
    listed = next(r for r in client.get("/schedules/").json() if r["id"] == sid)
    assert listed["source_filter"] == ID_NE_7

    doc = _run(sid)
    assert doc["transfer_request"]["source_filter"] == ID_NE_7
    assert doc["row_accounting"]["rows_source_filtered"] == 1
    ids = _ids(dst_db, "sf1")
    assert 7 not in ids and len(ids) == 29
    # AC-4: the proof compared the destination with the filtered source.
    assert doc["reconciliation"]["verification_ladder"]["layers"]["L2"]["passed"] is True

    patched = client.patch(f"/schedules/{sid}", json={"source_filter": ID_NE_8})
    assert patched.status_code == 200, patched.text
    assert client.get(f"/schedules/{sid}").json()["source_filter"] == ID_NE_8
    doc = _run(sid)
    assert doc["transfer_request"]["source_filter"] == ID_NE_8
    ids = _ids(dst_db, "sf1")
    assert 8 not in ids and 7 in ids and len(ids) == 29

    cleared = client.patch(f"/schedules/{sid}", json={"source_filter": {}})
    assert cleared.status_code == 200 and cleared.json()["source_filter"] == {}
    _run(sid)
    assert len(_ids(dst_db, "sf1")) == 30


def test_compound_filter_round_trips_and_applies(tmp_path, monkeypatch):
    src, dst, dst_db = _world(tmp_path, monkeypatch)
    compound = {"and": [{"column": "id", "op": "not_in", "value": [3, 4]},
                        {"or": [{"column": "id", "op": "lt", "value": 10},
                                {"column": "city", "op": "eq", "value": "c20"}]}]}
    created = _client().post("/schedules/", json=_body(src, dst, "sf2", source_filter=compound))
    assert created.status_code == 201, created.text
    assert created.json()["source_filter"] == compound
    doc = _run(created.json()["id"])
    assert doc["transfer_request"]["source_filter"] == compound
    assert _ids(dst_db, "sf2") == {1, 2, 5, 6, 7, 8, 9, 20}


# --- AC-3: a filter the route cannot apply is refused, never stored and dropped ---


@pytest.mark.parametrize("mode", ["cdc", "full_refresh_mirror", "scd2"])
def test_rest_create_refuses_a_filter_the_route_cannot_apply(tmp_path, monkeypatch, mode):
    src, dst, _ = _world(tmp_path, monkeypatch)
    from services.schedule_store import list_schedules

    before = len(list_schedules())
    resp = _client().post("/schedules/", json=_body(src, dst, f"sf_{mode}", sync_mode=mode,
                                                    source_filter=ID_NE_7))
    assert resp.status_code == 422, resp.text
    err = resp.json()["error"]
    assert err["code"] == "SCHEDULE_SOURCE_FILTER_REFUSED" and err["field"] == "source_filter"
    assert "source_filter" in err["message"]
    assert len(list_schedules()) == before


def test_rest_patch_to_cdc_or_unreadable_filter_is_refused(tmp_path, monkeypatch):
    src, dst, _ = _world(tmp_path, monkeypatch)
    client = _client()
    sid = client.post("/schedules/", json=_body(src, dst, "sf3", source_filter=ID_NE_7)).json()["id"]
    to_cdc = client.patch(f"/schedules/{sid}", json={"sync_mode": "cdc"})
    assert to_cdc.status_code == 422, to_cdc.text
    assert to_cdc.json()["error"]["code"] == "SCHEDULE_SOURCE_FILTER_REFUSED"
    bad = client.patch(f"/schedules/{sid}", json={"source_filter": {"where": "id <> 7"}})
    assert bad.status_code == 422, bad.text
    from services.schedule_store import get_schedule

    stored = get_schedule(sid)
    assert stored.source_filter == ID_NE_7 and stored.sync_mode == "full_refresh_overwrite"


def test_execute_refuses_a_filter_on_the_cdc_route():
    """The one-shot route agrees: CDC never evaluates source_filter."""
    from services.source_filter_gate import source_filter_refusal

    assert "cdc route" in source_filter_refusal(ID_NE_7, "cdc")
    assert source_filter_refusal(ID_NE_7, "incremental_upsert") == ""
    assert source_filter_refusal({}, "cdc") == ""


# --- The general rule: a schedule API never silently discards a field ---


def test_unknown_fields_are_a_422_naming_them_and_nothing_is_saved(tmp_path, monkeypatch):
    src, dst, _ = _world(tmp_path, monkeypatch)
    from services.schedule_store import list_schedules

    client = _client()
    before = len(list_schedules())
    resp = client.post("/schedules/", json=_body(src, dst, "u1", where="id <> 7", read_options={}))
    assert resp.status_code == 422, resp.text
    message = str(resp.json())
    assert "where" in message and "read_options" in message
    assert len(list_schedules()) == before

    sid = client.post("/schedules/", json=_body(src, dst, "u2")).json()["id"]
    resp = client.patch(f"/schedules/{sid}", json={"row_filter": ID_NE_7})
    assert resp.status_code == 422 and "row_filter" in str(resp.json())
    # A server-owned field is not a setting either: changing it is refused by
    # name; sending back the stored value (a GET echo) is ignored with a warning.
    resp = client.patch(f"/schedules/{sid}", json={"source_filter_recorded": False})
    assert resp.status_code == 422 and "source_filter_recorded" in str(resp.json())
    resp = client.patch(f"/schedules/{sid}", json={"source_filter_recorded": True})
    assert resp.status_code == 200 and any("source_filter_recorded" in w for w in resp.json()["warnings"])


def test_the_schedules_form_interval_preset_is_honoured_on_create(tmp_path, monkeypatch):
    """The web form sends ``interval_preset`` with ``interval``; it was dropped before."""
    src, dst, _ = _world(tmp_path, monkeypatch)
    resp = _client().post("/schedules/", json=_body(src, dst, "p1", interval="hourly",
                                                    interval_preset="weekly"))
    assert resp.status_code == 201, resp.text
    assert resp.json()["interval_preset"] == "weekly"


# Every ScheduleCreate field is one of these. A new field must be added to one,
# with a sample proving the run request carries it — or be refused at the door.
_SCHEDULE_ONLY = {  # when and how often the schedule fires; not what a run reads or writes
    "name", "description", "interval", "interval_preset", "cron", "timezone", "enabled", "max_retries",
    "retry_backoff_seconds", "notify_on_failure", "notify_on_success", "wait_for_verification",
    "verification_snapshot", "verification_snapshot_max_minutes", "verification_queue_wait_minutes",
}
_DIRECTIVES = {  # act on the save itself; never stored
    "plan_mappings": "plans the route server-side before the save",
    "replay_schedule_id": "names the draft the save lands on",
}
_COMPILED = {  # the save (pin) or each run (follow) compiles these into shape_recipe
    "transform_recipe_id", "transform_recipe_version", "transform_recipe_version_mode",
    "transform_recipe_params",
}
_CDC = {"sync_mode": "cdc", "primary_key": "id"}
_QUERY = {"source_read_mode": "query", "source_query": "SELECT id, name, city FROM d442_src"}
_RUN_SAMPLES: dict[str, tuple] = {  # field -> (value, context applied to both sides)
    "source_connector_id": ("src-b", {}),
    "source_table": ("orders_b", {}),
    "dest_connector_id": ("dst-b", {}),
    "dest_table": ("t_b", {}),
    "dest_schema": ("s_b", {}),
    "dest_database": ("d_b", {}),
    "compliance_acknowledged": (True, {}),
    "acknowledgment_actor": ("owner@example.com", {}),
    "acknowledgment_reason": ("approved", {}),
    "sync_mode": ("full_refresh_append", {}),
    "validation_mode": ("balanced", {}),
    "schema_policy": ("propagate_columns", {}),
    "backfill_new_fields": (True, {}),
    "write_via_staging": (True, {}),
    "priority_column": ("id", {}),
    "priority_direction": ("asc", {}),
    "row_limit": (5, {}),
    "delivery_guarantee": ("exactly_once", {}),
    "snapshot_mode": ("never", _CDC),
    "allow_append_only": (True, _CDC),
    "cdc_row_filter": ("net", _CDC),
    "multi_subnet_failover": (True, _CDC),
    "source_filter": (ID_NE_7, {}),
    "mappings": ([{"source": "id", "target": "id", "confidence": 1.0, "target_type": "TEXT",
                   "assignment_strategy": "identity_passthrough"}], {}),
    "stream_contracts": ([{"name": "d442_src", "stream": "d442_src", "selected": True,
                           "sync_mode": "full_refresh_overwrite", "primary_key": "id"}], {}),
    "cursor_column": ("updated_at", {}),
    "cursor_semantics": ("modification_timestamp", {}),
    "primary_key": ("code", {}),
    "source_read_mode": ("query", {"source_read_mode": "table", "source_query": "SELECT id FROM d442_src"}),
    "procedure_call": ("CALL q()", {"source_read_mode": "procedure", "procedure_call": "CALL p()"}),
    "source_query": ("SELECT id FROM d442_src WHERE id > 1", _QUERY),
    "procedure_params": ({"p": "1"}, {"source_read_mode": "procedure", "procedure_call": "CALL p(:p)"}),
    "workspace_id": ("ws-b", {}),
    "contract_id": ("contract-b", {}),
    "require_signed_contract": (True, {}),
    "require_reversibility": (True, {}),
    "date_locale": ("DMY", {}),
    "number_locale": ("EU", {}),
    "shape_recipe": ({"steps": [{"op": "trim", "column": "name"}]}, {}),
    "approved_shape_recipe_hash": ("b" * 64, {}),
    "approved_set_hash": ("c" * 64, {}),
    "approved_decision_artifact_hash": ("d" * 64, {}),
    "approved_ddl_identity_hash": ("e" * 64, {}),
    "file_wait_seconds": (30, {}),
    "duplicate_policy": ("append", {}),
    "in_file_dedupe": ("keep_last", {"source_connector_id": "src-s3"}),
    "dedupe_key": ("name", {}),
    "dedupe_key_equality": ("exact", {"dedupe_key": "name"}),
}
_CONNS = {
    cid: {"_id": cid, "id": cid, "type": "postgresql", "host": host, "port": 5432,
          "database": "db", "schema": "public", "username": "u", "password": "p"}
    for cid, host in (("src-a", "h1"), ("src-b", "h2"), ("dst-a", "h3"), ("dst-b", "h4"))
}
_CONNS["src-s3"] = {"_id": "src-s3", "id": "src-s3", "type": "s3", "database": "bucket"}
_BASE = {
    "id": "sched-d442", "name": "d442 enum", "source_connector_id": "src-a",
    "source_table": "d442_src", "dest_connector_id": "dst-a", "dest_table": "t_a",
    "interval": "daily", "sync_mode": "full_refresh_overwrite", "primary_key": "id",
    "mappings": _assigned(),
}


def test_every_create_field_is_classified():
    from src.routers.schedules_router import ScheduleCreate, ScheduleUpdate

    fields = set(ScheduleCreate.model_fields)
    covered = _SCHEDULE_ONLY | set(_DIRECTIVES) | _COMPILED | set(_RUN_SAMPLES)
    assert fields == covered, (
        f"unclassified create fields: {sorted(fields - covered)}; "
        f"stale entries: {sorted(covered - fields)}"
    )
    # Everything a create can set, an edit can change (directives aside).
    assert fields - set(_DIRECTIVES) <= set(ScheduleUpdate.model_fields)


@pytest.fixture
def enum_world(tmp_path, monkeypatch):
    import services.schedule_store as store

    monkeypatch.setattr(store, "STORE_PATH", tmp_path / "schedules.json")
    monkeypatch.setattr(store, "_mongo_backend", lambda: None)
    # A contract binding needs a signed contract; the bind itself is what is checked here.
    monkeypatch.setattr(store, "assert_schedule_run_allowed", lambda s: {
        "contract_id": s.contract_id, "require_signed_contract": s.require_signed_contract})
    return store


def _request_of(doc: dict) -> dict:
    from services.schedule_runner import build_schedule_request
    from services.schedule_store import PipelineSchedule

    sched = PipelineSchedule.from_dict(doc)
    request = build_schedule_request(sched, _CONNS[sched.source_connector_id],
                                     _CONNS[sched.dest_connector_id])
    out = dataclasses.asdict(request)
    out.pop("triggered_by", None)  # names the schedule, not a setting
    return out


@pytest.mark.parametrize("field", sorted(_RUN_SAMPLES))
def test_every_run_field_round_trips_create_store_get_and_reaches_the_run(enum_world, field):
    """create body -> stored schedule -> GET -> the run's TransferRequest, field by field."""
    from src.routers.schedules_router import ScheduleCreate, ScheduleResponse
    from services.schedule_store import PipelineSchedule

    value, context = _RUN_SAMPLES[field]
    body = ScheduleCreate.model_validate(
        {k: v for k, v in {**_BASE, **context, field: value}.items() if k != "id"})
    assert getattr(body, field) == value, f"{field}: the request model changed it"
    doc = {**_BASE, **context, **body.model_dump(include={field})}
    stored = PipelineSchedule.from_dict(PipelineSchedule.from_dict(doc).to_dict())
    assert getattr(stored, field) == value, f"{field}: not persisted"
    got = ScheduleResponse.from_schedule(stored).model_dump()
    assert got[field] == value, f"{field}: GET does not return it"
    baseline = _request_of({**_BASE, **context})
    changed = _request_of(doc)
    assert changed != baseline, f"{field}={value!r} does not reach the run request"


@pytest.mark.parametrize("field", sorted(_SCHEDULE_ONLY - {"interval_preset"} | _COMPILED))
def test_every_schedule_setting_round_trips_create_store_get(enum_world, field):
    from src.routers.schedules_router import ScheduleCreate, ScheduleResponse
    from services.schedule_store import PipelineSchedule

    samples = {
        "name": "renamed", "description": "nightly orders for finance", "interval": "weekly", "cron": "5 4 * * *", "timezone": "Europe/Paris",
        "enabled": False, "max_retries": 3, "retry_backoff_seconds": 120, "notify_on_failure": False,
        "notify_on_success": True, "wait_for_verification": False, "verification_snapshot": True,
        "verification_snapshot_max_minutes": 15, "verification_queue_wait_minutes": 5,
        "transform_recipe_id": "recipe-1", "transform_recipe_version": 2,
        "transform_recipe_version_mode": "follow", "transform_recipe_params": {"k": "v"},
    }
    value = samples[field]
    body = ScheduleCreate.model_validate({k: v for k, v in {**_BASE, field: value}.items() if k != "id"})
    doc = {**_BASE, **body.model_dump(include={field})}
    stored = PipelineSchedule.from_dict(PipelineSchedule.from_dict(doc).to_dict())
    assert getattr(stored, field) == value
    assert ScheduleResponse.from_schedule(stored).model_dump()[field] == value


# --- Existing schedules saved while the filter was dropped: flagged, not guessed ---


def test_a_schedule_saved_before_filters_were_kept_is_flagged_until_its_filter_is_stated(
    tmp_path, monkeypatch
):
    src, dst, _ = _world(tmp_path, monkeypatch)
    from services import schedule_store as store
    from services.schedule_request_fields import SOURCE_FILTER_NOT_RECORDED_NOTE

    client = _client()
    sid = client.post("/schedules/", json=_body(src, dst, "legacy")).json()["id"]
    rows = store._load_all()
    for i, s in enumerate(rows):
        if s.id == sid:
            legacy = s.to_dict()
            legacy.pop("source_filter")
            legacy.pop("source_filter_recorded")
            rows[i] = store.PipelineSchedule.from_dict(legacy)
    store._save_all(rows)

    got = client.get(f"/schedules/{sid}").json()
    assert got["source_filter_recorded"] is False
    assert got["source_filter_note"] == SOURCE_FILTER_NOT_RECORDED_NOTE
    # A bookkeeping write (a run, a cadence edit) does not clear the flag.
    assert client.patch(f"/schedules/{sid}", json={"interval": "hourly"}).status_code == 200
    assert client.get(f"/schedules/{sid}").json()["source_filter_recorded"] is False
    from services.gitops_manifest import schedule_spec

    assert "source_filter" not in schedule_spec(store.get_schedule(sid)), "unknown is not 'none'"

    stated = client.patch(f"/schedules/{sid}", json={"source_filter": {}})
    assert stated.status_code == 200
    assert stated.json()["source_filter_recorded"] is True and stated.json()["source_filter_note"] == ""


# --- The approval binding names the filter ---


def _approve(dst, dest_table: str, source_filter: dict, decision: str) -> None:
    from services.validate_approvals import binding_of, record_validate

    record_validate({"proof_bundle": {"decision_artifact_hash": decision}}, workspace_id="",
                    binding=binding_of({}, [], table=dest_table, connector_id=dst.id,
                                       source_filter=source_filter))


def test_a_stamp_approved_with_a_filter_refuses_a_schedule_saved_without_it(tmp_path, monkeypatch):
    """QA's plan carried id ne 7; a schedule saved without it must refuse, not run unfiltered."""
    src, dst, _ = _world(tmp_path, monkeypatch)
    decision = "a" * 64
    _approve(dst, "st1", ID_NE_7, decision)
    client = _client()
    resp = client.post("/schedules/", json=_body(src, dst, "st1",
                                                 approved_decision_artifact_hash=decision))
    assert resp.status_code == 422, resp.text
    assert resp.json()["error"]["code"] == "SCHEDULE_SOURCE_FILTER_REFUSED"
    other = client.post("/schedules/", json=_body(src, dst, "st1", source_filter=ID_NE_8,
                                                  approved_decision_artifact_hash=decision))
    assert other.status_code == 422, other.text
    # The filter Validate approved passes this check (the stamp is then judged as before).
    same = client.post("/schedules/", json=_body(src, dst, "st1", source_filter=ID_NE_7,
                                                 approved_decision_artifact_hash=decision))
    assert same.status_code == 201, same.text


def test_binding_and_stamp_verification_name_the_filter():
    from services.validate_approvals import _binding_matches, binding_of

    plain = binding_of({}, [], table="t", connector_id="c")
    assert "row_filter" not in plain  # one-shot Execute bindings are unchanged
    filtered = binding_of({}, [], table="t", connector_id="c", source_filter=ID_NE_7)
    unfiltered = binding_of({}, [], table="t", connector_id="c", source_filter={})
    assert filtered["row_filter"] and unfiltered["row_filter"] == ""
    assert _binding_matches(filtered, filtered)
    assert not _binding_matches(filtered, unfiltered)
    assert not _binding_matches(unfiltered, filtered)
    # An approval recorded before filters were bound vouches for an unfiltered read only.
    legacy = {"connector_id": "c", "table": "t", "streams": []}
    assert _binding_matches(legacy, unfiltered)
    assert not _binding_matches(legacy, filtered)
    assert _binding_matches(legacy, plain)


def test_a_filter_edit_drops_a_stamp_validate_did_not_approve_for_it(tmp_path, monkeypatch):
    src, dst, _ = _world(tmp_path, monkeypatch)
    from services import schedule_store as store

    sid = _client().post("/schedules/", json=_body(src, dst, "st2", source_filter=ID_NE_7)).json()["id"]
    from services.schedule_decision_stamp import replay_decision_hashes

    rows = store._load_all()
    for i, s in enumerate(rows):
        if s.id == sid:
            # A stamp Execute accepts for these rows, kept across edits that do not move them.
            stamp = sorted(replay_decision_hashes(s.to_dict()))[0]
            rows[i] = store.PipelineSchedule.from_dict(
                {**s.to_dict(), "approved_decision_artifact_hash": stamp})
    store._save_all(rows)
    kept = store.update_schedule(sid, {"interval": "hourly"})
    assert kept.approved_decision_artifact_hash == stamp
    warnings: list[str] = []
    updated = store.update_schedule(sid, {"source_filter": ID_NE_8}, warnings=warnings)
    assert updated.source_filter == ID_NE_8
    assert updated.approved_decision_artifact_hash == ""
    assert store.FILTER_EDIT_STAMP_DROPPED in warnings


# --- AC-4: the proof compares with the filtered source, so a leaked row fails ---


def test_ladder_source_reread_is_the_filtered_source_and_a_leaked_row_fails():
    from services.verification_ladder import run_five_layer_verification
    from src.transfer.proof_source_reader import filtered_source_reread

    table = [{"id": i, "name": f"n{i}"} for i in range(1, 11)]
    seen: list[list[str]] = []

    def read(cols):
        seen.append(list(cols))
        return [{c: r[c] for c in cols} for r in table]

    kept = filtered_source_reread({"source_filter": {"column": "id", "op": "ne", "value": 7}},
                                   "sqlite", ["name"], read)
    assert seen == [["name", "id"]], "the filter column is read, then projected away"
    assert len(kept) == 9 and all(set(r) == {"name"} for r in kept)

    source = [r for r in table if r["id"] != 7]
    clean = run_five_layer_verification(
        source_rows=source, target_rows=source, columns=["id", "name"], pk_column="id",
        source_row_count=10, target_row_count=9, rows_source_filtered=1)
    assert clean["passed"] is True
    leaked = run_five_layer_verification(
        source_rows=source, target_rows=table, columns=["id", "name"], pk_column="id",
        source_row_count=10, target_row_count=10, rows_source_filtered=1)
    assert leaked["passed"] is False
