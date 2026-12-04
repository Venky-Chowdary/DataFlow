"""DW-D442 review round 4 (of b4a4db5ea): the reviewer's probes, as regression tests.

* BLOCKER — a filter column named ``CODE`` beside a mapped ``code`` was folded
  onto ``code`` at save (and by the destination audit): on PostgreSQL those are
  two columns, so the run copied the rows of the wrong one, green. Binding now
  resolves exact names against mappings, recorded schema and catalog, folds
  case only when exactly one column matches, and refuses an ambiguous name.
* MED — the audit skipped the whole measurement when any copy of the filter
  column was rewritten; it now measures through a verbatim copy when there is one.
* LOWs — equivalent filter spellings are one approval; a plan's approval with a
  filtered run says what to do; GitOps apply binds the filter as REST does.

Live PostgreSQL cases are in ``test_d442_schedule_source_filter_live.py``.
"""

from __future__ import annotations

import pytest

from tests.test_d442_review_round2 import ID_NE_7, _body, _client, _ids, _run_doc, _world


def _approval(tmp_path, monkeypatch, validated_filter, *, legacy=False, plan_id=""):
    from types import SimpleNamespace

    import services.validate_approvals as approvals
    from services.validate_approvals import binding_of, record_validate

    monkeypatch.setattr(approvals, "_collection", lambda: None)
    monkeypatch.setattr(approvals, "_path", lambda: tmp_path / "va.json")
    decision = "c" * 64
    if legacy:
        binding = binding_of({}, [], table="t", connector_id="d")
    else:
        binding = binding_of({}, [], table="t", connector_id="d", source_filter=validated_filter)
    record_validate({"proof_bundle": {"decision_artifact_hash": decision}}, workspace_id="", binding=binding,
                    plan_id=plan_id)

    def request(source_filter):
        return SimpleNamespace(approved_decision_artifact_hash=decision, approved_ddl_identity_hash="",
                               destination=SimpleNamespace(table="t", connector_id="d"), stream_contracts=[],
                               source_filter=source_filter)

    return request


# ------------------------------------------------- LOW 1: one filter, several spellings

EQUIV = {
    "reordered_alias": {"value": 7, "op": "!=", "column": "id"},
    "field_key": {"field": "id", "op": "ne", "value": 7},
    "operator_key": {"column": "id", "operator": "ne", "value": 7},
    "and_of_one": {"and": [{"column": "id", "op": "ne", "value": 7}]},
    "or_of_one_field_operator": {"or": [{"field": "id", "operator": "<>", "value": 7}]},
}


@pytest.mark.parametrize("name", sorted(EQUIV))
def test_equivalent_filter_spelling_executes(tmp_path, monkeypatch, name):
    from services.validate_approvals import assert_execute_approved

    request = _approval(tmp_path, monkeypatch, ID_NE_7)
    assert_execute_approved(request(EQUIV[name]))


@pytest.mark.parametrize("name", sorted(EQUIV))
def test_equivalent_spellings_have_one_identity(name):
    from services.schedule_request_fields import filter_identity_spec, source_filter_digest

    assert filter_identity_spec(EQUIV[name]) == ID_NE_7
    assert source_filter_digest(EQUIV[name]) == source_filter_digest(ID_NE_7)


def test_a_different_filter_still_has_another_identity():
    from services.schedule_request_fields import source_filter_digest

    assert source_filter_digest({"column": "id", "op": "ne", "value": 8}) != source_filter_digest(ID_NE_7)
    assert source_filter_digest({"and": [ID_NE_7, {"column": "id", "op": "ne", "value": 8}]}) != \
        source_filter_digest(ID_NE_7)


def test_a_node_with_op_and_operator_keeps_the_operator_the_run_evaluates():
    """Two spellings of one operator are one filter (round 5 refuses two different ones)."""
    from services.row_filter import apply_row_filter
    from services.schedule_request_fields import filter_identity_spec

    both = {"column": "id", "op": "!=", "operator": "ne", "value": 7}
    rows = [{"id": 6}, {"id": 7}, {"id": 8}]
    assert filter_identity_spec(both) == ID_NE_7
    assert apply_row_filter(rows, both) == apply_row_filter(rows, filter_identity_spec(both))


@pytest.mark.parametrize("sent", ["none", "filtered"])
def test_legacy_unbound_approval_vouches_for_an_unfiltered_run_only(tmp_path, monkeypatch, sent):
    from services.validate_approvals import assert_execute_approved

    request = _approval(tmp_path, monkeypatch, None, legacy=True)
    if sent == "none":
        assert_execute_approved(request({}))
    else:
        with pytest.raises(Exception):
            assert_execute_approved(request(dict(ID_NE_7)))


# ------------------------------------------------- LOW 2: a plan's approval and a filter


def test_a_plans_approval_with_a_filtered_run_names_what_to_do(tmp_path, monkeypatch):
    from types import SimpleNamespace

    import services.transfer_plan_store as plans
    from services.validate_approvals import assert_execute_approved

    request = _approval(tmp_path, monkeypatch, {}, plan_id="plan_1")
    monkeypatch.setattr(plans, "get_plan",
                        lambda pid: SimpleNamespace(workspace_id="", preflight_runs=[{"run_id": "pf"}]))
    with pytest.raises(Exception) as err:
        assert_execute_approved(request(dict(ID_NE_7)), plan_id="plan_1")
    message = err.value.detail["message"]
    assert "plan's Validate reads the source without a row filter" in message
    assert "POST /preflight/run" in message
    assert "Validate again with this one" not in message
    assert_execute_approved(request({}), plan_id="plan_1")


# ------------------------------------------------- BLOCKER: case twins at save


def _catalog(monkeypatch, *names):
    import services.upsert_key_door as door

    monkeypatch.setattr(door, "read_source_catalog", lambda *a, **k: {"columns": [{"name": n} for n in names]})


def test_bind_prefers_the_catalogs_exact_column_over_a_mapped_case_twin(monkeypatch):
    """Catalog has ``code`` and ``CODE``; only ``code`` is mapped; the filter names ``CODE``."""
    from services.schedule_filter_binding import bind_schedule_filter

    _catalog(monkeypatch, "id", "code", "CODE")
    bound = bind_schedule_filter({"source_connector_id": "c", "source_table": "t",
                                  "mappings": [{"source": "id", "target": "id"},
                                               {"source": "code", "target": "code"}],
                                  "source_filter": {"column": "CODE", "op": "eq", "value": "x"}})
    assert bound == {"column": "CODE", "op": "eq", "value": "x"}


def test_bind_refuses_a_name_two_case_twins_match(monkeypatch):
    from services.schedule_filter_binding import bind_schedule_filter
    from services.schedule_mapping_contract import SchedulePlanBlocked

    _catalog(monkeypatch, "id", "code", "CODE")
    with pytest.raises(SchedulePlanBlocked) as err:
        bind_schedule_filter({"source_connector_id": "c", "source_table": "t",
                              "mappings": [{"source": "id", "target": "id"}],
                              "source_filter": {"column": "Code", "op": "eq", "value": "x"}})
    assert err.value.status_code == 422
    message = str(err.value)
    assert "Code (matches CODE, code)" in message and "differ only in letter case" in message


def test_bind_folds_case_when_exactly_one_column_matches(monkeypatch):
    from services.schedule_filter_binding import bind_schedule_filter

    _catalog(monkeypatch, "id", "code")
    bound = bind_schedule_filter({"source_connector_id": "c", "source_table": "t", "mappings": [],
                                  "source_filter": {"field": "CODE", "operator": "=", "value": "x"}})
    assert bound == {"column": "code", "op": "eq", "value": "x"}


def test_an_exact_mapped_name_needs_no_catalog_read(monkeypatch):
    import services.upsert_key_door as door
    from services.schedule_filter_binding import bind_schedule_filter

    monkeypatch.setattr(door, "read_source_catalog", lambda *a, **k: pytest.fail("catalog read"))
    assert bind_schedule_filter({"source_connector_id": "c", "source_table": "t",
                                 "mappings": [{"source": "id", "target": "id"}],
                                 "source_filter": {"and": [ID_NE_7]}}) == ID_NE_7


# ------------------------------------------------- BLOCKER: case twins in the audit


def test_the_audit_never_folds_a_filter_column_onto_a_mapped_twin():
    """The run read ``CODE`` (recorded); only ``code`` is copied: not measured, never judged on ``code``."""
    from services.filter_destination_audit import measure

    rows = [{"id": i, "code": "x" if i <= 5 else "y"} for i in range(6, 11)]
    out = measure(rows, source_filter={"column": "CODE", "op": "eq", "value": "x"},
                  mappings=[{"source": "id", "target": "id"}, {"source": "code", "target": "code"}],
                  target_cols=["id", "code"], key_cols=["id"], overwrite=True,
                  read_as={"CODE": "CODE"})
    assert out == {"measured": False, "reason": "filter_column_not_copied", "unmapped_columns": ["CODE"]}


def test_the_audit_without_a_record_folds_only_a_unique_match():
    """Round 6: with no read record the audit never folds (CODE could have been an
    uncopied twin); it measures an exact name and reports a folded one not measured."""
    from services.filter_destination_audit import measure

    rows = [{"id": 7, "code": "x"}]
    folded = measure(rows, source_filter={"column": "CODE", "op": "eq", "value": "x"},
                     mappings=[{"source": "id", "target": "id"}, {"source": "code", "target": "code"}],
                     target_cols=["id", "code"], key_cols=["id"], overwrite=True)
    assert folded == {"measured": False, "reason": "filter_column_read_unknown", "unidentified_columns": ["CODE"]}
    exact = measure(rows, source_filter={"column": "code", "op": "eq", "value": "x"},
                    mappings=[{"source": "id", "target": "id"}, {"source": "code", "target": "code"}],
                    target_cols=["id", "code"], key_cols=["id"], overwrite=True)
    assert exact["measured"] is True and exact["rows_outside_filter"] == 0
    twins = measure(rows, source_filter={"column": "Code", "op": "eq", "value": "x"},
                    mappings=[{"source": "id", "target": "id"}, {"source": "code", "target": "code"},
                              {"source": "CODE", "target": "code_2"}],
                    target_cols=["id", "code", "code_2"], key_cols=["id"], overwrite=True)
    assert twins["measured"] is False and twins["unidentified_columns"] == ["Code"]


@pytest.mark.parametrize("buffered_cols,expect", [
    # The run's rows carry both twins: the filter read the exact CODE, which is not copied.
    (("id", "code", "CODE"), {"measured": False, "unmapped_columns": ["CODE"]}),
    # Only ``code`` exists: the filter folded onto it, and the audit measures it there.
    (("id", "code"), {"measured": True, "rows_outside_filter": 0}),
])
def test_without_a_recorded_read_the_audit_judges_the_column_the_buffered_rows_held(buffered_cols, expect):
    """A buffered (non page) read records nothing; the audit applies the filter's
    own rule to the rows that run read instead of folding onto a copied twin."""
    from services.filter_destination_audit import AUDIT_KEY, audit_filtered_destination

    records = [{c: (i if c == "id" else "x") for c in buffered_cols} for i in range(1, 4)]
    out = audit_filtered_destination(
        {"passed": True}, dest_summary={"source_filter": {"column": "CODE", "op": "eq", "value": "x"}},
        target_rows=[{"id": i, "code": "x"} for i in range(1, 4)],
        mappings=[{"source": "id", "target": "id"}, {"source": "code", "target": "code"}],
        target_cols=["id", "code"], key_cols=["id"], sync_mode="full_refresh_overwrite",
        dest_engine="postgresql", records=records,
    )
    audit = out[AUDIT_KEY]
    assert {k: audit.get(k) for k in expect} == expect
    assert out["passed"] is True


def test_the_db_page_reader_records_the_column_each_filter_column_read():
    from types import SimpleNamespace

    from src.transfer.stream_db_page import SOURCE_FILTER_COLUMNS, _source_filter_types

    summary: dict = {}
    run = SimpleNamespace(
        cfg=SimpleNamespace(schema={"id": "integer", "code": "text", "CODE": "text", "qty": "integer"},
                            source_filter={"and": [{"column": "CODE", "op": "eq", "value": "x"},
                                                   {"column": "QTY", "op": "gt", "value": 1},
                                                   {"column": "Code", "op": "ne", "value": "y"}]}),
        tally=SimpleNamespace(dest_summary=summary))
    _source_filter_types(run)
    assert summary[SOURCE_FILTER_COLUMNS] == {"CODE": "CODE", "QTY": "qty", "Code": ""}


# ------------------------------------------------- MED: measure through a verbatim copy


CITY_NE_C7 = {"column": "city", "op": "ne", "value": "c7"}


def _declare_city_filter_not_applied(monkeypatch):
    import src.transfer.engine as engine_mod

    real = engine_mod.stamp_run_proof_context

    def _fake(dest_summary, request):
        real(dest_summary, request)
        if isinstance(dest_summary, dict):
            dest_summary["source_filter"] = dict(CITY_NE_C7)

    monkeypatch.setattr(engine_mod, "stamp_run_proof_context", _fake)


@pytest.mark.parametrize("shape", ["plain", "identity_none", "plain_plus_derived", "derived_first", "upper_only"])
def test_keyed_leak_with_filter_column_mapping_shapes(tmp_path, monkeypatch, shape):
    """An upsert that wrote city c7 though its filter excludes it. Every shape with
    a verbatim copy of ``city`` fails the run; ``upper_only`` has none, so the
    audit says it could not measure the filter column instead of judging ``C7``."""
    src, dst, dst_db = _world(tmp_path, monkeypatch)
    from tests.test_d422_schedule_save_enforces_plan_blockers import _assigned

    maps = _assigned()
    city = next(m for m in maps if m["source"] == "city")
    if shape == "identity_none":
        city["transform"] = "none"
    if shape in ("plain_plus_derived", "derived_first"):
        derived = {**city, "target": "city_up", "transform": "upper", "transform_override": True}
        if shape == "derived_first":
            maps.insert(0, derived)
        else:
            maps.append(derived)
    if shape == "upper_only":
        city["transform"] = "upper"
        city["transform_override"] = True
    _declare_city_filter_not_applied(monkeypatch)
    resp = _client().post("/schedules/", json=_body(src, dst, "lk", sync_mode="upsert", mappings=maps))
    assert resp.status_code == 201, resp.text
    doc = _run_doc(resp.json()["id"])
    rec = doc.get("reconciliation") or {}
    audit = rec.get("source_filter_audit") or {}
    if shape == "upper_only":
        assert audit == {**audit, "measured": False, "reason": "filter_column_rewritten",
                         "rewritten_columns": ["city"]}
        assert any("were not checked against the row filter" in w for w in rec.get("warnings") or [])
        return
    assert doc.get("status") != "completed", "this run wrote c7 outside its filter and is green"
    assert audit.get("written_by_this_run") == 1, audit
    assert [str(k["id"]) for k in audit["sample_keys_written_by_this_run"]] == ["7"]


def test_measure_uses_the_verbatim_copy_beside_a_rewritten_one():
    from services.filter_destination_audit import measure

    mappings = [{"source": "id", "target": "id"},
                {"source": "city", "target": "city_up", "transform": "upper"},
                {"source": "city", "target": "city"}]
    out = measure([{"id": 7, "city": "c7", "city_up": "C7"}, {"id": 8, "city": "c8", "city_up": "C8"}],
                  source_filter=CITY_NE_C7, mappings=mappings, target_cols=["id", "city", "city_up"],
                  key_cols=["id"], overwrite=True)
    assert out["measured"] is True and out["written_by_this_run"] == 1


# ------------------------------------------------- written_ids and the ladder note


def test_written_ids_that_do_not_cover_the_rows_written_attribute_only_what_they_list():
    """A writer that listed only inserts (8) while rows_written counts the update of
    7 as well: 8 is this run's; 7 is not blamed on an earlier run."""
    from services.filter_destination_audit import _written_by_run

    target = [{"id": 1, "city": "c1"}, {"id": 7, "city": "c7"}, {"id": 8, "city": "c8"}]
    fn = _written_by_run(None, None, ["id"], [], {"written_ids": ["8"], "rows_written": 2}, target)
    assert fn({"id": 8}) is True and fn({"id": 7}) is None


def test_ladder_exit_note_when_over_budget():
    from services.filter_destination_audit import note_not_run

    out = note_not_run({"passed": True, "message": "Row fidelity verified"}, {"source_filter": ID_NE_7},
                       "over_budget")
    assert out["source_filter_audit"]["measured"] is False
    assert any("(over_budget)" in w for w in out["warnings"])


# ------------------------------------------------- LOW 3: GitOps and direct store saves


def _apply_with_filter(sid: str, source_filter: dict) -> list[dict]:
    from services.gitops_manifest import apply_manifest, build_dataflow_manifest

    manifest = build_dataflow_manifest(include_contracts=False)
    for resource in manifest["resources"]:
        spec = resource.get("spec") or {}
        if resource.get("kind") == "PipelineSchedule" and spec.get("id") == sid:
            spec["source_filter"] = source_filter
    return apply_manifest(manifest).get("results", [])


def test_gitops_apply_binds_the_filter_to_the_sources_column(tmp_path, monkeypatch):
    src, dst, dst_db = _world(tmp_path, monkeypatch)
    from services import schedule_store as store

    sid = _client().post("/schedules/", json=_body(src, dst, "gx3", sync_mode="upsert")).json()["id"]
    results = _apply_with_filter(sid, {"column": "ID", "op": "!=", "value": 7})
    assert [r.get("ok") for r in results if r.get("kind") == "PipelineSchedule"] == [True], results
    assert store.get_schedule(sid).source_filter == ID_NE_7
    doc = _run_doc(sid)
    assert doc.get("status") == "completed", doc.get("error")
    assert 7 not in _ids(dst_db, "gx3")


def test_gitops_apply_refuses_an_unknown_filter_column(tmp_path, monkeypatch):
    src, dst, _ = _world(tmp_path, monkeypatch)
    from services import schedule_store as store

    sid = _client().post("/schedules/", json=_body(src, dst, "gx4", sync_mode="upsert")).json()["id"]
    results = _apply_with_filter(sid, {"column": "region", "op": "eq", "value": "eu"})
    mine = [r for r in results if r.get("kind") == "PipelineSchedule"]
    assert [r.get("ok") for r in mine] == [False], results
    assert "region" in str(mine[0])
    assert store.get_schedule(sid).source_filter == {}


def test_store_created_case_mismatched_filter_runs(tmp_path, monkeypatch):
    """A direct store save is not bound; the run still matches ``ID`` to the one ``id``."""
    src, dst, dst_db = _world(tmp_path, monkeypatch)
    from services import schedule_store as store

    s = store.create_schedule(_body(src, dst, "gx2", sync_mode="upsert",
                                    source_filter={"column": "ID", "op": "!=", "value": 7}))
    doc = _run_doc(s.id)
    assert doc.get("status") == "completed", doc.get("error")
    assert 7 not in _ids(dst_db, "gx2")


# ------------------------------------------------- the reviewer's echo / stamp probes


def test_fidelity_campaign_is_not_writable_by_a_patch(tmp_path, monkeypatch):
    src, dst, _ = _world(tmp_path, monkeypatch)
    client = _client()
    sid = client.post("/schedules/", json=_body(src, dst, "fc")).json()["id"]
    out = client.patch(f"/schedules/{sid}", json={"fidelity_campaign": {"cycles": 99}})
    from services import schedule_store as store

    assert out.status_code == 422
    assert not store.get_schedule(sid).fidelity_campaign


def test_studio_fetch_failure_unfiltered_validate_cannot_persist_stamp(tmp_path, monkeypatch):
    """Studio's replay filter fetch failed -> Validate recorded row_filter "" -> the
    pre-Execute persist (PATCH with the stamp) is refused."""
    src, dst, _ = _world(tmp_path, monkeypatch)
    from services.validate_approvals import binding_of, record_validate

    client = _client()
    sid = client.post("/schedules/", json=_body(src, dst, "sf", source_filter=ID_NE_7)).json()["id"]
    decision = "d" * 64
    record_validate({"proof_bundle": {"decision_artifact_hash": decision}}, workspace_id="",
                    binding=binding_of({}, [], table="sf", connector_id=dst.id, source_filter={}))
    out = client.patch(f"/schedules/{sid}", json={"approved_decision_artifact_hash": decision})
    assert out.status_code == 422
