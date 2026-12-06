"""DW-D442 review round 5 (of 53fcb3d36): false refusals, as regression tests.

* MED — binding looked for case twins across mapping sources, recorded schema
  and catalog together, so one column spelled ``code`` by the mapping and
  ``CODE`` by Oracle's catalog made ``Code`` "ambiguous". Twins are now judged
  within the catalog alone; mapped and recorded names count only as exact hits.
* MED — a MongoDB catalog is the first documents' fields, so a filter on a
  sparse field was refused as "does not have". A sampled catalog keeps an
  unknown name as sent; the audit reports it not measured, never a leak.
* LOW — a node whose ``op``/``operator`` (or ``column``/``field``) disagree is
  refused at save, Validate and Execute: the evaluator and the SQL pushdown
  read different aliases first.
* LOW — Pilot bound ``code`` to ``CODE`` when the source has both; it now
  binds by the run's own rule (exact, else a unique case-fold).
* The Validate sample and Pilot preview apply the filter with the source engine.
"""

from __future__ import annotations

import pytest

from tests.test_d442_review_round2 import _body, _client, _world


def _catalog(monkeypatch, cols, *, authority=None):
    import services.upsert_key_door as door

    info = {"columns": [{"name": c} for c in cols]}
    if authority:
        info["schema_authority"] = {c: authority for c in cols}
    monkeypatch.setattr(door, "read_source_catalog", lambda *a, **k: info)


def _bind(mapped, column, *, schema=None, connector_id="c"):
    from services.schedule_filter_binding import bind_schedule_filter

    payload = {"source_connector_id": connector_id, "source_table": "t",
               "mappings": [{"source": m, "target": m.lower()} for m in mapped],
               "source_filter": {"column": column, "op": "eq", "value": "x"}}
    if schema:
        payload["source_schema"] = schema
    return bind_schedule_filter(payload)


def _refused(fn):
    from services.schedule_mapping_contract import SchedulePlanBlocked

    with pytest.raises(SchedulePlanBlocked) as caught:
        fn()
    return caught.value


# ------------------------------------------------- MED: twins judged within the catalog

BINDS = {
    # name: (catalog, mapped sources, recorded schema, filter column, bound column)
    "oracle_upper_catalog_lower_mappings": (["ID", "CODE"], ["id", "code"], None, "Code", "CODE"),
    "oracle_exact_upper": (["ID", "CODE"], ["id", "code"], None, "CODE", "CODE"),
    "oracle_exact_mapped_lower": (["ID", "CODE"], ["id", "code"], None, "code", "code"),
    "snowflake_upper_catalog": (["ID", "REGION", "CODE"], ["id", "region"], None, "Code", "CODE"),
    "mysql_mappings_upper_ddl_lower": (["id", "code"], ["ID", "CODE"], None, "Code", "code"),
    "mysql_mapping_exact": (["id", "code"], ["ID", "CODE"], None, "CODE", "CODE"),
    "recorded_schema_upper_mappings_lower": (["id", "code"], ["id", "code"],
                                             {"ID": "INTEGER", "CODE": "TEXT"}, "Code", "code"),
    "recorded_schema_upper_oracle_catalog": (["ID", "CODE"], ["id", "code"],
                                             {"ID": "NUMBER", "CODE": "VARCHAR2"}, "Code", "CODE"),
    "pg_twin_exact_upper": (["id", "code", "CODE"], ["id", "code"], None, "CODE", "CODE"),
    "pg_twin_exact_lower": (["id", "code", "CODE"], ["id", "code"], None, "code", "code"),
}


@pytest.mark.parametrize("case", sorted(BINDS))
def test_one_column_spelled_twice_is_not_a_twin(monkeypatch, case):
    catalog, mapped, schema, column, want = BINDS[case]
    _catalog(monkeypatch, catalog)
    assert _bind(mapped, column, schema=schema) == {"column": want, "op": "eq", "value": "x"}


def test_real_catalog_twins_are_still_refused_with_both_candidates(monkeypatch):
    _catalog(monkeypatch, ["id", "code", "CODE"])
    exc = _refused(lambda: _bind(["id", "code"], "Code"))
    assert exc.status_code == 422 and "Code (matches CODE, code)" in exc.message


# ------------------------------------------------- MED: sparse document fields


@pytest.mark.parametrize("how", ["stamped_sampled", "saved_document_connector"])
def test_a_field_the_document_sample_lacks_is_kept_as_sent(tmp_path, monkeypatch, how):
    connector_id = "c"
    if how == "stamped_sampled":
        _catalog(monkeypatch, ["_id", "name"], authority="sampled")
    else:
        from services.connector_store import create_connector
        from tests.test_mx324_parked_schedule_releases_claim import _isolate

        _isolate(tmp_path, monkeypatch)
        connector_id = create_connector({"name": "M", "type": "mongodb", "role": "source", "workspace_id": "",
                                         "host": "127.0.0.1", "port": 27017, "database": "d"}).id
        _catalog(monkeypatch, ["_id", "name"])
    assert _bind(["_id", "name"], "tier", connector_id=connector_id) == {"column": "tier", "op": "eq",
                                                                          "value": "x"}


def test_a_relational_catalog_still_refuses_an_unknown_column(monkeypatch):
    _catalog(monkeypatch, ["id", "name"], authority="declared")
    exc = _refused(lambda: _bind(["id", "name"], "tier"))
    assert exc.status_code == 422 and "does not have" in exc.message


def test_the_audit_of_a_sparse_field_it_was_not_shown_is_not_a_leak():
    from services.filter_destination_audit import AUDIT_KEY, audit_filtered_destination

    spec = {"column": "tier", "op": "eq", "value": "gold"}
    rows = [{"id": i, "name": f"n{i}"} for i in range(101, 111)]
    out = audit_filtered_destination(
        {"passed": True}, dest_summary={"source_filter": spec}, target_rows=rows,
        mappings=[{"source": "_id", "target": "id"}, {"source": "name", "target": "name"}],
        target_cols=["id", "name"], key_cols=["id"], sync_mode="full_refresh_overwrite",
        dest_engine="postgresql", source_engine="mongodb",
        records=[{"_id": i, "name": f"n{i}", "tier": "gold"} for i in range(101, 111)],
    )
    assert out["passed"] is True
    assert out[AUDIT_KEY]["measured"] is False and out[AUDIT_KEY]["reason"] == "filter_column_not_copied"
    # Copied, every written document carries the field: measured, nothing outside.
    copied = audit_filtered_destination(
        {"passed": True}, dest_summary={"source_filter": spec},
        target_rows=[{**r, "tier": "gold"} for r in rows],
        mappings=[{"source": "_id", "target": "id"}, {"source": "name", "target": "name"},
                  {"source": "tier", "target": "tier"}],
        target_cols=["id", "name", "tier"], key_cols=["id"], sync_mode="full_refresh_overwrite",
        dest_engine="postgresql", source_engine="mongodb",
    )
    assert copied["passed"] is True and copied[AUDIT_KEY]["rows_outside_filter"] == 0


# ------------------------------------------------- LOW: aliases that disagree

CONFLICTS = {
    "op_vs_operator": {"column": "id", "op": "eq", "operator": "ne", "value": 7},
    "column_vs_field": {"column": "id", "field": "name", "op": "eq", "value": 7},
    "nested": {"and": [{"column": "id", "op": "gt", "value": 1},
                       {"column": "id", "op": "=", "operator": "!=", "value": 7}]},
}


@pytest.mark.parametrize("case", sorted(CONFLICTS))
def test_aliases_that_disagree_are_refused_before_a_read(case):
    from services.row_filter import canonical_filter_spec
    from services.source_filter_gate import route_request_gates, source_filter_refusal

    spec = CONFLICTS[case]
    with pytest.raises(ValueError, match="two (operators|columns)"):
        canonical_filter_spec(dict(spec))
    # Save and Execute (request_refusal) ask source_filter_refusal; Validate the route gates.
    assert "two " in source_filter_refusal(dict(spec), "full_refresh_overwrite")
    assert any("two " in str(g) for g in route_request_gates(None, "full_refresh_overwrite", dict(spec)))


def test_a_schedule_with_disagreeing_aliases_is_not_saved(tmp_path, monkeypatch):
    src, dst, _ = _world(tmp_path, monkeypatch)
    resp = _client().post("/schedules/", json=_body(src, dst, "conflict",
                                                    source_filter=CONFLICTS["op_vs_operator"]))
    assert resp.status_code == 422 and "two operators" in resp.text


def test_aliases_that_agree_are_kept_and_compile_as_the_evaluator_reads():
    from services.cdc_snapshot_filter import compile_snapshot_filter_sql, normalize_snapshot_filter
    from services.row_filter import apply_row_filter, canonical_filter_spec

    canon = canonical_filter_spec({"column": "id", "field": "id", "op": "!=", "operator": "ne", "value": 7})
    assert canon == {"column": "id", "field": "id", "op": "ne", "operator": "ne", "value": 7}
    kept = sorted(r["id"] for r in apply_row_filter([{"id": i} for i in range(1, 11)], canon))
    assert kept == [1, 2, 3, 4, 5, 6, 8, 9, 10]
    sql, params = compile_snapshot_filter_sql(normalize_snapshot_filter(dict(canon)), dialect="postgresql",
                                              quote_char='"')
    assert (sql, list(params)) == ('"id" <> %s', [7])


# ------------------------------------------------- LOW: Pilot binds by the run's rule


@pytest.mark.parametrize("column,want", [("code", "code"), ("CODE", "CODE"), ("Code", None)])
def test_pilot_binds_a_filter_column_exact_else_unique_fold(column, want):
    from src.ai.copilot.transfer_tools import _ground_data_rules

    out, err = _ground_data_rules(source_filter={"column": column, "op": "eq", "value": "x"}, upsert_key="",
                                  dedupe_key="", source_columns=["id", "code", "CODE"], source_label="t",
                                  mode="full_refresh_overwrite")
    if want is None:
        assert "differ only in letter case" in err and not out["source_filter"]
    else:
        assert err == "" and out["source_filter"]["column"] == want


def test_pilot_still_folds_a_unique_match():
    from src.ai.copilot.transfer_tools import _ground_data_rules

    out, err = _ground_data_rules(source_filter={"column": "CODE", "op": "eq", "value": "x"}, upsert_key="ID",
                                  dedupe_key="", source_columns=["id", "code"], source_label="t",
                                  mode="upsert")
    assert err == "" and out["source_filter"]["column"] == "code" and out["upsert_key"] == "id"


# ------------------------------------------------- engine reaches the Validate sample filter


def test_the_validate_sample_filters_with_the_source_engine(monkeypatch):
    """Oracle stores '' as NULL: the run keeps ``c is_null`` rows holding ''; Validate must too."""
    import services.preflight_sample as sample

    monkeypatch.setattr(sample, "_pattern_sample", lambda endpoint, limit: [{"c": ""}, {"c": "x"}])
    got = sample.engine_sample_rows(source_kind="database", source_format="oracle", source_connector_id="o",
                                    source_table="t", limit=10, source_filter={"column": "c", "op": "is_null"})
    assert got.rows == [{"c": ""}], got


@pytest.mark.parametrize("source_columns,measured", [
    (["id", "code"], True),            # MySQL: the mapping saved as CODE copies the DDL's code
    (["id", "code", "CODE"], False),   # PostgreSQL twins: CODE is not code, so not copied
])
def test_the_audit_judges_a_mapping_source_by_the_column_it_reads(source_columns, measured):
    from services.filter_destination_audit import measure

    out = measure([{"id": i, "code": "x"} for i in range(1, 5)],
                  source_filter={"column": "code", "op": "eq", "value": "x"},
                  mappings=[{"source": "ID", "target": "id"}, {"source": "CODE", "target": "code"}],
                  target_cols=["id", "code"], key_cols=["id"], overwrite=True,
                  read_as={"code": "code"}, source_columns=source_columns)
    assert out["measured"] is measured, out
    if measured:
        assert out["rows_outside_filter"] == 0
