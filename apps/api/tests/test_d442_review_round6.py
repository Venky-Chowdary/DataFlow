"""DW-D442 review round 6 (of c2697a28d): a filter on a column the read never sees.

* MED — a filter column saved as sent (catalog unreachable at save, a stale
  recorded schema or mapping, a sampled catalog) that the source does not have
  compared every row against NULL: ``regoin is_null`` copied all 30 rows and
  reported "Row fidelity verified". A SQL or header file source now refuses
  such a run by name before anything is written; a document source keeps
  evaluating (a missing field is NULL) and the run warns naming the field.
* Regression — round 5 kept an unknown column as sent for every object store
  and file format; only document engines keep it now, a CSV / Parquet header
  is a complete column list and an unknown name is refused at save again.
* LOW — with no read record the audit judged a case-folded mapping source
  and failed a correct run; it now judges only an exact name.
* Nit — the engine is normalised (``oracledb`` -> ``oracle``) before the
  sample filter applies Oracle's empty-string rule.

Live PostgreSQL legs are in ``test_d442_schedule_source_filter_live.py``.
"""

from __future__ import annotations

import sqlite3
from types import SimpleNamespace

import pytest

from tests.test_d442_review_round2 import _body, _client, _ids, _run_doc, _world

TYPO = "regoin"


def _unreachable_catalog(monkeypatch):
    import services.upsert_key_door as door

    monkeypatch.setattr(door, "read_source_catalog", lambda *a, **k: None)


def _typo_filter(op: str) -> dict:
    return {"column": TYPO, "op": op, **({"value": "x"} if op == "eq" else {})}


def _assert_refused_by_name(doc: dict) -> None:
    error = str(doc.get("error") or "")
    assert doc.get("status") == "failed", doc.get("status")
    assert f"Filter column '{TYPO}' does not exist in the source" in error, error
    assert "Nothing was written" in error


# ------------------------------------------------- MED: refused by name before any write


@pytest.mark.parametrize("op", ["is_null", "eq"])
def test_a_sqlite_run_whose_filter_names_a_missing_column_is_refused_by_name(tmp_path, monkeypatch, op):
    _unreachable_catalog(monkeypatch)
    src, dst, dst_db = _world(tmp_path, monkeypatch)
    resp = _client().post("/schedules/", json=_body(src, dst, "typo", sync_mode="upsert",
                                                    source_filter=_typo_filter(op)))
    assert resp.status_code == 201, resp.text  # kept as sent: the catalog did not answer
    _assert_refused_by_name(_run_doc(resp.json()["id"]))
    with sqlite3.connect(dst_db) as c:
        assert not c.execute("SELECT name FROM sqlite_master WHERE name = 'typo'").fetchall()


def test_an_overwrite_refused_for_a_missing_filter_column_leaves_the_destination_as_it_was(tmp_path, monkeypatch):
    src, dst, dst_db = _world(tmp_path, monkeypatch)
    client = _client()
    sid = client.post("/schedules/", json=_body(src, dst, "kept")).json()["id"]
    assert _run_doc(sid).get("status") == "completed"
    assert len(_ids(dst_db, "kept")) == 30
    _unreachable_catalog(monkeypatch)
    patched = client.patch(f"/schedules/{sid}", json={"source_filter": _typo_filter("is_null")})
    assert patched.status_code == 200, patched.text
    _assert_refused_by_name(_run_doc(sid))
    assert len(_ids(dst_db, "kept")) == 30


def _request(kind: str, fmt: str, **source) -> SimpleNamespace:
    return SimpleNamespace(
        source=SimpleNamespace(kind=kind, format=fmt, extra=source.pop("extra", {}), **source),
        source_filter={"column": TYPO, "op": "is_null"}, source_filename="", source_path="",
        operation="transfer",
    )


@pytest.mark.parametrize("kind,fmt,source,refused", [
    ("database", "postgresql", {"table": "t", "collection": ""}, True),
    ("database", "oracledb", {"table": "T", "collection": ""}, True),
    ("file", "csv", {"table": "orders.csv", "collection": ""}, True),
    ("database", "s3", {"table": "exports/orders.parquet", "collection": ""}, True),
    ("database", "gcs", {"table": "orders", "collection": "", "extra": {"file_format": "avro"}}, True),
    ("database", "s3", {"table": "exports/orders.jsonl", "collection": ""}, False),
    ("database", "mongodb", {"table": "", "collection": "orders"}, False),
    ("database", "dynamodb", {"table": "orders", "collection": ""}, False),
], ids=["postgresql", "oracle_alias", "csv_file", "s3_parquet", "gcs_avro", "s3_jsonl", "mongo_db", "dynamo_db"])
def test_only_a_complete_column_list_refuses_a_missing_filter_column(kind, fmt, source, refused):
    from services.filter_column_presence import missing_filter_column_refusal

    reason = missing_filter_column_refusal(_request(kind, fmt, **source), ["id", "region"], fmt)
    assert bool(reason) is refused, reason
    if refused:
        assert f"'{TYPO}'" in reason and "Nothing was written" in reason


def test_a_case_folded_filter_column_is_not_missing():
    from services.filter_column_presence import missing_filter_columns

    assert missing_filter_columns({"column": "REGION", "op": "eq", "value": "x"}, ["id", "region"]) == []
    assert missing_filter_columns({"column": "Code", "op": "eq", "value": "x"}, ["id", "code", "CODE"]) == ["Code"]


def test_a_document_field_the_run_never_saw_is_named_on_the_run():
    from services.filter_destination_audit import AUDIT_KEY, audit_filtered_destination

    spec = {"column": "tier", "op": "is_null"}
    out = audit_filtered_destination(
        {"passed": True},
        dest_summary={"source_filter": spec, "source_filter_columns": {"tier": ""},
                      "source_filter_source_columns": ["_id", "name"]},
        target_rows=[{"id": i, "name": f"n{i}"} for i in range(1, 4)],
        mappings=[{"source": "_id", "target": "id"}, {"source": "name", "target": "name"}],
        target_cols=["id", "name"], key_cols=["id"], sync_mode="full_refresh_overwrite",
        dest_engine="postgresql", source_engine="mongodb",
    )
    assert out["passed"] is True and out[AUDIT_KEY]["measured"] is False
    assert any("'tier'" in w and "missing (NULL)" in w for w in out["warnings"]), out["warnings"]


# ------------------------------------------------- regression: header files refuse at save


def _catalog(monkeypatch, cols, **info):
    import services.upsert_key_door as door

    payload = {"columns": [{"name": c} for c in cols], **info}
    monkeypatch.setattr(door, "read_source_catalog", lambda *a, **k: payload)


def _bind(column, connector_id="c"):
    from services.schedule_filter_binding import bind_schedule_filter

    return bind_schedule_filter({"source_connector_id": connector_id, "source_table": "orders.csv",
                                 "mappings": [{"source": "id", "target": "id"}],
                                 "source_filter": {"column": column, "op": "eq", "value": "x"}})


@pytest.mark.parametrize("engine", ["csv", "s3", "parquet", "sftp", "gcs"])
def test_a_typo_on_a_header_file_source_is_refused_at_save(monkeypatch, engine):
    from services.schedule_mapping_contract import SchedulePlanBlocked

    _catalog(monkeypatch, ["id", "region"], db_type=engine,
             schema_authority={"id": "sampled", "region": "sampled"})
    with pytest.raises(SchedulePlanBlocked) as caught:
        _bind(TYPO)
    assert caught.value.status_code == 422 and "does not have" in caught.value.message


def test_a_csv_connector_with_a_sampled_stamp_still_refuses_at_save(tmp_path, monkeypatch):
    from services.connector_store import create_connector
    from services.schedule_mapping_contract import SchedulePlanBlocked
    from tests.test_mx324_parked_schedule_releases_claim import _isolate

    _isolate(tmp_path, monkeypatch)
    cid = create_connector({"name": "F", "type": "csv", "role": "source", "workspace_id": ""}).id
    _catalog(monkeypatch, ["id", "region"], schema_authority={"id": "sampled", "region": "sampled"})
    with pytest.raises(SchedulePlanBlocked):
        _bind(TYPO, connector_id=cid)


@pytest.mark.parametrize("engine", ["mongodb", "dynamodb", "mongo"], ids=["mongo_db", "dynamo_db", "mongo_alias"])
def test_a_document_catalog_still_keeps_an_unlisted_field(monkeypatch, engine):
    _catalog(monkeypatch, ["_id", "name"], db_type=engine)
    assert _bind("tier") == {"column": "tier", "op": "eq", "value": "x"}


# ------------------------------------------------- LOW: audit fallback never folds


def test_without_a_read_record_the_audit_does_not_fail_a_correct_run_on_a_folded_twin():
    from services.filter_destination_audit import AUDIT_KEY, audit_filtered_destination

    # The run read "CODE" (ids 6-10 hold CODE='x'); only "code" is copied, holding 'y'.
    out = audit_filtered_destination(
        {"passed": True}, dest_summary={"source_filter": {"column": "CODE", "op": "eq", "value": "x"}},
        target_rows=[{"id": i, "code": "y"} for i in range(6, 11)],
        mappings=[{"source": "id", "target": "id"}, {"source": "code", "target": "code"}],
        target_cols=["id", "code"], key_cols=["id"], sync_mode="full_refresh_overwrite",
        dest_engine="postgresql", records=[],
    )
    assert out["passed"] is True
    assert out[AUDIT_KEY] == {**out[AUDIT_KEY], "measured": False, "reason": "filter_column_read_unknown",
                              "unidentified_columns": ["CODE"]}
    assert any("did not record which source column" in w for w in out["warnings"])


# ------------------------------------------------- nit: engine aliases


@pytest.mark.parametrize("alias", ["oracledb", "oracle"])
def test_the_validate_sample_normalises_the_engine_alias(monkeypatch, alias):
    import services.preflight_sample as sample

    monkeypatch.setattr(sample, "_pattern_sample", lambda endpoint, limit: [{"c": ""}, {"c": "x"}])
    got = sample.engine_sample_rows(source_kind="database", source_format=alias, source_connector_id="o",
                                    source_table="t", limit=10, source_filter={"column": "c", "op": "is_null"})
    assert got.rows == [{"c": ""}], got


def test_the_audit_normalises_the_engine_alias():
    from services.filter_destination_audit import measure

    out = measure([{"id": 1, "c": ""}, {"id": 2, "c": None}], source_filter={"column": "c", "op": "is_null"},
                  mappings=[{"source": "id", "target": "id"}, {"source": "c", "target": "c"}],
                  target_cols=["id", "c"], key_cols=["id"], overwrite=True, source_engine="oracledb")
    assert out["measured"] is True and out["rows_outside_filter"] == 0, out
