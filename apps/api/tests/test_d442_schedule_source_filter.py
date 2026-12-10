"""D442 — a schedule's source_filter is stored, returned, and ridden by every run.

QA (production, round 83): ``POST /schedules/`` accepted ``source_filter`` and
returned 201, but the body model did not carry the field, so pydantic dropped
it silently. Every scheduled beat then ran unfiltered: the rows the operator
declared out landed in the destination under a green badge, and the proof
compared against the unfiltered source, so it agreed.

The fix threads the filter through the one store every route shares:

* AC-1 — the filter is stored on create, returned by GET, updated by PATCH.
* AC-2 — ``build_schedule_request`` carries it on every TransferRequest.
* AC-3 — a sync mode that cannot apply it (CDC replays the change log)
  refuses 422 instead of saving a filter it would ignore; a legacy stored
  CDC+filter row refuses the run rather than running unfiltered.
* A filter the evaluator does not understand is refused at the door (400),
  never read as "no filter" (review 1 H3 carried over to schedules).
"""

from __future__ import annotations

import os
import sqlite3
from concurrent.futures import Future
from types import SimpleNamespace

import pytest

from tests.test_mx324_parked_schedule_releases_claim import _isolate

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

_COLUMNS = ("id", "name", "city")
#: Stored word-form spec; the aliased form below must canonicalize to this.
_CANONICAL = {"column": "city", "op": "eq", "value": "c1"}
_ALIASED = {"column": "city", "op": "=", "value": "c1"}


def _world(tmp_path, monkeypatch):
    _isolate(tmp_path, monkeypatch)
    from services.connector_store import create_connector
    from services.million_row_proof import ensure_memory_job_store_if_mongo_down

    ensure_memory_job_store_if_mongo_down()
    src_db, dst_db = tmp_path / "src.sqlite", tmp_path / "dst.sqlite"
    with sqlite3.connect(src_db) as c:
        c.execute('CREATE TABLE "d442_src" (id INTEGER PRIMARY KEY, name TEXT, city TEXT)')
        c.executemany(
            'INSERT INTO "d442_src" VALUES (?,?,?)',
            [(i, f"n{i}", f"c{i}") for i in range(5)],
        )
    src = create_connector({"name": "D442 S", "type": "sqlite", "role": "source",
                            "connection_string": f"sqlite:///{src_db}", "workspace_id": ""})
    dst = create_connector({"name": "D442 D", "type": "sqlite", "role": "destination",
                            "connection_string": f"sqlite:///{dst_db}", "workspace_id": ""})
    return src, dst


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
        "name": f"d442 {dest_table}", "source_connector_id": src.id,
        "source_table": "d442_src", "dest_connector_id": dst.id,
        "dest_table": dest_table, "interval": "daily",
        "sync_mode": "full_refresh_overwrite", "primary_key": "id", "enabled": True,
        "mappings": _mappings(), **extra,
    }


# ── AC-1: stored on create, returned by GET, updated/cleared by PATCH ───────


def test_rest_create_stores_the_filter_and_get_returns_it(tmp_path, monkeypatch):
    src, dst = _world(tmp_path, monkeypatch)
    client = _client()
    created = client.post("/schedules/", json=_body(src, dst, "f1", source_filter=_ALIASED))
    assert created.status_code == 201, created.text
    assert created.json()["source_filter"] == _CANONICAL
    sid = created.json()["id"]

    fetched = client.get(f"/schedules/{sid}")
    assert fetched.status_code == 200, fetched.text
    assert fetched.json()["source_filter"] == _CANONICAL

    listed = client.get("/schedules/")
    assert listed.status_code == 200, listed.text
    rows = listed.json()
    rows = rows.get("schedules", rows) if isinstance(rows, dict) else rows
    row = next(r for r in rows if r["id"] == sid)
    assert row["source_filter"] == _CANONICAL, "list rows must badge the filter"


def test_rest_patch_updates_and_clears_the_filter(tmp_path, monkeypatch):
    src, dst = _world(tmp_path, monkeypatch)
    client = _client()
    created = client.post("/schedules/", json=_body(src, dst, "f2", source_filter=_ALIASED))
    assert created.status_code == 201, created.text
    sid = created.json()["id"]

    replaced = client.patch(
        f"/schedules/{sid}",
        json={"source_filter": {"and": [{"column": "id", "op": ">", "value": 2}]}},
    )
    assert replaced.status_code == 200, replaced.text
    assert replaced.json()["source_filter"] == {
        "and": [{"column": "id", "op": "gt", "value": 2}]
    }

    # An omitted field leaves the filter unchanged; {} is the explicit clear.
    untouched = client.patch(f"/schedules/{sid}", json={"row_limit": 7})
    assert untouched.json()["source_filter"]["and"], untouched.text
    cleared = client.patch(f"/schedules/{sid}", json={"source_filter": {}})
    assert cleared.status_code == 200, cleared.text
    assert cleared.json()["source_filter"] == {}


# ── Refusals: garbage filters and sync modes that cannot honour one ─────────


def test_rest_create_refuses_a_filter_it_cannot_evaluate(tmp_path, monkeypatch):
    src, dst = _world(tmp_path, monkeypatch)
    from services.schedule_store import list_schedules

    before = len(list_schedules())
    res = _client().post(
        "/schedules/", json=_body(src, dst, "f3", source_filter={"sql": "1=1"})
    )
    assert res.status_code == 400, res.text
    assert "sql" in res.text
    assert len(list_schedules()) == before, "nothing may be saved"


def test_rest_create_refuses_a_filter_on_cdc(tmp_path, monkeypatch):
    src, dst = _world(tmp_path, monkeypatch)
    from services.schedule_store import list_schedules

    before = len(list_schedules())
    res = _client().post(
        "/schedules/",
        json=_body(src, dst, "f4", sync_mode="cdc", source_filter=_ALIASED),
    )
    assert res.status_code == 422, res.text
    err = res.json()["error"]
    assert err["code"] == "SOURCE_FILTER_UNSUPPORTED_SYNC_MODE", err
    assert "cdc_row_filter" in err["message"]
    assert len(list_schedules()) == before, "nothing may be saved"


def test_store_update_refuses_moving_a_filtered_schedule_to_cdc(tmp_path, monkeypatch):
    src, dst = _world(tmp_path, monkeypatch)
    import services.schedule_store as schedules
    from services.api_errors import ApiError

    sched = schedules.create_schedule(
        {k: v for k, v in _body(src, dst, "f5", source_filter=_ALIASED).items()}
    )
    assert sched.source_filter == _CANONICAL
    # The CDC log-capture probe is not under test; the filter guard must
    # refuse the merged row on its own.
    monkeypatch.setattr(
        "services.schedule_cdc_log_guard.assert_schedule_cdc_log_capture",
        lambda *_a, **_k: None,
    )
    with pytest.raises(ApiError) as exc:
        schedules.update_schedule(sched.id, {"sync_mode": "cdc"})
    assert exc.value.status_code == 422
    assert schedules.get_schedule(sched.id).sync_mode != "cdc"


# ── AC-2: every scheduled run carries the stored filter ─────────────────────


def test_scheduled_run_rides_the_stored_filter(tmp_path, monkeypatch):
    src, dst = _world(tmp_path, monkeypatch)
    import services.schedule_runner as runner
    import services.schedule_store as schedules

    sched = schedules.create_schedule(_body(src, dst, "f6", source_filter=_ALIASED))
    seen: dict = {}

    def fake_run(job_id, request, **_kw):
        seen["request"] = request
        fut: Future = Future()
        fut.set_result(None)
        return fut

    monkeypatch.setattr("src.transfer.background.run_transfer_async", fake_run)
    assert runner._dispatch_transfer(sched.id, allow_paused=True)
    assert seen["request"].source_filter == _CANONICAL


# ── AC-3 fail-closed at run time for rows stored before the guard ───────────


def test_legacy_cdc_schedule_with_a_filter_refuses_the_run():
    from services.schedule_runner import _scheduled_source_filter

    legacy = SimpleNamespace(source_filter=dict(_CANONICAL), sync_mode="cdc")
    with pytest.raises(ValueError, match="cdc_row_filter"):
        _scheduled_source_filter(legacy)


def test_a_stored_filter_the_evaluator_no_longer_understands_refuses_the_run():
    from services.schedule_runner import _scheduled_source_filter

    corrupt = SimpleNamespace(
        source_filter={"where": "city='c1'"}, sync_mode="full_refresh_overwrite"
    )
    with pytest.raises(ValueError):
        _scheduled_source_filter(corrupt)
    clean = SimpleNamespace(source_filter={}, sync_mode="full_refresh_overwrite")
    assert _scheduled_source_filter(clean) == {}
