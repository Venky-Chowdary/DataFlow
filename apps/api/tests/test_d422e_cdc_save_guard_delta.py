"""D422 delta review (0c844a671): two racing edits, Mongo pre-images, the approve route.

* MED-1: the change-log probe runs outside the store lock on the row read
  before it. An edit turning on CDC (probed against a source with CDC on)
  and an edit moving the source to one with the log off (not CDC when it
  read the row, so not probed) both saved: a CDC route nobody probed. The
  later edit is now refused 409 under the lock; it is never re-probed there.
* MED-2: the signed-in check overrode every MongoDB "off" on a replica set,
  so Mongo pre-images off (which only a replica set reports) never refused.
* MED-3: ``POST /schedules/{id}/approvals/{aid}/approve`` saved on the event
  loop.
"""

from __future__ import annotations

import asyncio
import time

import pytest

from tests.test_d422_schedule_save_enforces_plan_blockers import _blocked, _client, _world
from tests.test_d422c_schedule_save_enforces_cdc_log_capture import _cdc_body, _connector, _sqlserver


def _two_sources(monkeypatch):
    """SQL Server 'on' (CDC enabled) and 'off' (CDC off), told apart by database."""
    from connectors import sqlserver_cdc_native, sqlserver_change_stream

    _sqlserver(monkeypatch, native=False)
    monkeypatch.setattr(sqlserver_cdc_native.SqlServerNativeCdc, "is_available",
                        lambda self: (self.cfg.get("database") == "on"))
    monkeypatch.setattr(sqlserver_change_stream.SqlServerChangeTrackingCdc, "is_available",
                        lambda self: False)
    on = _connector("REV ON", "sqlserver", {"host": "127.0.0.1", "port": 1433, "database": "on",
                                            "username": "sa", "password": "x"})
    off = _connector("REV OFF", "sqlserver", {"host": "127.0.0.1", "port": 1433, "database": "off",
                                              "username": "sa", "password": "x"})
    return on, off


def test_off_source_is_refused_directly(tmp_path, monkeypatch):
    _, dst, _ = _world(tmp_path, monkeypatch)
    on, off = _two_sources(monkeypatch)
    _blocked(_client().post("/schedules/", json=_cdc_body(off, dst, "direct_off")),
             "g9c_cdc_log_capture")
    assert _client().post("/schedules/", json=_cdc_body(on, dst, "direct_on")).status_code == 201


def test_toctou_concurrent_patches_save_an_unprobed_cdc_route(tmp_path, monkeypatch):
    """PATCH A (mode -> CDC, probed on 'on') races PATCH B (source -> 'off', not probed)."""
    _, dst, _ = _world(tmp_path, monkeypatch)
    on, off = _two_sources(monkeypatch)
    client = _client()
    created = client.post("/schedules/", json=_cdc_body(on, dst, "race",
                                                         sync_mode="full_refresh_overwrite"))
    assert created.status_code == 201, created.text
    sid = created.json()["id"]

    from services import schedule_cdc_log_guard as guard
    from services.api_errors import ApiError
    from services.schedule_store import CDC_ROUTE_MOVED_CODE, get_schedule, update_schedule

    real = guard.assert_schedule_cdc_log_capture
    fired = []

    def _probe_then_race(payload):
        real(payload)  # A's probe on the 'on' source passes
        if not fired:
            fired.append(1)
            # B lands while A is between its probe and its locked save.
            update_schedule(sid, {"source_connector_id": off.id})

    monkeypatch.setattr(guard, "assert_schedule_cdc_log_capture", _probe_then_race)
    with pytest.raises(ApiError) as refused:
        update_schedule(sid, {"sync_mode": "cdc_incremental"})
    assert refused.value.status_code == 409
    assert refused.value.code == CDC_ROUTE_MOVED_CODE
    assert "save your edit again" in str(refused.value)
    final = get_schedule(sid)
    assert final.source_connector_id == off.id and "cdc" not in final.sync_mode, \
        "a CDC schedule on a log-off source was saved through two racing edits"
    # The retry asks the question again, on the row as it now is.
    monkeypatch.setattr(guard, "assert_schedule_cdc_log_capture", real)
    _blocked(client.patch(f"/schedules/{sid}", json={"sync_mode": "cdc_incremental"}),
             "g9c_cdc_log_capture")


def test_an_edit_that_raced_nothing_is_not_refused(tmp_path, monkeypatch):
    _, dst, _ = _world(tmp_path, monkeypatch)
    on, _off = _two_sources(monkeypatch)
    client = _client()
    created = client.post("/schedules/", json=_cdc_body(on, dst, "calm",
                                                         sync_mode="full_refresh_overwrite"))
    sid = created.json()["id"]
    resp = client.patch(f"/schedules/{sid}", json={"sync_mode": "cdc_incremental"})
    assert resp.status_code == 200, resp.text


def _mongo_pre_images_off(monkeypatch):
    from connectors import mongodb_change_stream
    from services import cdc_log_capture_probe as probe
    from services import schedule_source_probe
    from services.cdc_capability import CAUSE_MONGO_PREIMAGE_DISABLED

    monkeypatch.setattr(probe, "probe_log_capture", lambda *a, **k: probe.LogCaptureProbe(
        "mongodb", False, "change_stream", CAUSE_MONGO_PREIMAGE_DISABLED,
        "pre-images are off for this collection", "enable changeStreamPreAndPostImages"))

    class _Admin:
        def command(self, name):
            return {"setName": "rs0", "isWritablePrimary": True}

    class _Client:
        admin = _Admin()

        def close(self):
            pass

    class _Reader:
        def __init__(self, *a, **k):
            self.client = _Client()

    monkeypatch.setattr(mongodb_change_stream, "MongodbChangeStreamCdc", _Reader)
    monkeypatch.setattr(schedule_source_probe, "_bounded_exists", lambda *a, **k: True)


def test_mongo_pre_images_off_is_still_refused(tmp_path, monkeypatch):
    """Pre-images exist only on a replica set: "it streams changes" is no reason to save."""
    from services import schedule_cdc_log_guard as guard

    _, dst, _ = _world(tmp_path, monkeypatch)
    mg = _connector("REV MONGO", "mongodb", {"host": "127.0.0.1", "port": 27017, "database": "qa"})
    _mongo_pre_images_off(monkeypatch)
    body = _cdc_body(mg, dst, "mongo_pi", primary_key="order_no", source_table="orders")
    msg, gate = guard.schedule_cdc_log_capture_refusal(body)
    assert gate == "g9c_cdc_log_capture", "pre-images off on a replica set was accepted"
    assert "pre-images" in msg


def test_mongo_pre_images_control(tmp_path, monkeypatch):
    """With the signed-in check forced true the same route refuses: the probe is not the cause."""
    from services import schedule_cdc_log_guard as guard

    _, dst, _ = _world(tmp_path, monkeypatch)
    mg = _connector("REV MONGO2", "mongodb", {"host": "127.0.0.1", "port": 27017, "database": "qa"})
    _mongo_pre_images_off(monkeypatch)
    monkeypatch.setattr(guard, "_server_answers_about_its_log", lambda *a, **k: True)
    body = _cdc_body(mg, dst, "mongo_pi2", primary_key="order_no", source_table="orders")
    assert guard.schedule_cdc_log_capture_refusal(body)[1] == "g9c_cdc_log_capture"


def test_approve_route_does_not_block_the_event_loop(tmp_path, monkeypatch):
    import httpx
    from fastapi import FastAPI

    import services.schedule_approvals as approvals
    from services.api_errors import ApiError, api_error_handler
    from services.schedule_approvals import build_approval_request, open_approval_request
    from services.schedule_store import create_schedule
    from services.standing_authorization import SCOPE_SCHEMA_DRIFT, binding_from_schedule
    from src.routers.schedules_router import router

    _world(tmp_path, monkeypatch)
    sched = create_schedule({
        "name": "approve loop", "source_connector_id": "src-x", "source_table": "revenue",
        "dest_connector_id": "dst-x", "dest_table": "REVENUE", "interval": "daily",
        "mappings": [{"source": "amount", "target": "AMOUNT"}],
    })
    request = build_approval_request(
        kind="source_drift", code="SOURCE_SCHEMA_DRIFT",
        finding="Source schema drift: column region was renamed",
        corrective_action="Confirm the mapping, then accept the new shape.",
        binding=binding_from_schedule(sched), requested_scopes=[SCOPE_SCHEMA_DRIFT],
    )
    open_approval_request(sched.id, request)
    real = approvals.update_schedule

    def _slow_save(*args, **kwargs):
        time.sleep(2.0)  # a save that waits on a source (or a busy store)
        return real(*args, **kwargs)

    monkeypatch.setattr(approvals, "update_schedule", _slow_save)
    app = FastAPI()
    app.add_exception_handler(ApiError, api_error_handler)
    app.include_router(router)

    @app.get("/ping")
    async def ping():
        return {"ok": True}

    async def main():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as ac:
            async def approve():
                await asyncio.sleep(0.3)  # the pings are already running
                return await ac.post(
                    f"/schedules/{sched.id}/approvals/{request['id']}/approve",
                    json={"reason": "Nightly finance load is signed off for the current mapping.",
                          "schema_drift": True},
                    headers={"X-Actor": "dana.architect@example.com"},
                )

            async def probe():
                worst = 0.0
                for _ in range(12):
                    t0 = time.monotonic()
                    await asyncio.sleep(0.2)
                    await ac.get("/ping")
                    worst = max(worst, time.monotonic() - t0 - 0.2)
                return worst

            return await asyncio.gather(approve(), probe())

    approved, worst = asyncio.run(main())
    assert approved.status_code == 200, approved.text
    assert worst < 1.0, f"an unrelated request waited {worst:.1f}s behind the approval's save"


def test_saves_run_on_their_own_pool_not_the_shared_default(tmp_path, monkeypatch):
    """Slow CDC saves queue on the save pool; the loop's default executor stays free."""
    import threading

    from services.schedule_save_pool import run_schedule_save

    async def main():
        names = await asyncio.gather(*(run_schedule_save(lambda: threading.current_thread().name)
                                       for _ in range(3)))
        return names

    assert all(n.startswith("schedule-save") for n in asyncio.run(main()))


def test_oracle_reader_dials_with_the_connectors_connect_timeout(monkeypatch):
    """The guard caps connect_timeout at 5s; Oracle's reader dropped it (delta review LOW)."""
    from connectors import generic_sql
    from connectors.oracle_logminer import OracleLogMinerCdc

    seen: dict = {}
    monkeypatch.setattr(generic_sql, "get_connection", lambda **kw: seen.update(kw) or object())
    reader = OracleLogMinerCdc({"host": "db", "port": 1521, "database": "ORCL", "username": "u",
                                "password": "p", "connect_timeout": 5, "job_id": "",
                                "lease_holder_id": ""}, table="ORDERS", primary_key="ID",
                               schema="APP", batch_size=1)
    reader._conn()
    assert seen.get("connect_timeout") == 5, seen
