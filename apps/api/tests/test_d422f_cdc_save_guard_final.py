"""D422 final review (70bc6df20): the racing-edit check, the save pool's queue.

* NEW-MED: every update recorded the CDC basis it read, and the locked save
  refused any update to a CDC schedule whose route moved meanwhile. So
  scheduler bookkeeping, a rename, parking an approval or an operator pause
  that merely lost the lock to a mapping edit was refused 409 (and blamed a
  "source or sync mode" change that never happened). Only an edit that moves
  what the change log is judged on is held to the row it read now, and the
  409 names what actually moved.
* LOW: ``/gitops/apply`` and ``/import`` saved on the loop's shared executor.
* LOW: the save pool queued without bound; a save that finds every slot busy
  for ``SAVE_QUEUE_SECONDS`` is now a retriable 503.
"""

from __future__ import annotations

import asyncio
import threading

import pytest

from tests.test_d422_schedule_save_enforces_plan_blockers import _client, _world
from tests.test_d422c_schedule_save_enforces_cdc_log_capture import _cdc_body, _connector, _sqlserver
from tests.test_d422e_cdc_save_guard_delta import _two_sources


def _cdc_schedule(tmp_path, monkeypatch):
    _, dst, _ = _world(tmp_path, monkeypatch)
    _sqlserver(monkeypatch, native=True)
    ms = _connector("D422F MS", "sqlserver", {"host": "127.0.0.1", "port": 1433, "database": "on",
                                             "username": "sa", "password": "x"})
    created = _client().post("/schedules/", json=_cdc_body(ms, dst, "fin_cdc"))
    assert created.status_code == 201, created.text
    return created.json()["id"]


def _race(monkeypatch, sid, other_patch):
    """``other_patch`` commits after the next update read its row, before it takes the lock."""
    from services import schedule_store

    real = schedule_store._update_schedule_locked
    fired = []

    def _wrapped(schedule_id, data, **kw):
        if not fired:
            fired.append(1)
            real(sid, other_patch)  # the other writer held the lock and committed first
        return real(schedule_id, data, **kw)

    monkeypatch.setattr(schedule_store, "_update_schedule_locked", _wrapped)


_EXTRA = {"source": "extra", "target": "extra", "confidence": 1.0, "target_type": "TEXT",
          "assignment_strategy": "identity_passthrough"}


@pytest.mark.parametrize("patch", [
    {"next_run_at": "2030-01-01T00:00:00+00:00", "last_status": "completed"},  # scheduler bookkeeping
    {"name": "renamed during an edit"},                                         # unrelated operator edit
    {"approval_request": {"status": "open", "finding": "drift", "id": "a1"}},  # parking on a finding
], ids=["bookkeeping", "rename", "approval_request"])
def test_non_cdc_edit_racing_a_cdc_field_edit_is_not_refused(tmp_path, monkeypatch, patch):
    from services.schedule_store import get_schedule, update_schedule

    sid = _cdc_schedule(tmp_path, monkeypatch)
    rows = list(get_schedule(sid).mappings or [])
    _race(monkeypatch, sid, {"mappings": rows + [_EXTRA]})
    saved = update_schedule(sid, patch)
    assert saved is not None
    final = get_schedule(sid)
    assert any(m.get("source") == "extra" for m in final.mappings), "the racing mapping edit was lost"
    for key, value in patch.items():
        assert getattr(final, key) == value, key


def test_operator_pause_racing_a_mapping_edit(tmp_path, monkeypatch):
    from services.schedule_store import get_schedule

    sid = _cdc_schedule(tmp_path, monkeypatch)
    rows = list(get_schedule(sid).mappings or [])
    _race(monkeypatch, sid, {"mappings": rows[:1]})
    resp = _client().patch(f"/schedules/{sid}", json={"enabled": False})
    assert resp.status_code == 200, resp.text
    final = get_schedule(sid)
    assert final.enabled is False, "an operator pause left the schedule running"
    assert len(final.mappings) == 1


def test_the_refusal_names_what_moved(tmp_path, monkeypatch):
    """The MED-1 race still refuses, and says the source connection moved."""
    _, dst, _ = _world(tmp_path, monkeypatch)
    on, off = _two_sources(monkeypatch)
    created = _client().post("/schedules/", json=_cdc_body(on, dst, "named",
                                                           sync_mode="full_refresh_overwrite"))
    assert created.status_code == 201, created.text
    sid = created.json()["id"]
    from services.api_errors import ApiError
    from services.schedule_store import CDC_ROUTE_MOVED_CODE, get_schedule, update_schedule

    _race(monkeypatch, sid, {"source_connector_id": off.id})
    with pytest.raises(ApiError) as refused:
        update_schedule(sid, {"sync_mode": "cdc_incremental"})
    assert refused.value.status_code == 409 and refused.value.code == CDC_ROUTE_MOVED_CODE
    message = refused.value.message
    assert "source connection" in message and "sync mode" not in message, message
    assert refused.value.extra.get("changed_fields") == ["source_connector_id"]
    assert "cdc" not in get_schedule(sid).sync_mode


def test_an_edit_moving_a_route_that_became_cdc_meanwhile_is_refused(tmp_path, monkeypatch):
    """The other order: the source move read a non-CDC row, CDC was turned on first."""
    _, dst, _ = _world(tmp_path, monkeypatch)
    on, off = _two_sources(monkeypatch)
    created = _client().post("/schedules/", json=_cdc_body(on, dst, "other_order",
                                                           sync_mode="full_refresh_overwrite"))
    sid = created.json()["id"]
    from services.api_errors import ApiError
    from services.schedule_store import CDC_ROUTE_MOVED_CODE, get_schedule, update_schedule

    _race(monkeypatch, sid, {"sync_mode": "cdc_incremental"})  # probed on 'on' elsewhere
    with pytest.raises(ApiError) as refused:
        update_schedule(sid, {"source_connector_id": off.id})
    assert refused.value.code == CDC_ROUTE_MOVED_CODE
    assert "sync mode" in refused.value.message, refused.value.message
    assert get_schedule(sid).source_connector_id == on.id


# --- the save pool ------------------------------------------------------------------


def _full_pool(monkeypatch, seconds=0.3):
    """Every save slot taken, and a short queue wait."""
    from services import schedule_save_pool as pool

    taken = threading.BoundedSemaphore(1)
    taken.acquire()
    monkeypatch.setattr(pool, "_SLOTS", taken)
    monkeypatch.setattr(pool, "SAVE_QUEUE_SECONDS", seconds)
    return taken


def test_a_save_that_cannot_get_a_slot_is_a_retriable_503(monkeypatch):
    from services import schedule_save_pool as pool

    _full_pool(monkeypatch)
    ran = []
    with pytest.raises(pool.ScheduleSavesBusy) as busy:
        asyncio.run(pool.run_schedule_save(lambda: ran.append(1)))
    assert busy.value.status_code == 503 and busy.value.code == pool.SAVE_BUSY_CODE
    assert busy.value.retry_after_sec and "try again" in busy.value.message
    assert "schedule-save slots" in busy.value.message
    assert ran == [], "a save that got no slot ran anyway"


def test_a_save_waits_for_a_slot_that_frees_in_time(monkeypatch):
    from services import schedule_save_pool as pool

    taken = _full_pool(monkeypatch, seconds=5.0)
    threading.Timer(0.3, taken.release).start()
    assert asyncio.run(pool.run_schedule_save(lambda: "saved")) == "saved"
    assert taken.acquire(blocking=False), "the slot was not given back after the save"


def test_the_slot_is_held_until_the_save_ends_even_if_the_caller_left(monkeypatch):
    from services import schedule_save_pool as pool

    taken = threading.BoundedSemaphore(1)
    monkeypatch.setattr(pool, "_SLOTS", taken)
    gate = threading.Event()

    async def main():
        task = asyncio.ensure_future(pool.run_schedule_save(gate.wait, 5))
        await asyncio.sleep(0.1)
        task.cancel()
        await asyncio.sleep(0.1)
        return taken.acquire(blocking=False)

    assert asyncio.run(main()) is False, "a cancelled request freed a slot its save still uses"
    gate.set()
    for _ in range(50):
        if taken.acquire(blocking=False):
            break
        threading.Event().wait(0.02)
    else:
        pytest.fail("the slot was never given back")


def test_patch_answers_503_with_retry_after_when_the_pool_is_full(tmp_path, monkeypatch):
    from services.schedule_store import get_schedule

    sid = _cdc_schedule(tmp_path, monkeypatch)
    _full_pool(monkeypatch)
    resp = _client().patch(f"/schedules/{sid}", json={"name": "not saved"})
    assert resp.status_code == 503, resp.text
    assert resp.headers.get("Retry-After")
    assert resp.json()["error"]["code"] == "SCHEDULE_SAVES_BUSY"
    assert get_schedule(sid).name != "not saved"


@pytest.mark.parametrize("path", ["/schedules/gitops/apply", "/schedules/import"])
def test_gitops_apply_and_import_save_on_the_save_pool(tmp_path, monkeypatch, path):
    from services import gitops_manifest

    _world(tmp_path, monkeypatch)
    seen = []

    def _apply(payload, **kw):
        seen.append(threading.current_thread().name)
        return {"results": []}

    monkeypatch.setattr(gitops_manifest, "apply_manifest", _apply)
    client = _client()
    client.post(path, json={"kind": "PipelineSchedule", "spec": {"name": "g"}})
    assert seen and seen[0].startswith("schedule-save"), seen
