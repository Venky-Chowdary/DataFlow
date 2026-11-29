"""D411: freshness and the Overview alarm only on live CDC pipelines.

QA (rounds 53-75) saw "CDC lag critical · 39 critical · 39 stale" with no
enabled CDC schedule: every finished one-shot run, and every run of a paused
or deleted schedule, kept its in-process heartbeat, which aged past 300 s into
"CDC heartbeat stale". The alerts also had no schedule (the engine never
passed a schedule run's id to the CDC poll), and the headline's "worst 151.5s"
was a measured lag while the detail named a 27952 s heartbeat age.
"""

from __future__ import annotations

import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from services import ops_metrics, schedule_store
from tests.cdc_live_jobs import seed_running_cdc_job

AGED = 27952.0


def _iso(seconds_from_now: float) -> str:
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds_from_now)).isoformat()


@pytest.fixture
def schedules(monkeypatch):
    """The schedule store's rows for this test: {id: schedule}."""
    rows: dict[str, SimpleNamespace] = {}
    monkeypatch.setattr(schedule_store, "list_schedules", lambda *a, **k: list(rows.values()))
    monkeypatch.setattr(schedule_store, "get_schedule", lambda sid: rows.get(sid))

    def add(sid: str, *, enabled: bool, next_run_in: float | None = 3600.0, workspace_id: str = "ws-a",
            interval: str = "hourly", cron: str = "", last_status: str | None = None, last_job_id: str = "",
            running_job_id: str = "", last_run_ago: float | None = None) -> None:
        rows[sid] = SimpleNamespace(
            id=sid, name=f"{sid} pipeline", enabled=enabled, workspace_id=workspace_id,
            next_run_at=None if next_run_in is None else _iso(next_run_in), created_at=_iso(-86400),
            interval=interval, cron=cron, timezone="UTC", last_status=last_status, last_job_id=last_job_id,
            running_job_id=running_job_id, last_run_at=None if last_run_ago is None else _iso(-last_run_ago),
        )

    return add


def _poll(job_id: str, *, schedule_id: str = "", stream: str = "orders", lag: float | None = 151.5,
          age: float = AGED, workspace_id: str = "ws-a") -> None:
    ops_metrics.record_cdc_poll(lag_seconds=lag, job_id=job_id, schedule_id=schedule_id, stream=stream,
                                workspace_id=workspace_id)
    key = ops_metrics._label_key(schedule_id=schedule_id, stream=stream, job_id=job_id)
    ops_metrics._pipeline_heartbeat[key] = time.time() - age


def _summary(**kw):
    return ops_metrics.freshness_summary(max_lag_warn_seconds=60.0, **kw)


def test_finished_paused_and_deleted_runs_never_alarm(monkeypatch, schedules):
    """AC-1 + AC-4: the QA workspace shape: finished runs of paused, deleted and one-shot schedules."""
    schedules("sched-paused", enabled=False)
    for i in range(12):
        seed_running_cdc_job(monkeypatch, f"r50-{i}", status="completed", workspace_id="ws-a")
        _poll(f"r50-{i}", schedule_id="sched-deleted", stream=f"r50_cdc_ms_{i}")
        seed_running_cdc_job(monkeypatch, f"r47-{i}", status="completed", workspace_id="ws-a")
        _poll(f"r47-{i}", schedule_id="sched-paused", stream=f"r47_cdc_ms_{i}")
        seed_running_cdc_job(monkeypatch, f"oneshot-{i}", status="failed", workspace_id="ws-a")
        _poll(f"oneshot-{i}", stream=f"r52_cdc_ms2_{i}")
    seed_running_cdc_job(monkeypatch, "paused-run", status="paused", workspace_id="ws-a")
    _poll("paused-run", stream="r51_cdc_ms2")

    out = _summary()
    assert out["slo_status"] == "n_a"
    assert (out["critical_count"], out["stale_count"], out["alerts"]) == (0, 0, [])
    assert out["worst_lag_seconds"] is None and out["headline_lag_seconds"] is None
    assert out["active_count"] == 0 and out["inactive_count"] == 37
    reasons = Counter((p["liveness"], p["inactive_reason"]) for p in out["pipelines"])
    assert reasons == {
        ("schedule_deleted", "Its schedule was deleted."): 12,
        ("schedule_paused", "Its schedule is paused."): 12,
        ("finished", "The run failed."): 12,
        ("paused_run", "The run is paused."): 1,
    }
    assert all(p["severity"] == "inactive" and not p["stale"] and not p["active"] for p in out["pipelines"])
    scoped = _summary(workspace_id="ws-a")
    assert scoped["slo_status"] == "n_a" and scoped["alerts"] == []


def test_paused_run_is_inactive(monkeypatch, schedules):
    seed_running_cdc_job(monkeypatch, "j-paused", status="paused")
    _poll("j-paused")
    (row,) = _summary()["pipelines"]
    assert (row["active"], row["inactive_reason"]) == (False, "The run is paused.")


def test_stalled_running_run_alarms_with_its_schedule_and_one_figure(monkeypatch, schedules):
    """AC-2 + AC-3: a live stall names its schedule, and headline and detail use one figure."""
    schedules("sched-live", enabled=True)
    schedules("sched-old", enabled=False)
    seed_running_cdc_job(monkeypatch, "j-live", workspace_id="ws-a")
    _poll("j-live", schedule_id="sched-live", stream="orders_live")
    seed_running_cdc_job(monkeypatch, "j-done", status="completed", workspace_id="ws-a")
    _poll("j-done", schedule_id="sched-old", stream="orders_old")

    out = _summary()
    assert out["slo_status"] == "critical"
    assert (out["critical_count"], out["stale_count"]) == (1, 1)
    (alert,) = out["alerts"]
    assert alert["title"] == "CDC heartbeat stale"
    assert (alert["schedule_id"], alert["schedule_name"], alert["job_id"]) == (
        "sched-live", "sched-live pipeline", "j-live")
    assert alert["lag_figure_label"] == "heartbeat age"
    figure = alert["lag_figure_seconds"]
    assert figure == pytest.approx(AGED, abs=5)
    assert f"No CDC poll heartbeat for {figure:.0f}s on orders_live" in alert["detail"]
    assert (out["headline_lag_seconds"], out["headline_lag_label"]) == (figure, "heartbeat age")


def test_schedule_id_comes_from_the_job_when_the_poll_had_none(monkeypatch, schedules):
    """Polls stamped before the engine passed the schedule still link it (QA: schedule_id null)."""
    schedules("sched-x", enabled=True)
    seed_running_cdc_job(monkeypatch, "j-x", workspace_id="ws-a")
    from services.mongodb_service import get_mongodb_service

    get_mongodb_service()._jobs["j-x"]["transfer_request"] = {"source": {"extra": {"schedule_id": "sched-x"}}}
    _poll("j-x")
    (alert,) = _summary()["alerts"]
    assert (alert["schedule_id"], alert["schedule_name"]) == ("sched-x", "sched-x pipeline")


def test_enabled_schedule_between_runs_is_live_but_not_stale(monkeypatch, schedules):
    schedules("sched-hourly", enabled=True, next_run_in=1800)
    seed_running_cdc_job(monkeypatch, "run-1", status="completed", workspace_id="ws-a")
    seed_running_cdc_job(monkeypatch, "run-2", status="completed", workspace_id="ws-a")
    _poll("run-1", schedule_id="sched-hourly", lag=5.0, age=AGED)
    _poll("run-2", schedule_id="sched-hourly", lag=4.0, age=1800)

    out = _summary()
    assert out["slo_status"] == "ok" and out["alerts"] == []
    by_job = {p["job_id"]: p for p in out["pipelines"]}
    assert by_job["run-2"]["liveness"] == "scheduled" and by_job["run-2"]["active"]
    assert by_job["run-1"]["liveness"] == "superseded" and not by_job["run-1"]["active"]
    assert out["worst_lag_seconds"] == 4.0


def test_overdue_scheduled_run_alarms(monkeypatch, schedules):
    schedules("sched-late", enabled=True, next_run_in=-1200)
    seed_running_cdc_job(monkeypatch, "run-late", status="completed", workspace_id="ws-a")
    _poll("run-late", schedule_id="sched-late", lag=2.0, age=5000)
    (alert,) = _summary()["alerts"]
    assert alert["title"] == "CDC heartbeat stale" and alert["schedule_id"] == "sched-late"
    assert "its scheduled run was due" in alert["detail"]


def test_resumed_schedule_alarms_only_after_a_missed_heartbeat(monkeypatch, schedules):
    """Paused for hours, then resumed: its next run is still ahead, so no alarm yet."""
    schedules("sched-resumed", enabled=True, next_run_in=600)
    seed_running_cdc_job(monkeypatch, "run-before-pause", status="completed", workspace_id="ws-a")
    _poll("run-before-pause", schedule_id="sched-resumed", lag=1.0, age=AGED)
    out = _summary()
    assert out["slo_status"] == "ok" and out["alerts"] == [] and out["active_count"] == 1


def test_schedule_deleted_while_its_last_run_still_runs(monkeypatch, schedules):
    """Edge case: the run is still going, so its stall is real and links the job."""
    seed_running_cdc_job(monkeypatch, "j-orphan", workspace_id="ws-a")
    _poll("j-orphan", schedule_id="sched-gone")
    (alert,) = _summary()["alerts"]
    assert alert["job_id"] == "j-orphan" and alert["severity"] == "critical"


def test_only_this_workspace_counts(monkeypatch, schedules):
    seed_running_cdc_job(monkeypatch, "j-b", workspace_id="ws-b")
    _poll("j-b", workspace_id="ws-b")
    out = _summary(workspace_id="ws-a")
    assert out["slo_status"] == "n_a" and out["pipelines"] == []


def test_an_unreadable_job_store_never_hides_a_stall(monkeypatch, schedules):
    from services.mongodb_service import get_mongodb_service

    store = get_mongodb_service()

    def down(*_a, **_k):
        raise ConnectionError("job store unreachable")

    monkeypatch.setattr(store, "get_database", down)
    _poll("j-unknown")
    out = _summary()
    assert out["slo_status"] == "critical"
    assert out["pipelines"][0]["liveness"] == "unverified"


def test_http_freshness_counts_live_pipelines_only(monkeypatch, schedules):
    from src.main import app

    schedules("sched-paused", enabled=False)
    seed_running_cdc_job(monkeypatch, "j-old", status="completed")
    _poll("j-old", schedule_id="sched-paused", workspace_id="")
    body = TestClient(app).get("/api/v1/ops/freshness?warn_seconds=60").json()
    assert body["slo_status"] == "n_a"
    assert body["alerts"] == [] and body["stale_count"] == 0
    assert body["pipelines"][0]["inactive_reason"] == "Its schedule is paused."


def test_a_schedule_run_stamps_its_schedule_on_every_cdc_poll(monkeypatch):
    """Root cause of schedule_id null: the engine read a request field that does not exist."""
    from src.transfer import cdc_transfer
    from src.transfer.models import EndpointConfig

    seen: dict[str, str] = {}

    def single(*_a, **kw):
        seen["schedule_id"] = kw["schedule_id"]
        return 0, [], {}, []

    monkeypatch.setattr(cdc_transfer, "_run_cdc_single_stream", single)
    source = EndpointConfig(kind="database", format="postgresql", extra={"schedule_id": "sched-7"})
    cdc_transfer.run_cdc_database_transfer(source, EndpointConfig(kind="database", format="mysql"), [], None,
                                           schedule_id="")
    assert seen["schedule_id"] == "sched-7"
    cdc_transfer.run_cdc_database_transfer(source, EndpointConfig(kind="database", format="mysql"), [], None,
                                           schedule_id="explicit")
    assert seen["schedule_id"] == "explicit"



# --- Review round: a scheduled route whose runs keep failing is a real stall -----------------


def _only_alert(out):
    assert out["slo_status"] == "critical", out["pipelines"]
    (alert,) = out["alerts"]
    return alert


def test_a_schedule_whose_runs_keep_failing_before_polling_is_critical(monkeypatch, schedules):
    """The source is down: every run fails before its first poll, and next_run_at keeps moving ahead."""
    schedules("sched-down", enabled=True, next_run_in=1800, last_status="failed", last_job_id="run-fail-9",
              last_run_ago=60)
    seed_running_cdc_job(monkeypatch, "run-ok", status="completed", workspace_id="ws-a")
    _poll("run-ok", schedule_id="sched-down", lag=1.0, age=6 * 3600)
    alert = _only_alert(_summary())
    assert alert["title"] == "CDC heartbeat stale" and alert["schedule_id"] == "sched-down"
    assert "the schedule's latest run failed before it polled" in alert["detail"]


def test_a_transient_backoff_is_critical_once_the_heartbeat_is_older_than_the_threshold(monkeypatch, schedules):
    schedules("sched-backoff", enabled=True, next_run_in=7200, last_status="failed", last_job_id="run-retry",
              last_run_ago=30)
    seed_running_cdc_job(monkeypatch, "run-before", status="completed", workspace_id="ws-a")
    _poll("run-before", schedule_id="sched-backoff", lag=1.0, age=900)
    assert _only_alert(_summary())["schedule_id"] == "sched-backoff"


def test_a_run_started_after_the_last_poll_that_never_polls_is_critical(monkeypatch, schedules):
    """The run claimed for the next slot hangs before polling; its slot is an hour late."""
    schedules("sched-hung", enabled=True, next_run_in=1800, last_status="completed", last_job_id="run-1",
              running_job_id="run-2")
    seed_running_cdc_job(monkeypatch, "run-1", status="completed", workspace_id="ws-a")
    _poll("run-1", schedule_id="sched-hung", lag=1.0, age=2 * 3600)
    alert = _only_alert(_summary())
    assert "its scheduled run was due" in alert["detail"]


def test_a_healthy_schedule_that_polled_on_its_last_slot_stays_ok(monkeypatch, schedules):
    schedules("sched-ok", enabled=True, next_run_in=600, last_status="completed", last_job_id="run-ok",
              last_run_ago=2900)
    seed_running_cdc_job(monkeypatch, "run-ok", status="completed", workspace_id="ws-a")
    _poll("run-ok", schedule_id="sched-ok", lag=1.0, age=3000)
    out = _summary()
    assert out["slo_status"] == "ok" and out["alerts"] == []


def test_a_healthy_schedule_whose_next_run_just_started_stays_ok(monkeypatch, schedules):
    schedules("sched-next", enabled=True, next_run_in=3540, last_status="completed", last_job_id="run-1",
              running_job_id="run-2")
    seed_running_cdc_job(monkeypatch, "run-1", status="completed", workspace_id="ws-a")
    _poll("run-1", schedule_id="sched-next", lag=1.0, age=3500)
    out = _summary()
    assert out["slo_status"] == "ok" and out["alerts"] == []


def test_a_purged_newest_run_of_an_overdue_enabled_schedule_still_alarms(monkeypatch, schedules):
    """Retention purged the run's record; the schedule is enabled and long overdue."""
    schedules("sched-purged", enabled=True, next_run_in=-3 * 3600, last_job_id="run-purged", last_status="completed")
    _poll("run-purged", schedule_id="sched-purged", lag=1.0, age=5 * 3600)
    out = _summary()
    assert out["pipelines"][0]["liveness"] == "scheduled"
    assert _only_alert(out)["schedule_id"] == "sched-purged"


def test_a_schedule_store_outage_never_hides_a_stall(monkeypatch, schedules):
    def down(*_a, **_k):
        raise RuntimeError("schedule store unreachable")

    monkeypatch.setattr(schedule_store, "list_schedules", down)
    seed_running_cdc_job(monkeypatch, "run-x", status="completed", workspace_id="ws-a")
    _poll("run-x", schedule_id="sched-x", lag=1.0, age=6 * 3600)
    out = _summary()
    assert out["pipelines"][0]["liveness"] == "unverified"
    assert _only_alert(out)["schedule_id"] == "sched-x"


def test_retired_heartbeats_are_forgotten_but_never_a_live_pipelines(monkeypatch, schedules):
    """The heartbeat table no longer grows for the life of the process (review: cost)."""
    day = ops_metrics.RETIRE_AFTER_SECONDS
    schedules("sched-live", enabled=True, next_run_in=-2 * day, last_job_id="live-newest")
    schedules("sched-paused", enabled=False)
    seed_running_cdc_job(monkeypatch, "live-old", status="completed", workspace_id="ws-a")
    seed_running_cdc_job(monkeypatch, "live-newest", status="completed", workspace_id="ws-a")
    seed_running_cdc_job(monkeypatch, "done", status="completed", workspace_id="ws-a")
    seed_running_cdc_job(monkeypatch, "paused-run", status="completed", workspace_id="ws-a")
    seed_running_cdc_job(monkeypatch, "still-running", workspace_id="ws-a")
    seed_running_cdc_job(monkeypatch, "recent-done", status="completed", workspace_id="ws-a")
    _poll("live-old", schedule_id="sched-live", age=3 * day)
    _poll("live-newest", schedule_id="sched-live", age=day + 3600)
    _poll("done", stream="done", age=day + 60)
    _poll("paused-run", schedule_id="sched-paused", stream="p", age=day + 60)
    _poll("still-running", stream="r", age=day + 60)
    _poll("recent-done", stream="recent", age=day - 600)

    first = _summary()
    assert {p["job_id"] for p in first["pipelines"]} == {
        "live-old", "live-newest", "done", "paused-run", "still-running", "recent-done"}
    kept = {key.rsplit("job_id=", 1)[1] for key in ops_metrics.snapshot()["pipeline_heartbeat_at"]}
    assert kept == {"live-newest", "still-running", "recent-done"}
    assert ops_metrics.snapshot()["pipeline_lag_seconds"].keys() == ops_metrics.snapshot()["pipeline_heartbeat_at"].keys()
    second = _summary()
    assert {a["job_id"] for a in second["alerts"]} == {"live-newest", "still-running"}
