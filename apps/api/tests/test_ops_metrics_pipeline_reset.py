"""services.ops_metrics keeps CDC pipeline state per process; tests must not share it.

Polls one test stamped used to age into a later test's freshness view
(heartbeat stale after 300 s), so a freshness test passed or failed with the
shard it ran in. ``reset_pipeline_metrics`` is the supported reset and the
autouse ``_isolate_cdc_pipeline_metrics`` fixture (tests/conftest.py) runs it
around every test. The two tests below run in file order.
"""

from __future__ import annotations

from services import ops_metrics


def test_a_poll_is_recorded():
    ops_metrics.record_cdc_poll(lag_seconds=99.0, lag_bytes=10, lag_basis="wal_bytes", job_id="leak-job",
                                stream="leak", schedule_id="leak-sched", workspace_id="ws-leak")
    snap = ops_metrics.snapshot()
    assert any("leak-job" in key for key in snap["pipeline_heartbeat_at"])


def test_the_next_test_starts_without_it():
    snap = ops_metrics.snapshot()
    for series in ("pipeline_lag_seconds", "pipeline_lag_bytes", "pipeline_polls_total", "pipeline_heartbeat_at"):
        assert snap[series] == {}, series
    assert snap["gauges"]["dataflow_cdc_lag_seconds"] == 0.0
    assert ops_metrics._pipeline_workspace == {}


def test_reset_keeps_job_counters():
    before = ops_metrics.snapshot()["counters"]["dataflow_jobs_total"]
    ops_metrics.record_job_outcome(status="completed")
    ops_metrics.record_cdc_poll(lag_seconds=1.0, job_id="j", stream="s")
    ops_metrics.reset_pipeline_metrics()
    snap = ops_metrics.snapshot()
    assert snap["counters"]["dataflow_jobs_total"] == before + 1
    assert snap["pipeline_heartbeat_at"] == {}
