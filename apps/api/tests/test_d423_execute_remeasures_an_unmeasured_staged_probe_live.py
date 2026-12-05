"""D423 live: Execute re-measures a NULL-cursor probe the plan could not finish.

A plan's NULL-cursor probe has the plan's step budget; Execute's preflight
gives it a larger share of what is left. But Execute reused the plan's staged
preflight (D308) whenever its fingerprint and destination schema matched, so
a probe that timed out at plan time was never measured at Execute: the job
ran on the plan's unmeasured warning and never got the larger budget.

Now a staged result whose NULL-cursor gate ran out of its budget is not
reused: Execute runs the gates, and the probe answers with Execute's budget.

PostgreSQL to PostgreSQL. The source is a view that sleeps per row (12 rows,
about 3 s for a full read). The plan's step budget is lowered to 1.5 s, so its
probe times out. A balanced plan warns on that and stages it; Confirm (the
``/copilot/confirm`` route, which builds the ``TransferRequest`` carrying the
plan's ``preflight_run_id``) starts the job. Nothing on the way is patched
but the plan's step budget. ``POST /api/transfer/execute`` takes no
``preflight_run_id``: Confirm is the Execute that binds a staged plan.

The cost: such a plan makes Execute rerun the whole preflight, not only this
probe, with up to 60 s for the probe.
"""

from __future__ import annotations

import os
import time
import uuid
from typing import Any

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

from tests.r13_mapping_harness import drop, pg_cfg, run_sql  # noqa: E402

_ROWS = 12
_SLOW_ROW_SECONDS = 0.25
_PLAN_STEP = 1.5  # the plan's NULL-cursor step budget under test (lowered, never raised)


@pytest.fixture
def slow_route(monkeypatch):
    from services import connector_executor, engine_pool
    from services.connector_store import create_connector, delete_connector

    cfg = pg_cfg()
    tag = uuid.uuid4().hex[:8]
    base, view, dst = f"d423x_b_{tag}", f"d423x_v_{tag}", f"d423x_d_{tag}"
    run_sql("postgresql", f"CREATE TABLE {base} (id int PRIMARY KEY, note varchar(20), updated_at timestamp)")
    run_sql(
        "postgresql",
        f"INSERT INTO {base} VALUES (%s, %s, %s)",  # nosec B608
        params=[(i, f"n{i}", f"2026-01-01 00:00:{i:02d}") for i in range(1, _ROWS + 1)],
    )
    # OFFSET 0 keeps the probe's IS NULL filter outside, so every row it reads
    # pays the sleep; no row is NULL, so "none" needs the whole scan.
    run_sql(
        "postgresql",
        f"CREATE VIEW {view} AS SELECT id, note, updated_at FROM (SELECT id, note, updated_at "
        f"FROM {base} WHERE (SELECT true FROM pg_sleep({_SLOW_ROW_SECONDS} + id * 0)) "
        "ORDER BY id OFFSET 0) s",
    )
    run_sql("postgresql", f"CREATE TABLE {dst} (id int PRIMARY KEY, note varchar(20), updated_at timestamp)")
    src = create_connector({"name": f"s-{tag}", "type": "postgresql", "role": "source", **cfg})
    dstc = create_connector({"name": f"d-{tag}", "type": "postgresql", "role": "destination", **cfg})
    monkeypatch.delenv("DATAFLOW_TOOL_DEADLINE_SECONDS", raising=False)
    connector_executor.reset_for_tests()
    engine_pool.reset_for_tests()
    try:
        yield {"src": src, "dst": dstc, "view": view, "dst_t": dst}
    finally:
        delete_connector(src.id)
        delete_connector(dstc.id)
        run_sql("postgresql", f"DROP VIEW IF EXISTS {view}")
        drop("postgresql", base)
        drop("postgresql", dst)


def _null_cursor_gate(result: dict[str, Any]) -> dict[str, Any]:
    return next(g for g in result.get("gates") or [] if g.get("id") == "g_nullable_cursor")


def test_execute_measures_the_probe_a_plan_could_not_finish(slow_route, monkeypatch):
    import services.null_cursor_probe as ncp
    import services.staged_preflight as staged_mod
    from conftest import spend_pilot_ack
    from src.ai.copilot.tools import get_pilot_tools
    from src.transfer.engine import UniversalTransferEngine

    monkeypatch.setattr(ncp, "NULL_CURSOR_STEP_SECONDS", _PLAN_STEP, raising=False)
    submitted: list[Any] = []
    real_create = UniversalTransferEngine._create_pending_job

    def create(self: Any, request: Any, *args: Any, **kwargs: Any) -> Any:
        submitted.append(request)
        return real_create(self, request, *args, **kwargs)

    monkeypatch.setattr(UniversalTransferEngine, "_create_pending_job", create)

    # --- Plan (balanced): the probe runs out of the plan's budget; it warns.
    staged = get_pilot_tools().execute("start_transfer", {
        "source_connector_id": slow_route["src"].id, "source_table": slow_route["view"],
        "dest_connector_id": slow_route["dst"].id, "dest_table": slow_route["dst_t"],
        "sync_mode": "incremental_append", "primary_key": "id", "cursor_column": "updated_at",
        "cursor_semantics": "modification_timestamp",
        "validation_mode": "balanced",
    })
    assert staged.success, staged.error
    run_id = str(staged.output["preview"]["preflight_run_id"])
    plan_result = staged_mod._RUNS[run_id]["result"]
    plan_gate = _null_cursor_gate(plan_result)
    assert plan_gate["status"] == "warn", plan_gate
    assert plan_gate["details"]["probe_status"] == ncp.TIMED_OUT, plan_gate
    assert f"({_PLAN_STEP:g}s)" in plan_gate["message"], plan_gate["message"]

    # --- Execute: the job's preflight probes again, with Execute's budget.
    execute_gates: list[dict[str, Any]] = []
    budgets: list[float] = []
    real_build, real_budget = ncp.build_cursor_value_gates, ncp._probe_budget_seconds

    def build(**kwargs: Any):
        gate, blockers = real_build(**kwargs)
        execute_gates.append(dict(gate or {}))
        return gate, blockers

    def budget() -> float:
        budgets.append(real_budget())
        return budgets[-1]

    monkeypatch.setattr(ncp, "build_cursor_value_gates", build)
    monkeypatch.setattr(ncp, "_probe_budget_seconds", budget)
    job_id = spend_pilot_ack(staged.output["ack_id"], "d423x-test")["job_id"]
    assert [r.preflight_run_id for r in submitted] == [run_id], submitted
    deadline = time.time() + 240
    job: dict[str, Any] = {}
    while time.time() < deadline:
        job = dict(get_pilot_tools().execute("get_job", {"job_id": job_id}).output or {})
        if job.get("status") not in {None, "", "pending", "queued", "running", "starting"}:
            break
        time.sleep(0.5)

    # Before: the staged result stood in for Execute's check, so the probe
    # never ran again and the job ran with the plan's unmeasured warning.
    assert execute_gates, f"Execute reused the plan's unmeasured probe: {job.get('status')} {job.get('error')}"
    gate = execute_gates[0]
    assert gate["details"]["probe_status"] == "ran", gate
    assert gate["details"]["null_count"] == 0 and gate["details"]["null_count_exact"] is True, gate
    assert gate["status"] != "block", gate
    assert budgets and min(budgets) > _ROWS * _SLOW_ROW_SECONDS > _PLAN_STEP, budgets
    assert job.get("status") in {"completed", "completed_with_warnings"}, (job.get("error"), job.get("error_message"), [g for g in (job.get("preflight") or {}).get("gates") or [] if g.get("status") == "block"])
    landed = run_sql("postgresql", f"SELECT COUNT(*) FROM {slow_route['dst_t']}")  # nosec B608
    assert int(landed[0][0]) == _ROWS


@pytest.mark.parametrize(
    "details,reused",
    [
        ({"probe_status": "timed_out", "null_count": 0, "null_count_exact": True}, False),
        ({"probe_status": "ran", "null_count": 1, "null_count_exact": False}, False),  # "at least 1"
        ({"probe_status": "ran", "null_count": 0, "null_count_exact": True}, True),  # measured: reused
    ],
    ids=["timed-out", "count-unfinished", "measured"],
)
def test_only_a_measured_null_cursor_gate_is_reused(details, reused):
    import services.staged_preflight as staged_mod

    run_id = f"d423x_{uuid.uuid4().hex[:8]}"
    result = {"passed": True, "gates": [{"id": "g_nullable_cursor", "status": "warn", "details": details}]}
    staged_mod.remember_staged_preflight(run_id, "fp", result, schema_version="v1")
    with staged_mod.bind_staged_preflight(run_id, "fp", "v1"):
        assert (staged_mod.staged_preflight_for_bound() is not None) is reused
