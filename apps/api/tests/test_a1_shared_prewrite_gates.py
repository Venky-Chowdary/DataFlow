"""Story A1 — one pre-write gate sequence for every execution route.

``engine.py`` carried three copies of DDL identity → Decision Artifact →
create widths → contract → load history (buffered, DB-streaming,
file-streaming). They had drifted: only the streaming routes adopted
Validate's create-new widths, so on the buffered route a column Validate had
widened reached the CREATE at the narrower Map width (the QA round 11
quarantine, on the route that missed the fix).

These tests pin the shared helper's verdicts and that every route calls it —
a gate changed once changes on every route.
"""

from __future__ import annotations

import inspect
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

_API_ROOT = Path(__file__).resolve().parents[1]
if str(_API_ROOT) not in sys.path:
    sys.path.insert(0, str(_API_ROOT))

import src.transfer.engine as engine  # noqa: E402


class _Mongo:
    def __init__(self):
        self.status: list[tuple] = []
        self.fields: list[dict] = []

    def update_job_status(self, job_id, status, **kw):
        self.status.append((status, kw))

    def update_job_fields(self, job_id, fields):
        self.fields.append(fields)


def _request(**extra):
    return SimpleNamespace(
        destination=SimpleNamespace(format="postgresql"),
        source=SimpleNamespace(connector_id="c1", format="postgresql"),
        operation="transfer",
        validation_mode="strict",
        sync_mode="full_refresh_overwrite",
        skip_preflight=False,
        approved_ddl_identity_hash="",
        approved_decision_artifact_hash="",
        **extra,
    )


@pytest.fixture()
def gates(monkeypatch):
    """Every collaborator passes by default; each test flips the one it judges."""
    calls: dict = {"history": None}
    monkeypatch.setattr(engine, "_operator_contract_maps", lambda req, maps: maps)
    monkeypatch.setattr(engine, "_decision_stamped", lambda req: False)
    monkeypatch.setattr(engine, "_request_decision_artifact_payload", lambda req: None)
    monkeypatch.setattr(engine, "decision_artifact_source", lambda src, fmt: {})
    monkeypatch.setattr(engine, "_enforce_ddl_identity", lambda *a, **k: "")
    monkeypatch.setattr(engine, "_enforce_decision_artifact", lambda *a, **k: ("", {}))
    monkeypatch.setattr(engine, "enforce_or_create_contract", lambda *a, **k: "contract-1")

    def _history(mongo, job_id, rows, request, schema, **kw):
        calls["history"] = (list(rows), kw["row_count_hint"])
        return {"strict_blocked": False}

    monkeypatch.setattr(engine, "_compare_and_publish_load_history", _history)

    def run(mappings=None, pf=None, rows=None):
        mongo = _Mongo()
        out = engine._run_prewrite_gates(
            mongo=mongo,
            job_id="j1",
            request=_request(),
            mappings=mappings if mappings is not None else [],
            pf=pf if pf is not None else {},
            schema={},
            src_fmt="postgresql",
            dest_schema_types={},
            dest_table_exists_flag=False,
            history_rows=rows or [{"id": 1}],
            row_count_hint=7,
        )
        return out, mongo

    run.calls = calls
    return run


def test_all_gates_pass(gates):
    out, mongo = gates()
    assert out.refusal is None
    assert out.contract_id == "contract-1"
    assert gates.calls["history"] == ([{"id": 1}], 7)
    assert not [s for s, _ in mongo.status if s == "failed"]


def test_ddl_identity_mismatch_refuses_and_fails_the_job(gates, monkeypatch):
    monkeypatch.setattr(engine, "_enforce_ddl_identity", lambda *a, **k: "DDL drifted")
    out, mongo = gates()
    assert out.refusal is not None and not out.refusal.success
    assert out.refusal.error_details["reason"] == "ddl_identity_mismatch"
    assert mongo.status == [("failed", {"error": "DDL drifted", "phase": "failed", "progress_pct": 0})]
    assert gates.calls["history"] is None, "no later gate may run after a refusal"


def test_decision_artifact_mismatch_refuses(gates, monkeypatch):
    monkeypatch.setattr(engine, "_enforce_decision_artifact", lambda *a, **k: ("stale", {}))
    out, _ = gates()
    assert out.refusal.error_details["reason"] == "decision_artifact_mismatch"


def test_decision_artifact_is_recorded_on_the_job(gates, monkeypatch):
    art = {"content_hash": "h1", "x": 1}
    monkeypatch.setattr(engine, "_enforce_decision_artifact", lambda *a, **k: ("", art))
    out, mongo = gates()
    assert out.refusal is None
    assert mongo.fields == [{"decision_artifact": art, "decision_artifact_hash": "h1"}]


def test_contract_violation_refuses(gates, monkeypatch):
    def _violate(*a, **k):
        raise engine.ContractViolation("contract broken", ["col a"])

    monkeypatch.setattr(engine, "enforce_or_create_contract", _violate)
    out, _ = gates()
    assert out.refusal is not None
    assert out.refusal.error == "contract broken"


def test_strict_load_history_anomaly_refuses(gates, monkeypatch):
    monkeypatch.setattr(
        engine,
        "_compare_and_publish_load_history",
        lambda *a, **k: {"strict_blocked": True, "anomalies": ["null rate 90%"]},
    )
    out, mongo = gates()
    assert out.refusal is not None
    assert "null rate 90%" in out.refusal.error
    assert mongo.status[-1][1]["load_history_report"]["strict_blocked"] is True


def test_validate_create_widths_are_adopted_on_every_route(gates):
    """The buffered route used to skip this: CREATE at the Map width."""
    mappings = [{"source": "price", "target": "price", "target_type": "NUMERIC(2,1)"}]
    pf = {"stamped_mappings": [{"source": "price", "create_new": True, "target_type": "NUMERIC(3,1)"}]}
    out, _ = gates(mappings=mappings, pf=pf)
    assert out.refusal is None
    assert mappings[0]["target_type"] == "NUMERIC(3,1)"


def test_an_operator_override_is_never_widened(gates):
    mappings = [{"source": "price", "target": "price", "target_type": "NUMERIC(2,1)", "user_override": True}]
    pf = {"stamped_mappings": [{"source": "price", "create_new": True, "target_type": "NUMERIC(3,1)"}]}
    gates(mappings=mappings, pf=pf)
    assert mappings[0]["target_type"] == "NUMERIC(2,1)"


@pytest.mark.parametrize(
    "route",
    ["_execute_tracked_core", "_execute_streaming", "_execute_file_streaming"],
)
def test_every_route_runs_the_one_gate_sequence(route):
    """Structural pin: no route may grow its own copy of the gates again."""
    fn = getattr(engine.UniversalTransferEngine, route)
    src = inspect.getsource(fn)
    assert src.count("_run_prewrite_gates(") == 1, route
    for inline in ("_enforce_ddl_identity(", "_enforce_decision_artifact(", "enforce_or_create_contract("):
        assert inline not in src, f"{route} calls {inline} inline"
