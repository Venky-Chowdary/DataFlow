"""D234 — a plan never shows a block-severity coercion beside safe_to_start=true.

The MCP plan graded coercions in the mapping pipeline, then applied column
transforms, the declared source zone and the contracts it signed, and ran
preflight on that final set. Coercions stayed graded on the first draft:
``ts TIMESTAMPTZ -> DATE`` lossy/block beside an identical ``tstz`` graded
preserve, and ``safe_to_start`` true. 23b65cbbc re-graded only for signed
contracts. Now the plan re-grades its final mapping set with the same
validator, and an uncleared block keeps ``safe_to_start`` false.
"""

from __future__ import annotations

import pytest

from src.ai.copilot.transfer_tools import (
    _apply_final_coercion_blockers,
    _is_execute_cleared,
    _regrade_signed_coercions,
    _uncleared_coercion_blocks,
)

_STALE = {
    "coercion_issues": [{
        "source": "ts", "target": "ts", "source_type": "TIMESTAMP",
        "target_type": "date", "lossy": True, "severity": "block",
        "message": "ts (TIMESTAMP) → ts (date)",
    }],
    "quality_issues": ["ts (TIMESTAMP) → ts (date)"],
}


def _row(src, tgt, s_type, t_type, transform="none", **extra):
    return {"source": src, "target": tgt, "source_type": s_type, "target_type": t_type,
            "transform": transform, "create_new": True,
            "assignment_strategy": "identity_passthrough", **extra}


def test_zone_declared_on_the_final_mapping_clears_the_stale_block():
    final = [_row("ts", "ts", "TIMESTAMP", "date", "assume_timezone:UTC"),
             _row("tstz", "tstz", "TIMESTAMPTZ(3)", "date")]
    out = _regrade_signed_coercions(
        _STALE, final, dest_db_type="mongodb", dest_exists=False,
        samples={"ts": ["2024-01-01 10:00:00"], "tstz": ["2024-01-01 10:00:00+00:00"]},
    )
    assert not _uncleared_coercion_blocks(out), out["coercion_issues"]
    assert "ts (TIMESTAMP) → ts (date)" not in out["quality_issues"]


def test_a_real_lossy_final_mapping_still_blocks_safe_to_start():
    final = [_row("amt", "amt", "DECIMAL(14,4)", "DECIMAL(8,2)", create_new=False,
                  assignment_strategy="optimal_bipartite_hungarian")]
    out = _regrade_signed_coercions(
        {"coercion_issues": []}, final, dest_db_type="postgresql", dest_exists=True,
    )
    assert _uncleared_coercion_blocks(out), out["coercion_issues"]
    assert all(i["severity"] == "block" and i["lossy"] for i in out["coercion_issues"])


@pytest.mark.parametrize(
    "target,pin,blocked",
    [
        ("TIMESTAMP(7) WITH TIME ZONE", (True, "confirmed UTC"), False),
        ("TIMESTAMP(9) WITH TIME ZONE", (True, "confirmed UTC"), False),
        ("TIMESTAMP(6) WITH TIME ZONE", (True, "confirmed UTC"), True),
        ("TIMESTAMP(7) WITH TIME ZONE", (False, "session unverified"), True),
    ],
)
def test_oracle_final_coercion_uses_the_probed_session(target, pin, blocked, monkeypatch):
    from services.oracle_session_scope import oracle_pin_bound
    from services.source_engine_scope import active_source_engine

    def no_second_probe(_cfg):
        raise AssertionError("final coercion grading must reuse the destination probe")

    monkeypatch.setattr("services.oracle_session_scope.probe_oracle_utc_pin", no_second_probe)
    final = [_row("tstz", "tstz", "DATETIMEOFFSET(7)", target)]
    out = _regrade_signed_coercions(
        {"coercion_issues": []},
        final,
        source_db_type="sqlserver",
        dest_db_type="oracle",
        dest_exists=False,
        dest_config={"type": "oracle"},
        oracle_pin=pin,
    )
    assert _uncleared_coercion_blocks(out) is blocked
    assert not oracle_pin_bound()
    assert active_source_engine() != "sqlserver"


@pytest.mark.parametrize("initial_decision", ["approve", "review", ""])
def test_final_coercion_block_updates_preflight_and_decision(initial_decision):
    preflight = {
        "passed": True,
        "gates": [{"id": "g1", "status": "pass"}],
        "blockers": [],
        "proof_bundle": {
            "passed": True,
            "transfer_decision": {"decision": initial_decision, "reason": "No blocking issues detected"},
        },
    }
    mapping = {"coercion_issues": [
        {"source": "ts", "target": "ts", "severity": "block", "message": "ts narrows"},
        {"source": "other", "severity": "warn", "message": "warning only"},
    ]}
    out = _apply_final_coercion_blockers(preflight, mapping, dest_kind="oracle", validation_mode="strict")
    assert out["passed"] is False
    assert any("ts narrows" in b["message"] for b in out["blockers"])
    decision = out["proof_bundle"]["transfer_decision"]
    assert decision["decision"] == "block"
    assert "ts narrows" in decision["reason"]
    assert not _is_execute_cleared(out)


def test_final_coercion_warnings_do_not_block_preflight():
    preflight = {"passed": True, "proof_bundle": {"transfer_decision": {"decision": "approve"}}}
    out = _apply_final_coercion_blockers(
        preflight, {"coercion_issues": [{"severity": "warn", "message": "warning"}]},
        dest_kind="oracle", validation_mode="strict",
    )
    assert out == preflight
    assert _is_execute_cleared(out)
