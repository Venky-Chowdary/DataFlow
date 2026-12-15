"""Composite job trust score proofs — Gate-8 assurance honesty."""

from __future__ import annotations

from services.job_trust import (
    attach_trust_to_updates,
    compute_job_trust,
    has_full_checksum_proof,
    is_append_delta_proof,
)


def _with_certificate(job: dict) -> dict:
    """A complete certificate: ddl hash, mapping hash, and connector releases."""
    out = dict(job)
    out.setdefault("mapping_proof", {"mapping_hash": "map-1"})
    dest = dict(out.get("destination_summary") or {})
    dest.setdefault("ddl_hash", "ddl-1")
    out["destination_summary"] = dest
    out.setdefault("connector_versions", {
        "source": "psycopg 3.2.1",
        "destination": "snowflake-connector 3.6.0",
    })
    recon = out.get("reconciliation")
    if isinstance(recon, dict) and recon.get("source_checksum_provenance") == "independent_source_reread":
        recon = dict(recon)
        recon.setdefault("identity_hash_aligned", True)
        out["reconciliation"] = recon
    return out


def test_clean_completed_job_high_trust() -> None:
    trust = compute_job_trust(_with_certificate({
        "status": "completed",
        "records_processed": 1000,
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "reconciliation": {
            "passed": True,
            "assurance_level": "full_checksum",
            "source_checksum_provenance": "independent_source_reread",
            "coverage": "full_checksum",
            "phase": "post_write_verified",
            "source_checksum": "aaa",
            "target_checksum": "aaa",
        },
    }))
    assert trust["score"] >= 90
    assert trust["grade"] == "A"
    assert trust["next_action"]["code"] == "ok"


def test_missing_certificate_is_not_grade_a() -> None:
    """The same clean checksum without ddl, mapping, or connector releases."""
    trust = compute_job_trust({
        "status": "completed",
        "records_processed": 1000,
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "reconciliation": {
            "passed": True,
            "assurance_level": "full_checksum",
            "source_checksum_provenance": "independent_source_reread",
            "coverage": "full_checksum",
            "phase": "post_write_verified",
            "source_checksum": "aaa",
            "target_checksum": "aaa",
            "identity_hash_aligned": True,
        },
    })
    assert trust["score"] < 90
    assert trust["grade"] != "A"
    note = next(f["note"] for f in trust["factors"] if f["id"] == "reconcile")
    assert "certificate will not say proven" in note.lower()


def test_passed_without_assurance_not_grade_a() -> None:
    """passed=True alone must not invent Verified / grade A."""
    trust = compute_job_trust({
        "status": "completed",
        "records_processed": 1000,
        "rejected_rows": 0,
        "reconciliation": {"passed": True},
    })
    assert trust["score"] <= 89
    assert trust["grade"] != "A"
    factor = next(f for f in trust["factors"] if f["id"] == "reconcile")
    assert factor["score"] <= 70
    assert "incomplete" in factor["note"].lower() or "without" in factor["note"].lower()


def test_writer_ack_not_full_gate8() -> None:
    full = compute_job_trust({
        "status": "completed",
        "records_processed": 1000,
        "rejected_rows": 0,
        "reconciliation": {
            "passed": True,
            "assurance_level": "full_checksum",
            "source_checksum": "a",
            "target_checksum": "a",
            "phase": "post_write_verified",
        },
    })
    ack = compute_job_trust({
        "status": "completed",
        "records_processed": 1000,
        "rejected_rows": 0,
        "reconciliation": {
            "passed": True,
            "phase": "post_write_writer_ack",
            "assurance_level": "writer_ack",
            "message": "Transfer verified by writer: 10 rows written (read-back verifier not available)",
            "source_checksum": "abc",
        },
    })
    assert ack["score"] < full["score"]
    assert ack["grade"] != "A"
    factor = next(f for f in ack["factors"] if f["id"] == "reconcile")
    assert "writer" in factor["note"].lower()
    assert factor["score"] <= 58


def test_sample_not_full_checksum_grade_a() -> None:
    trust = compute_job_trust({
        "status": "completed",
        "records_processed": 1000,
        "rejected_rows": 0,
        "reconciliation": {
            "passed": True,
            "assurance_level": "sample",
            "coverage": "sample",
            "phase": "post_write_sample_verified",
            "sample_compare": {"passed": True, "compared": 5},
        },
    })
    assert trust["score"] <= 89
    assert trust["grade"] != "A"
    factor = next(f for f in trust["factors"] if f["id"] == "reconcile")
    assert factor["score"] <= 68
    assert "sample" in factor["note"].lower()


def test_file_export_unproven_caps_trust() -> None:
    trust = compute_job_trust({
        "status": "completed",
        "records_processed": 100,
        "rejected_rows": 0,
        "reconciliation": {
            "passed": True,
            "unproven": True,
            "skipped_readback": True,
            "phase": "post_write_skipped",
            "assurance_level": "none",
            "message": "File/object export wrote successfully — Gate-8 cell fidelity unproven",
        },
    })
    assert trust["score"] <= 89
    assert trust["grade"] != "A"
    factor = next(f for f in trust["factors"] if f["id"] == "reconcile")
    assert factor["score"] <= 45
    assert "unproven" in factor["note"].lower()


def test_writer_ack_completeness_is_not_100() -> None:
    trust = compute_job_trust({
        "status": "completed",
        "records_processed": 150_000,
        "rejected_rows": 0,
        "reconciliation": {
            "passed": True,
            "assurance_level": "writer_ack",
            "phase": "post_write_writer_ack",
            "source_checksum": "abc",
        },
    })
    completeness = next(f for f in trust["factors"] if f["id"] == "completeness")
    assert completeness["score"] <= 82
    assert "writer" in completeness["note"].lower()


def test_write_pass_dest_readback_is_not_full_checksum_grade_a() -> None:
    trust = compute_job_trust({
        "status": "completed",
        "records_processed": 150_000,
        "rejected_rows": 0,
        "reconciliation": {
            "passed": True,
            "assurance_level": "write_pass_dest_readback",
            "coverage": "write_pass_dest_readback",
            "phase": "post_write_write_pass",
            "source_checksum": "aaa",
            "target_checksum": "aaa",
            "source_checksum_provenance": "write_pass_fingerprints",
            "migration_proven": False,
        },
    })
    assert trust["grade"] != "A"
    assert not has_full_checksum_proof({
        "passed": True,
        "assurance_level": "write_pass_dest_readback",
        "source_checksum": "aaa",
        "target_checksum": "aaa",
        "source_checksum_provenance": "remapped_source_rows",
    })
    factor = next(f for f in trust["factors"] if f["id"] == "reconcile")
    assert factor["score"] <= 82
    assert "not independently" in factor["note"].lower() or "write-pass" in factor["note"].lower()


def test_has_full_checksum_proof() -> None:
    assert has_full_checksum_proof({
        "passed": True,
        "assurance_level": "full_checksum",
        "source_checksum_provenance": "independent_source_reread",
        "source_checksum": "x",
        "target_checksum": "x",
    })
    # A stored full_checksum label over a digest nobody re-read from the
    # source is not credit — the proof classifier files it under ``none``.
    assert not has_full_checksum_proof({
        "passed": True,
        "assurance_level": "full_checksum",
        "source_checksum": "x",
        "target_checksum": "x",
    })
    assert not has_full_checksum_proof({
        "passed": True,
        "assurance_level": "writer_ack",
        "source_checksum": "x",
    })
    assert not has_full_checksum_proof({
        "passed": True,
        "assurance_level": "write_pass_dest_readback",
        "source_checksum": "x",
        "target_checksum": "x",
        "source_checksum_provenance": "write_pass_fingerprints",
    })
    assert not has_full_checksum_proof({"passed": True})
    append = {
        "passed": True,
        "assurance_level": "row_count",
        "coverage": "row_count",
        "phase": "post_write_row_count",
        "checksum_scope": "whole_table_not_comparable",
        "source_checksum": "aaa",
        "target_checksum": "bbb",
        "checksum_match": False,
    }
    assert is_append_delta_proof(append)
    assert not has_full_checksum_proof(append)


def test_append_delta_pass_does_not_say_investigate_gate8() -> None:
    trust = compute_job_trust({
        "status": "completed",
        "records_processed": 200,
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "reconciliation": {
            "passed": True,
            "phase": "post_write_row_count",
            "assurance_level": "row_count",
            "coverage": "row_count",
            "checksum_scope": "whole_table_not_comparable",
            "source_checksum": "aaa",
            "target_checksum": "bbb",
            "checksum_match": False,
            "migration_proven": False,
            "message": "Append delta verified (200 row(s) appended: 100 → 300).",
        },
    })
    factor = next(f for f in trust["factors"] if f["id"] == "reconcile")
    assert "append delta" in factor["note"].lower()
    assert trust["grade"] != "A"
    assert trust["score"] <= 89
    assert trust["next_action"]["code"] == "append_delta"
    assert "investigate" not in trust["next_action"]["label"].lower()


def test_writer_ack_success_does_not_say_re_run_validate() -> None:
    """flights-1m completed writer_ack — next action is identity, not Validate."""
    trust = compute_job_trust({
        "status": "completed",
        "records_processed": 1_000_000,
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "reconciliation": {
            "passed": True,
            "phase": "post_write_writer_ack",
            "assurance_level": "writer_ack",
            "source_checksum": "ddbe7569",
            "target_checksum": "ddbe7569",
            "migration_proven": False,
            "message": "Writer acknowledgment for 1000000 row(s)",
        },
    })
    assert trust["next_action"]["code"] == "identity_key"
    assert "validate" not in trust["next_action"]["detail"].lower() or "will not upgrade" in trust["next_action"]["detail"].lower()
    assert "investigate" not in trust["next_action"]["label"].lower()


def test_write_pass_success_does_not_say_investigate_gate8() -> None:
    trust = compute_job_trust({
        "status": "completed",
        "records_processed": 1_000_000,
        "rejected_rows": 0,
        "reconciliation": {
            "passed": True,
            "phase": "post_write_write_pass",
            "assurance_level": "write_pass_dest_readback",
            "source_checksum": "ddbe7569",
            "target_checksum": "ddbe7569",
            "migration_proven": False,
        },
    })
    assert trust["next_action"]["code"] == "identity_key"
    assert "investigate" not in trust["next_action"]["label"].lower()


def test_quarantine_lowers_score() -> None:
    trust = compute_job_trust({
        "status": "completed_with_quarantine",
        "records_processed": 100,
        "rejected_rows": 40,
        "reconciliation": {
            "passed": True,
            "assurance_level": "full_checksum",
            "source_checksum": "a",
            "target_checksum": "a",
        },
    })
    assert trust["score"] < 85
    assert trust["next_action"]["code"] == "quarantine"


def test_closed_quarantine_ledger_does_not_keep_review_cta() -> None:
    trust = compute_job_trust({
        "status": "completed_with_quarantine",
        "records_processed": 100,
        "rejected_rows": 40,
        "quarantine_closure": {
            "verdict": "closed",
            "open_count": 0,
            "promoted_count": 40,
            "durable_count": 40,
            "migration_proven": False,
        },
        "reconciliation": {
            "passed": True,
            "assurance_level": "full_checksum",
            "source_checksum_provenance": "independent_source_reread",
            "source_checksum": "a",
            "target_checksum": "a",
        },
    })
    q = next(f for f in trust["factors"] if f["id"] == "quarantine")
    assert q["score"] == 100
    assert "remediation" in q["note"].lower() or "landed" in q["note"].lower()
    assert trust["next_action"]["code"] == "quarantine_closed"
    assert "migration_proven" not in trust["next_action"]["label"].lower()


def test_reconcile_fail_next_action() -> None:
    trust = compute_job_trust({
        "status": "failed",
        "records_processed": 50,
        "rejected_rows": 0,
        "reconciliation": {"passed": False, "message": "checksum mismatch"},
    })
    assert trust["score"] < 50
    # Failed status prefers resume over reconcile.
    assert trust["next_action"]["code"] == "resume"


def test_attach_trust_only_on_terminal() -> None:
    running = {"phase": "load"}
    attach_trust_to_updates("running", running)
    assert "trust" not in running

    done: dict = _with_certificate({
        "records_processed": 10,
        "rejected_rows": 0,
        "reconciliation": {
            "passed": True,
            "assurance_level": "full_checksum",
            "source_checksum_provenance": "independent_source_reread",
            "source_checksum": "a",
            "target_checksum": "a",
        },
    })
    attach_trust_to_updates("completed", done)
    assert done["trust_score"] >= 90
    assert done["trust"]["grade"] == "A"


def test_quarantine_rate_uses_rows_read_not_rows_written() -> None:
    from services.job_trust import compute_job_trust

    job = {
        "status": "completed_with_quarantine",
        "records_processed": 1,
        "rejected_rows": 2,
        "destination_summary": {
            "rows_written": 1,
            "rejected_rows": 2,
            "row_accounting": {"rows_read": 3, "rows_quarantined": 2},
        },
    }
    trust = compute_job_trust(job)
    note = next(f["note"] for f in trust["factors"] if f["id"] == "quarantine")
    assert note == "2 open quarantined (66.7% of rows read).", note


def test_keyed_append_delta_does_not_claim_the_destination_grew() -> None:
    trust = compute_job_trust({
        "status": "completed",
        "records_processed": 3,
        "rejected_rows": 0,
        "coerced_null_rows": 0,
        "destination_summary": {"duplicate_policy": "dedupe_skip"},
        "reconciliation": {
            "passed": True,
            "phase": "post_write_row_count",
            "assurance_level": "row_count",
            "coverage": "row_count",
            "checksum_scope": "whole_table_not_comparable",
            "checksum_match": False,
            "migration_proven": False,
        },
    })
    assert trust["next_action"]["code"] == "append_delta"
    assert "grew" not in trust["next_action"]["detail"].lower()
    assert "duplicate rows" in trust["next_action"]["detail"].lower()
