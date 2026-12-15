"""DW-D471 / DW-D481: the parity verdict owns the Jobs badge.

A balanced ledger whose only gap is a declared source filter must not come
back unexplained. An unbalanced ledger keeps the unexplained count. A full
checksum whose certificate will not say proven must not also score grade A.
"""

from __future__ import annotations

from services.job_trust import compute_job_trust
from services.parity_report import build_parity_report


def _job(recon: dict, dest: dict | None = None, **extra: object) -> dict:
    return {
        "_id": "job-1",
        "status": "completed",
        "reconciliation": recon,
        "destination_summary": {
            "table": "orders",
            "primary_key_columns": ["id"],
            "sync_mode": "full_refresh_overwrite",
            **(dest or {}),
        },
        **extra,
    }


def _ledger(filtered: int, dest_count: int, unaccounted: int, balanced: bool) -> dict:
    return {
        "conservation_kind": "overwrite",
        "rows_written_source": "dest_count",
        "rows_read": 30,
        "dest_count": dest_count,
        "rows_quarantined": 0,
        "rows_skipped": 0,
        "rows_source_filtered": filtered,
        "unaccounted": unaccounted,
        "balanced": balanced,
    }


def test_balanced_declared_filter_is_not_unexplained():
    report = build_parity_report(_job(
        {"passed": True, "source_rows": 30, "target_rows": 29},
        row_accounting=_ledger(1, 29, 0, True),
    ), reread=False)
    assert report["verdict"] != "unexplained", report["verdict_reason"]
    assert report["verdict"] in {"explained", "proven"}
    assert report["parity"]["unexplained"] == 0


def test_unbalanced_ledger_stays_unexplained_with_the_count():
    report = build_parity_report(_job(
        {"passed": False, "source_rows": 30, "target_rows": 25},
        row_accounting=_ledger(1, 25, 4, False),
    ), reread=False)
    assert report["verdict"] == "unexplained", report["verdict_reason"]
    assert report["parity"]["unexplained"] == 5


def test_unaccounted_remainder_is_not_spent_against_the_filter():
    report = build_parity_report(_job(
        {"passed": False, "source_rows": 30, "target_rows": 29},
        row_accounting=_ledger(1, 29, 1, False),
    ), reread=False)
    assert report["verdict"] == "unexplained", report["verdict_reason"]
    assert report["parity"]["unexplained"] == 1


def test_full_checksum_without_a_certificate_is_not_grade_a():
    """Job 6b01ca93: cells match, the certificate refuses proven, the score was 100 A."""
    job = _job({
        "passed": True,
        "phase": "post_write",
        "coverage": "full_checksum",
        "checksum_scope": "whole_table",
        "source_checksum_provenance": "independent_source_reread",
        "source_checksum": "abc",
        "target_checksum": "abc",
        "source_rows": 10,
        "target_rows": 10,
    })
    report = build_parity_report(job, reread=False)
    trust = compute_job_trust(job)
    assert report["verdict"] == "unverifiable", report["verdict_reason"]
    assert trust["grade"] != "A"
    assert trust["score"] < 90


def test_redis_count_only_stays_unverifiable_and_not_grade_a():
    job = _job(
        {"passed": True, "coverage": "row_count", "source_rows": 30, "target_rows": 30},
        {"sync_mode": "full_refresh_overwrite", "engine": "redis"},
    )
    job["source_type"] = "redis"
    report = build_parity_report(job, reread=False)
    trust = compute_job_trust(job)
    assert report["verdict"] == "unverifiable", report["verdict_reason"]
    assert trust["grade"] != "A"
