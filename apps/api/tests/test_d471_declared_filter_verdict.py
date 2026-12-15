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
    # A value comparison whose only gap is the declared filter.
    report = build_parity_report(_job(
        {
            "passed": True,
            "coverage": "full_checksum",
            "checksum_scope": "whole_table",
            "source_checksum_provenance": "independent_source_reread",
            "source_checksum": "abc",
            "target_checksum": "abc",
            "source_rows": 30,
            "target_rows": 29,
            "identity_hash_aligned": True,
        },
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


def test_job_api_and_parity_report_share_the_score_for_the_checksum_shape():
    """Job 6b01ca93: a stored 100 must not be what the list or the report show."""
    from services.job_list_view import slim_job_for_list
    from services.job_trust import present_job_trust
    from src.transfer.models import sanitize_job_for_api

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
    job["trust_score"] = 100
    listed = present_job_trust(slim_job_for_list(job), job)
    detail = present_job_trust(sanitize_job_for_api(job), job)
    report = build_parity_report(job, reread=False)
    shown = report["evidence"]["trust_score"]
    assert listed["trust_score"] == detail["trust_score"] == shown
    assert shown != 100
    assert listed["trust_score_recorded"] == 100
    assert job["trust_score"] == 100


def test_list_projection_keeps_the_mapping_hash_so_scores_match():
    """A mapping hash with connector releases and no ddl hash is 100 A everywhere.

    The list query used to drop ``mapping_proof``, so this shape scored 89 B
    on the list and 100 A on detail and on the parity report.
    """
    import json

    from services.job_list_view import (
        apply_job_list_projection,
        job_list_mongo_projection,
        slim_job_for_list,
    )
    from services.job_trust import present_job_trust
    from src.transfer.models import sanitize_job_for_api

    job = _job(
        {
            "passed": True,
            "phase": "post_write",
            "coverage": "full_checksum",
            "checksum_scope": "whole_table",
            "source_checksum_provenance": "independent_source_reread",
            "source_checksum": "abc",
            "target_checksum": "abc",
            "source_rows": 10,
            "target_rows": 10,
            "identity_hash_aligned": True,
        },
        mapping_proof={
            "mapping_hash": "map-abc",
            "pairs": [{"source": "id", "dest": "id"}] * 40,
            "mappings": [{"source": "id"}] * 40,
        },
        connector_versions={
            "source": "psycopg 3.2.1",
            "destination": "snowflake-connector 3.6.0",
        },
    )
    job["trust_score"] = 100
    projection = job_list_mongo_projection()
    assert projection.get("mapping_proof") != 0
    assert projection["mapping_proof.pairs"] == 0
    listed_doc = apply_job_list_projection(job)
    assert listed_doc["mapping_proof"] == {"mapping_hash": "map-abc"}
    listed = slim_job_for_list(listed_doc)
    detail = present_job_trust(sanitize_job_for_api(job), job)
    report = build_parity_report(job, reread=False)
    shown = report["evidence"]["trust_score"]
    assert listed["trust_score"] == detail["trust_score"] == shown
    assert shown == 100
    assert listed["trust"]["grade"] == detail["trust"]["grade"] == "A"
    assert listed["trust_score_recorded"] == 100
    assert job["trust_score"] == 100

    # The stream and the rename response recompute the stored score too.
    bare = _job(
        {
            "passed": True,
            "phase": "post_write",
            "coverage": "full_checksum",
            "checksum_scope": "whole_table",
            "source_checksum_provenance": "independent_source_reread",
            "source_checksum": "abc",
            "target_checksum": "abc",
            "source_rows": 10,
            "target_rows": 10,
            "identity_hash_aligned": True,
        },
    )
    bare["trust_score"] = 100
    bare["name"] = "orders"
    bare["_id"] = "job-stream"

    class _Store:
        def get_job(self, job_id):
            return dict(bare)

        def is_job_name_taken(self, *_args, **_kwargs):
            return False

        def update_job_fields(self, _job_id, fields):
            bare.update(fields)
            return True

    import importlib

    router = importlib.import_module("src.routers.connectors_router")

    previous_store = router.get_mongodb_service
    previous_access = router._can_access_job
    previous_mutate = router._can_mutate_job
    router.get_mongodb_service = lambda: _Store()
    router._can_access_job = lambda _request, _job: True
    router._can_mutate_job = lambda _request, _job: True
    try:
        frame, _terminal = router._job_stream_frame("job-stream")
        payload = json.loads(frame.removeprefix("data: ").strip())
        assert payload["trust_score"] == compute_job_trust(bare)["score"]
        assert payload["trust_score"] != 100
        assert payload["trust_score_recorded"] == 100
        assert payload["trust"]["grade"] != "A"

        import asyncio

        class _Request:
            async def json(self):
                return {"name": "orders renamed"}

        renamed = asyncio.run(router.patch_transfer_job("job-stream", _Request()))
        assert renamed["trust_score"] == compute_job_trust(bare)["score"]
        assert renamed["trust_score"] != 100
        assert renamed["trust_score_recorded"] == 100
        assert renamed["trust"]["grade"] != "A"
    finally:
        router.get_mongodb_service = previous_store
        router._can_access_job = previous_access
        router._can_mutate_job = previous_mutate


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


def test_redis_count_only_with_a_declared_filter_stays_unverifiable():
    report = build_parity_report(_job(
        {"passed": True, "coverage": "row_count", "source_rows": 30, "target_rows": 29},
        {"sync_mode": "full_refresh_overwrite", "engine": "redis"},
        source_type="redis",
        row_accounting=_ledger(1, 29, 0, True),
    ), reread=False)
    assert report["verdict"] == "unverifiable", report["verdict_reason"]
    assert "declared source filter" in report["verdict_reason"]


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
