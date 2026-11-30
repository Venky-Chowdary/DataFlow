"""DW-D407 retry sync-mode alias, and DW-D72 UUID wire confidence.

A cancelled incremental_deduped job is retried as upsert so the second pass
re-reads the source. That alias is the same key-idempotent decision, not
drift. UUID → VARCHAR(36)/CHAR(36) on an engine with no UUID type scores 1.0
and is not a fidelity loss. A real mode change and a bare VARCHAR still refuse.
"""

from __future__ import annotations

import pytest

from services.create_new_risk_stamp import apply_create_new_risk_stamps
from services.decision_kernel.execute_gate import (
    build_artifact_from_mappings,
    enforce_decision_artifact,
)
from services.full_pass_rerun import apply_full_pass
from services.mapping_quality import refine_mappings_with_quality
from services.schema_fingerprint import fingerprint_schema
from services.sync_cursor import sync_modes_same_decision
from types import SimpleNamespace


_ALIASES = [
    ("incremental_deduped", "upsert"),
    ("incremental_upsert", "upsert"),
    ("merge", "incremental_deduped"),
    ("dedupe", "incremental_deduped"),
    ("incremental", "incremental_append"),
    ("overwrite", "full_refresh_overwrite"),
    ("full_refresh_overwrite", "replace"),
]

_NOT_ALIASES = [
    ("incremental_deduped", "full_refresh_overwrite"),
    ("incremental_deduped", "incremental_append"),
    ("upsert", "mirror"),
    ("upsert", "cdc"),
    ("incremental_append", "full_refresh_append"),
]


@pytest.mark.parametrize("left,right", _ALIASES)
def test_sync_mode_aliases_are_one_decision(left, right):
    assert sync_modes_same_decision(left, right)
    assert sync_modes_same_decision(right, left)


@pytest.mark.parametrize("left,right", _NOT_ALIASES)
def test_a_real_sync_mode_change_is_not_an_alias(left, right):
    assert not sync_modes_same_decision(left, right)


def test_d407_retry_upsert_alias_is_not_decision_drift():
    maps = [{
        "source": "id",
        "target": "id",
        "source_type": "BIGINT",
        "target_type": "BIGINT",
        "create_new": True,
    }]
    src_fp = fingerprint_schema(["id"], {"id": "BIGINT"})
    stamped = build_artifact_from_mappings(
        maps,
        dest_db="mysql",
        source_db="postgresql",
        source_fingerprint=src_fp,
        dest_fingerprint="",
        sync_mode="incremental_deduped",
        error_policy="quarantine",
        route_id="validate:mysql",
        artifact_id="da_inline",
        created_at="1970-01-01T00:00:00+00:00",
    )
    live = {"id": "bigint(20)"}
    dest_fp = fingerprint_schema(["id"], live)

    def _run(mode: str):
        return enforce_decision_artifact(
            mappings=maps,
            dest_db="mysql",
            source_db="postgresql",
            approved_content_hash=stamped.content_hash,
            artifact_payload=stamped.to_dict(),
            source_fingerprint=src_fp,
            dest_fingerprint=dest_fp,
            destination_table_exists=True,
            dest_column_names=["id"],
            source_column_names=["id"],
            live_column_types=live,
            sync_mode=mode,
            error_policy="quarantine",
            plan_created_destination=True,
        )

    err, art = _run("upsert")
    assert err is None, err
    assert art is not None
    err_alias, art_alias = _run("incremental_upsert")
    assert err_alias is None, err_alias
    assert art_alias is not None
    err_real, art_real = _run("full_refresh_overwrite")
    assert err_real and "sync_mode" in err_real
    assert art_real is None

    request = SimpleNamespace(
        sync_mode="incremental_deduped",
        stream_contracts=[{
            "name": "mahi_qa_20261121_big40k",
            "sync_mode": "incremental_deduped",
            "primary_key": ["id"],
            "cursor_field": "id",
        }],
    )
    scope = apply_full_pass(request, parent_job={"cursor_value": "10000"}, action="retry")
    assert scope and scope["scope"] == "full_source"
    assert request.sync_mode == "upsert"
    err_retry, art_retry = _run(request.sync_mode)
    assert err_retry is None, err_retry
    assert art_retry is not None


@pytest.mark.parametrize("dest,target", [
    ("snowflake", "VARCHAR(36)"),
    ("mysql", "CHAR(36)"),
    ("mysql", "VARCHAR(36)"),
    ("aurora_mysql", "CHAR(36)"),
])
def test_d72_uuid_exact_wire_on_a_typeless_engine_scores_one(dest, target):
    from services.dest_dialect_facts import dest_has_no_uuid_type

    assert dest_has_no_uuid_type(dest), dest
    row = {
        "source": "u",
        "target": "u",
        "source_type": "uuid",
        "target_type": target,
        "confidence": 0.72,
        "requires_review": True,
        "create_new": True,
        "assignment_strategy": "identity_passthrough",
        "fidelity": "preserve",
        "fidelity_reason": "uuid → VARCHAR(36) round-trips without loss.",
    }
    stamped = apply_create_new_risk_stamps([row], dest, source_db_type="postgresql")[0]
    assert stamped["confidence"] == 1.0
    assert stamped["requires_review"] is False
    assert stamped["fidelity"] == "preserve"
    refined = refine_mappings_with_quality(
        [stamped], destination_db_type=dest,
    )[0]
    assert refined["confidence"] == 1.0
    assert refined.get("requires_review") is not True


def test_d72_postgres_uuid_to_varchar36_stays_a_domain_choice():
    """Postgres has a UUID type, so VARCHAR(36) is not the only carrier."""
    row = {
        "source": "u",
        "target": "u",
        "source_type": "uuid",
        "target_type": "VARCHAR(36)",
        "confidence": 0.9,
        "create_new": True,
        "assignment_strategy": "identity_passthrough",
        "fidelity": "preserve",
    }
    stamped = apply_create_new_risk_stamps(
        [row], "postgresql", source_db_type="postgresql",
    )[0]
    assert stamped["confidence"] != 1.0
    assert stamped.get("requires_review") is True
