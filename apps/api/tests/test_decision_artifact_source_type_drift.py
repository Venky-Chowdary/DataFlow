"""A supplied approval must not authorize a different mapped source type."""

import pytest

from services.decision_kernel.execute_gate import (
    build_artifact_from_mappings,
    enforce_decision_artifact,
)


@pytest.mark.parametrize("exists", [False, True])
@pytest.mark.parametrize("new_source_type", ["integer", "", "varchar(5)"])
def test_supplied_artifact_refuses_changed_or_missing_source_type(exists, new_source_type):
    maps = [{"source": "value", "target": "value", "source_type": "text",
             "target_type": "text", "create_new": not exists}]
    dest_fp = "destination-fingerprint" if exists else ""
    artifact = build_artifact_from_mappings(
        maps, dest_db="postgresql", source_db="postgresql", route_id="validate:postgresql",
        source_fingerprint="source-fingerprint", dest_fingerprint=dest_fp,
        sync_mode="incremental_append",
    )
    changed = [{**maps[0], "source_type": new_source_type}]
    kwargs = {
        "dest_db": "postgresql",
        "source_db": "postgresql",
        "artifact_payload": artifact.to_dict(),
        "approved_content_hash": artifact.content_hash,
        "source_fingerprint": "source-fingerprint",
        "dest_fingerprint": dest_fp,
        "destination_table_exists": exists,
        "sync_mode": "incremental_append",
    }

    error, accepted = enforce_decision_artifact(mappings=maps, **kwargs)
    assert error is None
    assert accepted is not None
    error, accepted = enforce_decision_artifact(mappings=changed, **kwargs)
    assert error and "source" in error.lower() and "validate" in error.lower()
    assert accepted is None


def test_source_type_comparison_does_not_depend_on_mapping_order():
    maps = [
        {"source": "a", "target": "a", "source_type": "text", "target_type": "text"},
        {"source": "b", "target": "b", "source_type": "integer", "target_type": "integer"},
    ]
    artifact = build_artifact_from_mappings(maps, dest_db="postgresql")
    error, accepted = enforce_decision_artifact(
        mappings=list(reversed(maps)), dest_db="postgresql",
        artifact_payload=artifact.to_dict(), approved_content_hash=artifact.content_hash,
        destination_table_exists=False,
    )
    assert error is None
    assert accepted is not None


def test_transfer_prewrite_gate_refuses_source_type_drift():
    from src.transfer.engine import _enforce_decision_artifact

    maps = [{"source": "value", "target": "value", "source_type": "text",
             "target_type": "text", "create_new": True}]
    artifact = build_artifact_from_mappings(
        maps, dest_db="postgresql", source_fingerprint="source-fingerprint",
        sync_mode="incremental_append",
    ).to_dict()
    changed = [{**maps[0], "source_type": "integer"}]
    error, accepted = _enforce_decision_artifact(
        {"proof_bundle": {"decision_artifact": artifact}}, changed,
        dest_db="postgresql", decision_artifact=artifact,
        approved_decision_artifact_hash=artifact["content_hash"],
        source_fingerprint="source-fingerprint", destination_table_exists=False,
        sync_mode="incremental_append",
    )
    assert error and "source" in error.lower() and "validate" in error.lower()
    assert accepted is None
