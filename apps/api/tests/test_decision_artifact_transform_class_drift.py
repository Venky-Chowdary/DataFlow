"""A supplied artifact must not approve a different transform fidelity class."""

import pytest

from services.decision_kernel.execute_gate import (
    build_artifact_from_mappings,
    enforce_decision_artifact,
)


@pytest.mark.parametrize("old,new", [
    ("none", "upper"),
    ("upper", "none"),
    ("none", "lower"),
])
@pytest.mark.parametrize("exists", [False, True])
def test_supplied_artifact_refuses_transform_fidelity_change(old, new, exists):
    maps = [{"source": "name", "target": "name", "source_type": "text",
             "target_type": "text", "create_new": not exists, "transform": old}]
    dest_fp = "destination" if exists else ""
    artifact = build_artifact_from_mappings(
        maps, dest_db="postgresql", source_fingerprint="source",
        dest_fingerprint=dest_fp, sync_mode="incremental_append",
    )
    kwargs = {
        "dest_db": "postgresql",
        "artifact_payload": artifact.to_dict(),
        "approved_content_hash": artifact.content_hash,
        "source_fingerprint": "source",
        "dest_fingerprint": dest_fp,
        "destination_table_exists": exists,
        "sync_mode": "incremental_append",
    }
    err, accepted = enforce_decision_artifact(mappings=maps, **kwargs)
    assert err is None and accepted is not None
    err, accepted = enforce_decision_artifact(
        mappings=[{**maps[0], "transform": new}], **kwargs,
    )
    assert err and "conversion" in err.lower() and "validate" in err.lower()
    assert accepted is None


def test_transfer_prewrite_refuses_transform_fidelity_change():
    from src.transfer.engine import _enforce_decision_artifact

    maps = [{"source": "name", "target": "name", "source_type": "text",
             "target_type": "text", "create_new": True, "transform": "none"}]
    artifact = build_artifact_from_mappings(
        maps, dest_db="postgresql", source_fingerprint="source",
        sync_mode="incremental_append",
    ).to_dict()
    error, accepted = _enforce_decision_artifact(
        {"proof_bundle": {"decision_artifact": artifact}},
        [{**maps[0], "transform": "upper"}],
        dest_db="postgresql", decision_artifact=artifact,
        approved_decision_artifact_hash=artifact["content_hash"],
        source_fingerprint="source", destination_table_exists=False,
        sync_mode="incremental_append",
    )
    assert error and "conversion" in error.lower() and "validate" in error.lower()
    assert accepted is None


@pytest.mark.xfail(
    strict=True,
    reason="Decision artifacts do not bind the exact transformation or crosswalk.",
)
@pytest.mark.parametrize("change", [
    {"transform": "lower"},
    {"code_crosswalk": {"a": "b"}},
])
def test_supplied_artifact_must_refuse_same_class_transform_and_crosswalk_changes(change):
    maps = [{"source": "name", "target": "name", "source_type": "text",
             "target_type": "text", "transform": "upper"}]
    artifact = build_artifact_from_mappings(maps, dest_db="postgresql")
    error, accepted = enforce_decision_artifact(
        mappings=[{**maps[0], **change}], dest_db="postgresql",
        artifact_payload=artifact.to_dict(), approved_content_hash=artifact.content_hash,
        destination_table_exists=False,
    )
    assert error is not None
    assert accepted is None
