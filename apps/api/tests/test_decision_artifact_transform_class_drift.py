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
    assert err and "mapping" in err.lower() and "validate" in err.lower()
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
    assert error and "mapping" in error.lower() and "validate" in error.lower()
    assert accepted is None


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


@pytest.mark.parametrize("change", [{"transform": "lower"}, {"code_crosswalk": {"a": "b"}}])
def test_hash_only_approval_refuses_changed_value_contract(change):
    maps = [{"source": "name", "target": "name", "source_type": "text",
             "target_type": "text", "transform": "upper"}]
    artifact = build_artifact_from_mappings(maps, dest_db="postgresql")
    error, accepted = enforce_decision_artifact(
        mappings=[{**maps[0], **change}], dest_db="postgresql",
        approved_content_hash=artifact.content_hash, destination_table_exists=False,
    )
    assert error is not None
    assert accepted is None


def test_stream_specific_transform_is_bound_even_if_ddl_is_unchanged():
    from services.conversion_contract import bind_stream_maps

    row = {"source": "name", "target": "name", "source_type": "text", "target_type": "text"}
    approved_maps = bind_stream_maps([row], [
        {"name": "orders", "mappings": [{**row, "transform": "upper"}]},
    ], dest_db="postgresql")
    changed_maps = bind_stream_maps([row], [
        {"name": "orders", "mappings": [{**row, "transform": "lower"}]},
    ], dest_db="postgresql")
    artifact = build_artifact_from_mappings(approved_maps, dest_db="postgresql")
    error, accepted = enforce_decision_artifact(
        mappings=approved_maps, dest_db="postgresql", artifact_payload=artifact.to_dict(),
        approved_content_hash=artifact.content_hash, destination_table_exists=False,
    )
    assert error is None and accepted is not None
    for payload in (artifact.to_dict(), None):
        error, accepted = enforce_decision_artifact(
            mappings=changed_maps, dest_db="postgresql", artifact_payload=payload,
            approved_content_hash=artifact.content_hash, destination_table_exists=False,
        )
        assert error is not None and accepted is None


def test_transfer_operator_contract_preserves_stream_value_maps():
    from types import SimpleNamespace

    from services.conversion_contract import bind_stream_maps
    from src.transfer.engine_identity import _operator_contract_maps

    row = {"source": "name", "target": "name", "source_type": "text", "target_type": "text"}
    contracts = [{"name": "orders", "mappings": [{**row, "transform": "upper"}]}]
    request = SimpleNamespace(
        mappings=[row], stream_contracts=contracts,
        approved_decision_artifact_hash="a" * 64,
        destination=SimpleNamespace(format="postgresql"),
    )
    expected = build_artifact_from_mappings(
        bind_stream_maps([row], contracts, dest_db="postgresql"), dest_db="postgresql",
    )
    actual = build_artifact_from_mappings(
        _operator_contract_maps(request, [row]), dest_db="postgresql",
    )
    assert actual.mapping_value_hash == expected.mapping_value_hash
    request.stream_contracts = [{"name": "orders", "mappings": [{**row, "transform": "lower"}]}]
    changed = build_artifact_from_mappings(
        _operator_contract_maps(request, [row]), dest_db="postgresql",
    )
    assert changed.mapping_value_hash != expected.mapping_value_hash


def test_legacy_payload_without_value_contract_requires_revalidation():
    from services.decision_kernel.models import compute_content_hash

    maps = [{"source": "name", "target": "name", "source_type": "text",
             "target_type": "text", "transform": "upper"}]
    payload = build_artifact_from_mappings(maps, dest_db="postgresql").to_dict()
    del payload["mapping_value_hash"]
    payload["content_hash"] = compute_content_hash(payload)
    for supplied in (payload, None):
        error, accepted = enforce_decision_artifact(
            mappings=maps, dest_db="postgresql", artifact_payload=supplied,
            approved_content_hash=payload["content_hash"], destination_table_exists=False,
        )
        assert error and "validate" in error.lower()
        assert accepted is None


@pytest.mark.parametrize("change", [
    {"transform": "truncate:5"},
    {"code_crosswalk": {"a": "changed"}},
    {"transform_override": True},
    {"user_override": True},
])
def test_parameter_and_crosswalk_changes_are_bound_and_tampering_is_refused(change):
    maps = [{"source": "name", "target": "name", "source_type": "text",
             "target_type": "text", "transform": "truncate:3",
             "code_crosswalk": {"a": "approved"}}]
    artifact = build_artifact_from_mappings(maps, dest_db="postgresql")
    for payload in (artifact.to_dict(), None):
        error, accepted = enforce_decision_artifact(
            mappings=maps, dest_db="postgresql", artifact_payload=payload,
            approved_content_hash=artifact.content_hash, destination_table_exists=False,
        )
        assert error is None and accepted is not None
        error, accepted = enforce_decision_artifact(
            mappings=[{**maps[0], **change}], dest_db="postgresql", artifact_payload=payload,
            approved_content_hash=artifact.content_hash, destination_table_exists=False,
        )
        assert error and accepted is None
    tampered = artifact.to_dict()
    tampered["mapping_value_hash"] = "0" * 64
    error, accepted = enforce_decision_artifact(
        mappings=maps, dest_db="postgresql", artifact_payload=tampered,
        approved_content_hash=artifact.content_hash, destination_table_exists=False,
    )
    assert error and accepted is None
