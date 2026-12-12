from __future__ import annotations

from unittest.mock import patch

import pytest


@pytest.mark.parametrize(
    ("row", "columns"),
    [
        ({"doc_id": 7}, ["doc_id"]),
        ({"tenant": "west", "doc_id": 7}, ["tenant", "doc_id"]),
        ({"doc_id": "0"}, ["doc_id"]),
    ],
)
def test_writer_source_ids_match_cdc_delete_doc_keys(row, columns):
    from services.cdc_snapshot_window import _pk_value
    from services.row_conservation import parse_delete_keys
    from services.vector_sync import vector_doc_key
    from services.vectorization import vectorize_records

    record = {**row, "content": "identity parity"}
    written = vectorize_records(
        [record],
        content_column="content",
        model="hash/32",
        identity_columns=columns,
    )
    cdc_key = _pk_value(row, columns)
    parsed = parse_delete_keys([cdc_key], len(columns))
    assert len(parsed) == 1
    assert written[0]["source_id"] == vector_doc_key(parsed[0])


@pytest.mark.parametrize(
    "dest_type",
    [
        pytest.param("pgvector", id="pgvector-target"),
        pytest.param("qdrant", id="qdrant"),
    ],
)
def test_cdc_vector_delete_zero_is_an_idempotent_success(dest_type):
    from services.cdc_engine import ChangeBatch
    from src.transfer.cdc_transfer import _apply_change_batch

    with (
        patch("services.row_conservation.census_change_batch", return_value=None),
        patch("src.transfer.cdc_transfer.delete_by_primary_keys", return_value=0),
    ):
        result = _apply_change_batch(
            dest_type=dest_type,
            destination=None,
            dest_cfg={},
            dest_table="missing",
            change=ChangeBatch(deletes=["0"]),
            mappings=[],
            column_types={},
            headers=["id"],
            pk_target_col="id",
            chunk_idx=0,
            total_chunks=1,
        )
    assert result[3] == 0


@pytest.mark.parametrize("dest_type", ["pgvector", "qdrant", "weaviate", "pinecone"])
@pytest.mark.parametrize(
    ("columns", "keys"),
    [
        (["id"], ["001", "1", "part\x1fkey"]),
        (["tenant", "id"], ["west\x1f001", "west\x1f1"]),
    ],
)
def test_cdc_vector_delete_preserves_exact_written_identity(dest_type, columns, keys):
    from connectors.table_manager import delete_by_primary_keys

    with (
        patch("services.vector_sync.pgvector_delete_doc_keys", return_value=1) as pg,
        patch("services.vector_sync.qdrant_delete_doc_keys", return_value=1) as qdrant,
        patch("services.vector_sync.vector_engine_delete_doc_keys", return_value=1) as other,
    ):
        delete_by_primary_keys(dest_type, {}, "docs", columns, keys)
    called = {"pgvector": pg, "qdrant": qdrant}.get(dest_type, other)
    assert called.call_args.args[-1] == keys


@pytest.mark.parametrize("dest_type", ["pgvector", "qdrant", "weaviate", "pinecone"])
@pytest.mark.parametrize("bad_key", ["west", "west\x1fa\x1fb", "west\x1f", "\x1f1"])
def test_cdc_vector_delete_refuses_entire_batch_with_invalid_key(dest_type, bad_key):
    from connectors.table_manager import DestinationDeleteError, delete_by_primary_keys

    with (
        patch("services.vector_sync.pgvector_delete_doc_keys") as pg,
        patch("services.vector_sync.qdrant_delete_doc_keys") as qdrant,
        patch("services.vector_sync.vector_engine_delete_doc_keys") as other,
    ):
        with pytest.raises(DestinationDeleteError):
            delete_by_primary_keys(dest_type, {}, "docs", ["tenant", "id"], ["ok\x1f1", bad_key])
    pg.assert_not_called()
    qdrant.assert_not_called()
    other.assert_not_called()


def test_cdc_delete_surfaces_invalid_vector_key_without_dispatch():
    from connectors.table_manager import DestinationDeleteError
    from services.cdc_engine import ChangeBatch
    from src.transfer.cdc_transfer import _apply_cdc_deletes

    with patch("services.vector_sync.qdrant_delete_doc_keys") as delete:
        with pytest.raises(DestinationDeleteError):
            _apply_cdc_deletes(
                "qdrant", {}, "docs", ChangeBatch(deletes=["west\x1fa\x1fb"]),
                ["tenant", "id"],
            )
    delete.assert_not_called()


def test_document_chunk_ids_ignore_text_edits_and_share_document_identity():
    from services.document_chunking import _record

    first = _record(
        source_id="document-1",
        filename="guide.html",
        content="first version",
        chunk_index=0,
    )
    edited = _record(
        source_id="document-1",
        filename="guide.html",
        content="edited version",
        chunk_index=0,
    )
    second_chunk = _record(
        source_id="document-1",
        filename="guide.html",
        content="another section",
        chunk_index=1,
    )
    assert first["id"] == edited["id"]
    assert first["source_id"] == edited["source_id"] == second_chunk["source_id"]
    assert first["id"] != second_chunk["id"]


def test_vector_sinks_are_at_least_once_and_not_lsn_guard_eligible():
    from services.cdc_effectively_once import classify_sink_delivery
    from services.connector_capability_registry import get_connector_capability

    for destination in ("pgvector", "qdrant", "weaviate", "pinecone", "milvus"):
        capabilities = get_connector_capability(destination)
        assert capabilities["supports_lsn_guard"] is False
        posture = classify_sink_delivery(
            dest_type=destination,
            has_primary_key=True,
            write_mode="upsert",
        )
        assert posture["delivery_class"] == "at_least_once"
        assert posture["exactly_once"] is False
        assert posture["effectively_once_pk_sink"] is False


def test_vector_delete_unverified_error_is_a_destination_delete_error():
    from connectors.table_manager import DestinationDeleteError
    from services.vector_sync import VectorDeleteUnverifiedError

    error = VectorDeleteUnverifiedError("collection", 3)
    assert isinstance(error, DestinationDeleteError)
    assert error.remaining == 3
    assert "3" in str(error)


@pytest.mark.parametrize("destination", ["postgresql", "qdrant"])
def test_canonical_document_key_preserves_unit_separator(destination):
    from services.vector_sync import vector_doc_key

    assert vector_doc_key((destination, 0, "0")) == f"{destination}\x1f0\x1f0"


@pytest.mark.parametrize("value", [None, "", "   "])
def test_incomplete_composite_key_cannot_be_used_or_vectorized(value):
    from services.vector_sync import vector_record_key
    from services.vectorization import vectorize_records

    record = {"tenant": "west", "doc_id": value, "content": "data"}
    assert vector_record_key(record, ["tenant", "doc_id"]) == ""
    with pytest.raises(ValueError, match="identity.*doc_id"):
        vectorize_records([record], identity_columns=["tenant", "doc_id"], model="hash/2")


@pytest.mark.parametrize("dest", ["qdrant", pytest.param("pgvector", id="postgres-vector"), "weaviate", "pinecone", "milvus"])
def test_incomplete_mapped_identity_aborts_vector_batch(dest):
    from connectors.writer_common import prepare_records_for_vector_write

    records, _, abort = prepare_records_for_vector_write(
        headers=["tenant", "doc_id", "content"],
        data_rows=[["west", None, "one"], ["west", "", "two"]],
        mappings=[{"source": k, "target": k} for k in ("tenant", "doc_id", "content")],
        destination_pk_columns=["tenant", "doc_id"],
        dest_kind=dest,
    )
    assert records == []
    assert abort and "doc_id" in abort and "identity" in abort.lower()


def test_composite_identity_accepts_zero_and_does_not_fall_back():
    from services.vector_sync import vector_record_key
    assert vector_record_key({"tenant": 0, "doc_id": "0"}, ["tenant", "doc_id"]) == "0\x1f0"
    assert vector_record_key({"id": "fallback", "tenant": "west"}, ["tenant", "doc_id"]) == ""


def test_vector_mapped_identity_checks_target_values_and_accepts_zero():
    from connectors.writer_common import prepare_records_for_vector_write
    from services.vectorization import vector_identity_columns, vectorize_records

    mappings = [
        {"source": "tenant", "target": "tenant_key"},
        {"source": "doc_id", "target": "doc_key"},
        {"source": "content", "target": "content"},
    ]
    records, _, abort = prepare_records_for_vector_write(
        headers=["tenant", "doc_id", "content"],
        data_rows=[["west", 0, "data"]],
        mappings=mappings,
        destination_pk_columns=["tenant_key", "doc_key"],
        dest_kind="qdrant",
    )
    assert abort is None
    identity = vector_identity_columns(["tenant_key", "doc_key"], mappings, records)
    rows = vectorize_records(records, identity_columns=identity, model="hash/2")
    assert rows[0]["source_id"] == "west\x1f0"


def test_vector_identity_accepts_complete_keys_without_explicit_mappings():
    from connectors.writer_common import prepare_records_for_vector_write

    records, _, abort = prepare_records_for_vector_write(
        headers=["tenant", "id", "content"],
        data_rows=[["west", "0", "valid"]],
        mappings=[],
        destination_pk_columns=["tenant", "id"],
        dest_kind="qdrant",
    )
    assert abort is None
    assert records[0]["tenant"] == "west"
    assert records[0]["id"] == "0"


@pytest.mark.parametrize("value", [None, "", "west\x1feu"])
def test_vector_identity_rejects_bad_keys_without_explicit_mappings(value):
    from connectors.writer_common import prepare_records_for_vector_write

    records, _, abort = prepare_records_for_vector_write(
        headers=["tenant", "id", "content"],
        data_rows=[[value, "1", "invalid"]],
        mappings=[],
        destination_pk_columns=["tenant", "id"],
        dest_kind="qdrant",
    )
    assert records == []
    assert abort and "identity" in abort.lower()


def test_rejected_rows_do_not_reconstruct_partial_document_keys():
    from services.vector_sync import _rejected_doc_keys

    keys = _rejected_doc_keys(
        ["tenant", "id"], [["west", None], ["west", 0]],
        ["tenant", "id"], [], [{"row": 1}, {"row": 2}],
    )
    assert keys == {"west\x1f0"}


def test_composite_separator_collision_is_refused_before_vector_write():
    from connectors.writer_common import prepare_records_for_vector_write
    from services.vector_sync import vector_record_key
    from services.vectorization import vectorize_records

    record = {"tenant": "west\x1fregion", "doc_id": "42", "content": "data"}
    assert vector_record_key(record, ["tenant", "doc_id"]) == ""
    with pytest.raises(ValueError, match="identity.*separator"):
        vectorize_records([record], identity_columns=["tenant", "doc_id"], model="hash/2")
    records, _, abort = prepare_records_for_vector_write(
        headers=["tenant", "doc_id", "content"],
        data_rows=[["west\x1fregion", "42", "data"]],
        mappings=[{"source": k, "target": k} for k in ("tenant", "doc_id", "content")],
        destination_pk_columns=["tenant", "doc_id"],
        dest_kind="qdrant",
    )
    assert records == []
    assert abort and "separator" in abort.lower()


def test_single_key_can_contain_composite_separator():
    from services.vector_sync import vector_record_key
    assert vector_record_key({"id": "west\x1fregion"}, ["id"]) == "west\x1fregion"


def test_rejected_ambiguous_composite_key_is_not_reconstructed():
    from services.vector_sync import _rejected_doc_keys
    assert _rejected_doc_keys(
        ["tenant", "id"], [["west\x1fregion", "42"], ["west", "42"]],
        ["tenant", "id"], [], [{"row": 1}, {"row": 2}],
    ) == {"west\x1f42"}


def test_stale_cleanup_reporting_helpers():
    from services.vector_sync import (
        log_stale_cleanup_skipped,
        stale_cleanup_meta,
        stale_cleanup_skipped_docs,
    )

    rejected_ids = {"doc-a"}
    rejected_details = [
        {"row": "1"},
        {"row": "1"},
        {"row": "2"},
        {"row": ""},
    ]
    assert stale_cleanup_skipped_docs(rejected_ids, rejected_details) == 2
    assert (
        stale_cleanup_skipped_docs(
            rejected_ids, rejected_details, has_identityless=True
        )
        == 3
    )
    assert stale_cleanup_meta(9, 2) == {
        "stale_chunks_deleted": 9,
        "vector_stale_cleanup_skipped_docs": 2,
    }
    log_stale_cleanup_skipped("Qdrant", "collection demo", 2, "chunk rejected")


def test_stale_cleanup_is_deferred_if_any_mapping_row_was_rejected():
    from services.vector_sync import defer_stale_cleanup_for_mapping_rejections

    keep = {"ABC": {"chunk-0"}, "other": {"chunk-1"}}
    assert defer_stale_cleanup_for_mapping_rejections(keep, [{"row": 2}]) == {}
    assert defer_stale_cleanup_for_mapping_rejections(keep, []) == keep
    assert keep == {"ABC": {"chunk-0"}, "other": {"chunk-1"}}
