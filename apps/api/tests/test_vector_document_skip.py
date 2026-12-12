from __future__ import annotations

import pytest

from services.vector_sync import (
    vector_document_hash,
    vector_document_is_unchanged,
    vector_metadata_hash,
)


def test_document_hash_and_chunk_count_match_skip():
    doc_hash = vector_document_hash("rendered content", "fingerprint")
    metadata_hash = vector_metadata_hash({"category": "guide"})
    state = {
        "doc_hash": doc_hash,
        "chunk_count": 3,
        "actual_chunk_count": 3,
        "metadata_hash": metadata_hash,
    }
    assert vector_document_is_unchanged(
        state,
        doc_hash=doc_hash,
        chunk_count=3,
        metadata_hash=metadata_hash,
    )


def test_chunk_count_mismatch_forces_reembedding():
    state = {
        "doc_hash": vector_document_hash("same", "fingerprint"),
        "chunk_count": 4,
        "actual_chunk_count": 4,
        "metadata_hash": vector_metadata_hash({}),
    }
    assert not vector_document_is_unchanged(
        state,
        doc_hash=state["doc_hash"],
        chunk_count=1,
        metadata_hash=state["metadata_hash"],
    )


def test_legacy_rows_without_hash_are_never_assumed_unchanged():
    assert not vector_document_is_unchanged(
        {
            "doc_hash": "",
            "chunk_count": 1,
            "actual_chunk_count": 1,
            "metadata_hash": "",
        },
        doc_hash=vector_document_hash("text", "fingerprint"),
        chunk_count=1,
        metadata_hash=vector_metadata_hash({}),
    )


def test_skip_can_be_disabled_and_metadata_changes_are_not_skipped():
    doc_hash = vector_document_hash("same text", "fingerprint")
    old_metadata_hash = vector_metadata_hash({"category": "old"})
    new_metadata_hash = vector_metadata_hash({"category": "new"})
    state = {
        "doc_hash": doc_hash,
        "chunk_count": 1,
        "actual_chunk_count": 1,
        "metadata_hash": old_metadata_hash,
    }
    assert not vector_document_is_unchanged(
        state,
        doc_hash=doc_hash,
        chunk_count=1,
        metadata_hash=new_metadata_hash,
    )
    assert not vector_document_is_unchanged(
        state,
        doc_hash=doc_hash,
        chunk_count=1,
        metadata_hash=old_metadata_hash,
        enabled=False,
    )


def test_changed_precomputed_embedding_is_not_skipped():
    from services.vector_sync import stamp_vector_document_metadata, summarize_vector_document_rows
    from services.vectorization import vectorize_records

    options = dict(
        content_column="body",
        embedding_column="embedding",
        identity_columns=["id"],
        doc_fingerprint_digest="fingerprint",
    )
    initial = vectorize_records(
        [{"id": "1", "body": "same text", "embedding": [0.1, 0.2]}], **options
    )
    stamp_vector_document_metadata(initial, "fingerprint")
    previous = summarize_vector_document_rows(initial)
    rerun = vectorize_records(
        [{"id": "1", "body": "same text", "embedding": [0.8, 0.9]}],
        existing_vector_docs=previous,
        **options,
    )
    assert rerun[0].get("_df_unchanged_skipped") is not True
    assert rerun[0]["embedding"] == [0.8, 0.9]


@pytest.mark.parametrize("value", [[0.1, 0.2], "not a vector", None])
def test_precomputed_column_never_uses_text_only_skip(value):
    from services.vector_sync import stamp_vector_document_metadata, summarize_vector_document_rows
    from services.vectorization import vectorize_records

    options = dict(
        content_column="body",
        embedding_column="embedding",
        identity_columns=["id"],
        doc_fingerprint_digest="fingerprint",
        model="hash/2",
    )
    initial = vectorize_records(
        [{"id": "1", "body": "same text", "embedding": [0.1, 0.2]}], **options
    )
    stamp_vector_document_metadata(initial, "fingerprint")
    previous = summarize_vector_document_rows(initial)
    rerun = vectorize_records(
        [{"id": "1", "body": "same text", "embedding": value}],
        existing_vector_docs=previous,
        **options,
    )
    assert rerun[0].get("_df_unchanged_skipped") is not True
    if value == "not a vector":
        assert rerun[0]["_df_embed_error"]


def test_generated_vectors_still_skip_when_unchanged():
    from services.vector_sync import stamp_vector_document_metadata, summarize_vector_document_rows
    from services.vectorization import vectorize_records

    options = dict(
        content_column="body",
        identity_columns=["id"],
        doc_fingerprint_digest="fingerprint",
        model="hash/2",
    )
    record = {"id": "1", "body": "same text"}
    initial = vectorize_records([record], **options)
    stamp_vector_document_metadata(initial, "fingerprint")
    previous = summarize_vector_document_rows(initial)
    rerun = vectorize_records([record], existing_vector_docs=previous, **options)
    assert rerun == [{"source_id": "1", "_df_unchanged_skipped": True}]


@pytest.mark.parametrize("engine", ["weaviate", "pinecone", "milvus"])
def test_shared_vector_write_prepares_changed_precomputed_vectors(monkeypatch, engine):
    from services import vector_sync

    states = {}
    monkeypatch.setattr(
        vector_sync, "vector_engine_read_document_states",
        lambda *_args: states,
    )
    options = dict(
        engine=engine,
        cfg={},
        target="test",
        identity_columns=["id"],
        model="hash/2",
        content_column="body",
        embedding_column="embedding",
        metadata_columns=None,
        exclude_pii_columns=None,
        chunk_size=512,
        chunk_overlap=0,
        skip_chunking=False,
        durable_embedding_cache=False,
        options={},
    )
    first = vector_sync.prepare_vector_sync_write(
        records=[{"id": "1", "body": "same text", "embedding": [0.1, 0.2]}],
        **options,
    )
    states.update(vector_sync.summarize_vector_document_rows(first["rows"]))
    second = vector_sync.prepare_vector_sync_write(
        records=[{"id": "1", "body": "same text", "embedding": [0.8, 0.9]}],
        **options,
    )
    assert second["unchanged_skipped"] == 0
    assert len(second["rows"]) == 1
    assert second["rows"][0]["embedding"] == [0.8, 0.9]
