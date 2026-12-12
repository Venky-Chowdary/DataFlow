"""Local D402 regression: a declared file key cannot land duplicate rows."""

from __future__ import annotations

import sqlite3
import uuid

import pytest

from src.transfer.engine import UniversalTransferEngine
from src.transfer.models import EndpointConfig, TransferRequest
from tests.test_d420_null_key_check_honours_source_filter import store  # noqa: F401


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("transform", [False, True])
def test_file_overwrite_with_declared_key_keeps_last_row(tmp_path, store, monkeypatch, stream, transform):
    import src.transfer.file_stream as file_stream

    monkeypatch.setattr(file_stream, "STREAM_THRESHOLD", 1 if stream else 1000)
    dest_path = tmp_path / "dest.db"
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv", extra={"dedupe_key": "id"}),
        source_filename="duplicates.csv",
        source_content=b"id,name\n1,one\n3,old\n3,latest\n",
        destination=EndpointConfig(
            kind="database", format="sqlite", database=str(dest_path), table="items"
        ),
        sync_mode="full_refresh_overwrite",
        validation_mode="strict",
        mappings=[
            {"source": "id", "target": "id", "target_type": "INTEGER", "confidence": 0.99},
            {"source": "name", "target": "name", "target_type": "TEXT", "confidence": 0.99,
             "transform": "upper" if transform else "none"},
        ],
    )
    job_id = "d402" + uuid.uuid4().hex[:12]
    store.update_job_status(job_id, "pending", transfer_request={})
    result = UniversalTransferEngine().execute_tracked(request, job_id)
    assert result.success, result.error
    with sqlite3.connect(dest_path) as db:
        rows = db.execute("SELECT id, name FROM items ORDER BY id").fetchall()
    expected = [(1, "ONE"), (3, "LATEST")] if transform else [(1, "one"), (3, "latest")]
    assert [(int(key), name) for key, name in rows] == expected
    job = store.get_job(job_id)
    assert job["route"] == ("file_streaming" if stream else "buffered")


def test_unhonourable_dedupe_key_refuses_before_writing(tmp_path, store):
    dest_path = tmp_path / "dest.db"
    with sqlite3.connect(dest_path) as db:
        db.execute("CREATE TABLE items (id INTEGER, name TEXT)")
        db.execute("INSERT INTO items VALUES (100, 'prior')")
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv", extra={"dedupe_key": "id"}),
        source_filename="duplicates.csv",
        source_content=b"id,name\n3,old\n3,latest\n",
        destination=EndpointConfig(
            kind="database", format="sqlite", database=str(dest_path), table="items"
        ),
        sync_mode="full_refresh_append",
        validation_mode="strict",
    )
    job_id = "d402" + uuid.uuid4().hex[:12]
    store.update_job_status(job_id, "pending", transfer_request={})
    result = UniversalTransferEngine().execute_tracked(request, job_id)
    assert result.success is False
    assert "dedupe" in str(result.error).lower()
    with sqlite3.connect(dest_path) as db:
        assert db.execute("SELECT id, name FROM items").fetchall() == [(100, "prior")]


@pytest.mark.parametrize(("filename", "content", "expected"), [
    ("out.csv", 'id,name\n,one\n,two\n', "unverified"),
    ("out.jsonl", '{"id":"","name":"one"}\n{"id":"","name":"two"}\n', "failed"),
])
def test_export_proof_does_not_pass_duplicate_empty_keys(tmp_path, filename, content, expected):
    from services.dedupe_postwrite import apply_infile_dedupe_check, artifact_dedupe_check

    dest = tmp_path / filename
    dest.write_text(content, encoding="utf-8")
    check = artifact_dedupe_check(
        {"path": str(dest), "dedupe_key_targets": ["id"]},
        fmt=dest.suffix.lstrip("."),
    )
    assert check is not None
    assert check["status"] == expected
    report = {"passed": True}
    apply_infile_dedupe_check(report, check, validation_mode="strict")
    assert report["passed"] is False


@pytest.mark.parametrize("records", [
    '{"name":"one"}\n{"name":"two"}\n',
    '{"id":{"nested":1}}\n{"id":{"nested":1}}\n',
])
def test_export_proof_with_unreadable_keys_is_unverified(tmp_path, records):
    from services.dedupe_postwrite import apply_infile_dedupe_check, artifact_dedupe_check

    dest = tmp_path / "out.jsonl"
    dest.write_text(records, encoding="utf-8")
    check = artifact_dedupe_check(
        {"path": str(dest), "dedupe_key_targets": ["id"]}, fmt="jsonl"
    )
    assert check is not None
    assert check["status"] == "unverified"
    report = {"passed": True}
    apply_infile_dedupe_check(report, check, validation_mode="strict")
    assert report["passed"] is False


def test_export_proof_does_not_hide_duplicates_behind_unmeasured_keys(tmp_path):
    from services.dedupe_postwrite import artifact_dedupe_check

    dest = tmp_path / "out.jsonl"
    dest.write_text(
        '{"name":"missing"}\n{"id":{"nested":1}}\n{"id":"a"}\n{"id":"a"}\n',
        encoding="utf-8",
    )
    check = artifact_dedupe_check(
        {"path": str(dest), "dedupe_key_targets": ["id"]}, fmt="jsonl"
    )
    assert check is not None
    assert check["status"] == "failed"
    assert check["duplicates"] == 1


def test_export_proof_accepts_distinct_nonempty_keys(tmp_path):
    from services.dedupe_postwrite import artifact_dedupe_check

    dest = tmp_path / "out.csv"
    dest.write_text("id,name\n1,one\n2,two\n", encoding="utf-8")
    check = artifact_dedupe_check(
        {"path": str(dest), "dedupe_key_targets": ["id"]}, fmt="csv"
    )
    assert check is not None
    assert check["status"] == "passed"


@pytest.mark.parametrize("validation_mode", ["strict", "maximum", "balanced"])
def test_unmeasured_export_keys_are_never_proven(tmp_path, validation_mode):
    from services.dedupe_postwrite import apply_infile_dedupe_check, artifact_dedupe_check

    dest = tmp_path / "out.csv"
    dest.write_text("id,name\n,one\n", encoding="utf-8")
    check = artifact_dedupe_check(
        {"path": str(dest), "dedupe_key_targets": ["id"]}, fmt="csv"
    )
    report = {"passed": True}
    apply_infile_dedupe_check(report, check, validation_mode=validation_mode)
    assert report["unproven"] is True
    assert report["migration_proven"] is False
    assert report["passed"] is (validation_mode == "balanced")
