"""Story A2 — every job records the route it took, and the route is never silently swapped.

Before: route selection was ``takes_streaming_route()`` plus an
``except NotImplementedError: pass`` that could demote a run to the buffered
path. Streaming setup and cleanup are not entirely inside its main exception
handler, so an escaped exception could trigger a rerun after partial work.
The route a job took was not recorded anywhere.

Now the dispatch attempts to write ``route`` and ``route_reason`` on the job,
and the fall-through is gone. Route persistence is best-effort.
"""

from __future__ import annotations

import inspect
import os
import uuid

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

import src.transfer.engine as engine  # noqa: E402
from src.transfer.engine import UniversalTransferEngine  # noqa: E402
from src.transfer.models import EndpointConfig, TransferRequest  # noqa: E402
from tests.test_d420_null_key_check_honours_source_filter import (  # noqa: E402,F401
    _sqlite,
    store,
)


def _execute(store, source, dest, **extra):
    request = TransferRequest(
        source=source,
        destination=dest,
        sync_mode="full_refresh_overwrite",
        validation_mode="strict",
        **extra,
    )
    job_id = "rt" + uuid.uuid4().hex[:12]
    store.update_job_status(job_id, "pending", transfer_request={})
    result = UniversalTransferEngine().execute_tracked(request, job_id)
    return result, store.get_job(job_id) or {}


def test_a_database_run_records_the_streaming_route(tmp_path, store):
    source, dest, ids = _sqlite(tmp_path)
    result, job = _execute(store, source, dest)
    assert result.success, result.error
    assert job["route"] == engine.ROUTE_STREAMING
    assert job["route_reason"]
    assert len(ids()) == 30


def test_a_staged_run_records_the_buffered_route_and_why(tmp_path, store):
    source, dest, ids = _sqlite(tmp_path)
    result, job = _execute(store, source, dest, write_via_staging=True)
    assert result.success, result.error
    assert job["route"] == engine.ROUTE_BUFFERED
    assert "stage-then-promote" in job["route_reason"]
    assert len(ids()) == 30


@pytest.mark.parametrize("stream", [False, True])
def test_file_run_records_the_route_actually_used(tmp_path, store, monkeypatch, stream):
    import sqlite3
    import src.transfer.file_stream as file_stream

    monkeypatch.setattr(file_stream, "STREAM_THRESHOLD", 1 if stream else 1000)
    dest_path = tmp_path / "dest.db"
    result, job = _execute(
        store,
        EndpointConfig(kind="file", format="csv"),
        EndpointConfig(kind="database", format="sqlite", database=str(dest_path), table="items"),
        source_filename="items.csv",
        source_content=b"id,name\n1,A\n2,B\n",
    )
    assert result.success, result.error
    assert job["route"] == (engine.ROUTE_FILE_STREAMING if stream else engine.ROUTE_BUFFERED)
    expected_reason = "batches" if stream else "stream"
    assert expected_reason in job["route_reason"].lower()
    with sqlite3.connect(dest_path) as db:
        assert db.execute("SELECT COUNT(*) FROM items").fetchone()[0] == 2


def test_buffered_reasons_name_the_condition():
    src = EndpointConfig(kind="database", format="sqlite", database="x.db", table="t")
    dst = EndpointConfig(kind="database", format="sqlite", database="y.db", table="t")
    reason = engine.buffered_route_reason(
        TransferRequest(source=src, destination=dst, priority_column="updated_at")
    )
    assert "priority ordering" in reason
    small_file = EndpointConfig(kind="file", format="csv")
    assert "no file" in engine.buffered_route_reason(
        TransferRequest(source=small_file, destination=dst)
    )
    assert "row limit" in engine.buffered_route_reason(
        TransferRequest(source=small_file, destination=dst, source_content=b"id\n1\n", limit=10)
    )


def test_the_streaming_dispatch_never_falls_through_to_buffered():
    core = inspect.getsource(UniversalTransferEngine._execute_tracked_core)
    assert "except NotImplementedError" not in core


@pytest.mark.parametrize(
    ("source_kind", "source_format", "dest_format", "sync_mode", "extra", "route", "reason"),
    [
        ("database", "sqlite", "sqlite", "full_refresh_overwrite", {}, "streaming", "batches"),
        ("database", "sqlite", "sqlite", "cdc", {}, "streaming", "batches"),
        ("database", "sqlite", "sqlite", "full_refresh_overwrite",
         {"priority_column": "id"}, "buffered", "priority ordering"),
        ("database", "sqlite", "sqlite", "full_refresh_overwrite",
         {"write_via_staging": True}, "buffered", "stage-then-promote"),
        ("database", "postgresql", "sqlserver", "mirror", {}, "buffered", "sqlserver"),
        ("database", "unknown", "sqlite", "full_refresh_overwrite",
         {}, "buffered", "no streaming reader"),
        ("file", "csv", "sqlite", "full_refresh_overwrite",
         {"source_content": b"id\n1\n"}, "file_streaming", "batches"),
        ("file", "csv", "sqlite", "full_refresh_overwrite",
         {"source_content": b"id\n1\n", "limit": 1}, "buffered", "row limit"),
        ("file", "csv", "sqlite", "mirror",
         {"source_content": b"id\n1\n"}, "buffered", "whole file"),
        ("file", "csv", "sqlite", "full_refresh_overwrite", {}, "buffered", "no file"),
    ],
)
def test_route_plan_and_reason_share_one_decision(
    monkeypatch, source_kind, source_format, dest_format, sync_mode, extra, route, reason
):
    import src.transfer.file_stream as file_stream

    monkeypatch.setattr(file_stream, "STREAM_THRESHOLD", 1)
    request = TransferRequest(
        source=EndpointConfig(kind=source_kind, format=source_format, table="t"),
        destination=EndpointConfig(kind="database", format=dest_format, table="t"),
        source_filename="data.csv",
        sync_mode=sync_mode,
        **extra,
    )
    plan = engine.plan_route(request)
    assert plan.route == route
    assert reason in plan.reason.lower()


def test_file_declined_by_stream_probe_is_not_claimed_to_be_small(monkeypatch):
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"),
        destination=EndpointConfig(kind="database", format="sqlite", table="t"),
        source_content=b"id\n1\n",
        source_filename="data.csv",
    )
    monkeypatch.setattr(engine, "should_stream_file", lambda *args: False)
    plan = engine.plan_route(request)
    assert plan.route == "buffered"
    assert "small" not in plan.reason
    assert "stream" in plan.reason


def test_keep_last_record_batch_reason_is_selected_by_plan(monkeypatch):
    monkeypatch.setattr(engine, "supports_streaming", lambda *_args: True)
    request = TransferRequest(
        source=EndpointConfig(kind="database", format="s3", table="rows.csv",
                              extra={"in_file_dedupe": "keep_last"}),
        destination=EndpointConfig(kind="database", format="postgresql", table="items"),
        sync_mode="full_refresh_overwrite",
    )
    plan = engine.plan_route(request)
    assert plan.route == engine.ROUTE_BUFFERED
    assert "keep-last" in plan.reason


def test_recording_failure_emits_warning(caplog):
    class BrokenStore:
        def update_job_fields(self, *args):
            raise RuntimeError("store unavailable")

    engine._record_route(BrokenStore(), "route-test", engine.ROUTE_BUFFERED, "test")
    assert "could not record route for job route-test" in caplog.text


def test_recording_declined_update_emits_warning(caplog):
    class DecliningStore:
        def update_job_fields(self, *args):
            return False

    engine._record_route(DecliningStore(), "missing-job", engine.ROUTE_BUFFERED, "test")
    assert "job store declined update" in caplog.text


def test_streaming_exception_does_not_retry_buffered(tmp_path, store, monkeypatch):
    source, dest, _ids = _sqlite(tmp_path)
    buffered_reads = []

    def fail_stream(*args, **kwargs):
        raise NotImplementedError("stream setup or cleanup failed")

    def record_buffered_read(*args, **kwargs):
        buffered_reads.append(True)
        raise AssertionError("buffered route must not be retried")

    monkeypatch.setattr(UniversalTransferEngine, "_execute_streaming", fail_stream)
    monkeypatch.setattr(engine, "read_source_database", record_buffered_read)
    request = TransferRequest(source=source, destination=dest, sync_mode="full_refresh_overwrite")
    job_id = "rt" + uuid.uuid4().hex[:12]
    store.update_job_status(job_id, "pending", transfer_request={})
    with pytest.raises(NotImplementedError, match="stream setup or cleanup failed"):
        UniversalTransferEngine().execute_tracked(request, job_id)
    assert not buffered_reads
    assert store.get_job(job_id)["route"] == engine.ROUTE_STREAMING
