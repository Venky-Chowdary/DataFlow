"""Story A2 — every job records the route it took, and the route is never silently swapped.

Before: route selection was ``takes_streaming_route()`` plus an
``except NotImplementedError: pass`` that claimed to demote a run to the
buffered path. That handler was dead (``_execute_streaming`` fails its own
job on any exception) yet read as a silent demotion that a later change
could have revived — re-running a job on top of partial writes. The route a
job took was not recorded anywhere.

Now the dispatch writes ``route`` and ``route_reason`` on the job (shown by
GET /jobs/{id}), and the fall-through is gone.
"""

from __future__ import annotations

import inspect
import os
import uuid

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


def test_buffered_reasons_name_the_condition():
    src = EndpointConfig(kind="database", format="sqlite", database="x.db", table="t")
    dst = EndpointConfig(kind="database", format="sqlite", database="y.db", table="t")
    reason = engine.buffered_route_reason(
        TransferRequest(source=src, destination=dst, priority_column="updated_at")
    )
    assert "priority ordering" in reason
    small_file = EndpointConfig(kind="file", format="csv")
    assert "small enough" in engine.buffered_route_reason(
        TransferRequest(source=small_file, destination=dst)
    )
    assert "row limit" in engine.buffered_route_reason(
        TransferRequest(source=small_file, destination=dst, limit=10)
    )


def test_the_streaming_dispatch_never_falls_through_to_buffered():
    core = inspect.getsource(UniversalTransferEngine._execute_tracked_core)
    assert "except NotImplementedError" not in core
