"""The buffered route's Execute preflight judges the rows the source filter keeps.

Engine review (story A1, phase 2 finding): of the three execution routes,
only the buffered one called ``run_file_preflight`` without
``source_filter``. Preflight hands that filter to the source duplicate /
NULL-key probe (D420), the destination key-collision probe and the
source-filter route gate. Without it, a buffered run (``write_via_staging``,
``priority_column``, a keep-last dedupe) probed the whole source table: an
upsert whose filter drops the only NULL-key row was refused at 0 rows —
D420's defect, still live on the one route its fix never reached, and a
Validate-green plan that Execute refuses (R8).

Same SQLite world as tests/test_d420_null_key_check_honours_source_filter.py;
only the route differs.
"""

from __future__ import annotations

import os
import uuid

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

from src.transfer.engine import UniversalTransferEngine, takes_streaming_route  # noqa: E402
from src.transfer.models import TransferRequest  # noqa: E402
from tests.test_d420_null_key_check_honours_source_filter import (  # noqa: E402,F401
    DROPS_NULL_KEY,
    KEEPS_NULL_KEY,
    _sqlite,
    store,
)


def _request(source, dest, source_filter) -> TransferRequest:
    return TransferRequest(
        source=source,
        destination=dest,
        sync_mode="upsert",
        validation_mode="strict",
        source_filter=source_filter,
        write_via_staging=True,  # stage-then-promote: the buffered route
        stream_contracts=[
            {"name": source.table, "primary_key": ["id", "d"], "sync_mode": "upsert", "selected": True}
        ],
    )


def _run(store, request):
    job_id = "bpf" + uuid.uuid4().hex[:12]
    store.update_job_status(job_id, "pending", transfer_request={})
    return UniversalTransferEngine().execute_tracked(request, job_id)


def test_the_scenario_takes_the_buffered_route(tmp_path):
    source, dest, _ = _sqlite(tmp_path)
    assert takes_streaming_route(_request(source, dest, DROPS_NULL_KEY)) is False


def test_buffered_upsert_whose_filter_drops_the_null_key_lands(tmp_path, store):
    source, dest, ids = _sqlite(tmp_path)
    result = _run(store, _request(source, dest, DROPS_NULL_KEY))
    assert result.success, result.error
    assert result.records_transferred == 29
    assert ids() == list(range(1, 30))


def test_buffered_upsert_whose_filter_keeps_the_null_key_is_still_refused(tmp_path, store):
    source, dest, ids = _sqlite(tmp_path)
    result = _run(store, _request(source, dest, KEEPS_NULL_KEY))
    assert not result.success
    assert "NULL upsert key" in str(result.error), result.error
    assert ids() == []
