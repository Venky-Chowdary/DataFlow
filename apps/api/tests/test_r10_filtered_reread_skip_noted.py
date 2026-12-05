"""Round 10 item 5 — the run says when the filtered re-read could not be checked.

The filtered re-read is held against the destination only for an engine the
ladder re-reads. For any other source (a file here; Oracle, MongoDB, BigQuery
alike) the check was skipped silently. The reconciliation now records
``filtered_reread: {"run": false, "engine": ...}`` with a one-line note, and
``{"run": true, ...}`` when it ran.
"""

from __future__ import annotations

import os
import uuid

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

from tests.test_integ1_filter_column_catalog_case import (  # noqa: E402, F401
    _request, _run, _sqlite_source, _sqlite_table, job_store, rereads,
)


def test_a_file_source_notes_that_the_filtered_reread_did_not_run(tmp_path):
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest

    rows = ["id,qty", "1,0", "2,5", "3,7"]
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"),
        source_content="\n".join(rows).encode(),
        source_filename="qty.csv",
        destination=EndpointConfig(
            kind="database", format="sqlite", connection_string=str(tmp_path / "d.db"), table="t"
        ),
        sync_mode="full_refresh_overwrite",
        skip_preflight=True,
        validation_mode="strict",
        source_filter={"column": "qty", "op": "gt", "value": 1},
    )
    res = UniversalTransferEngine().execute_tracked(request, "r10n" + uuid.uuid4().hex[:16])
    assert res.success, res.error
    rec = res.reconciliation or {}
    assert rec.get("filtered_reread") == {"run": False, "engine": "csv"}, rec.get("filtered_reread")
    assert "were not checked against the destination" in str(rec.get("filtered_reread_note")), rec


def test_a_sql_source_notes_that_the_filtered_reread_ran(tmp_path, job_store, rereads):  # noqa: F811
    src, dst = tmp_path / "s.sqlite", tmp_path / "d.sqlite"
    _sqlite_table(src, "people")
    res = _run(job_store, _request(_sqlite_source(src), dst, "people", "eq", mode="full_refresh_overwrite"))
    assert res.success, res.error
    rec = res.reconciliation or {}
    assert rec.get("filtered_reread") == {"run": True, "engine": "sqlite"}, rec.get("filtered_reread")
    assert not rec.get("filtered_reread_note")
