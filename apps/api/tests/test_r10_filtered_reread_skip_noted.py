"""Round 10 item 5 — the run says when the filtered re-read could not be checked.

The filtered re-read is held against the destination only for an engine the
ladder re-reads. For any other source (a file here; Oracle, MongoDB, BigQuery
alike) the check was skipped silently. The reconciliation now records
``filtered_reread: {"run": false, "engine": ...}`` with a one-line note, and
``{"run": true, ...}`` when it ran.

Round 11: every filtered run where it did not run says so, with a reason —
also a ladder that compared buffered records, a procedure / query source, and
a ladder that stopped first (whose ``ladder_declined_reason`` the note repeats,
never contradicts).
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
    assert rec.get("filtered_reread") == {"run": False, "engine": "csv", "reason": "engine_not_reread"}, rec.get(
        "filtered_reread"
    )
    assert "were not checked against the destination" in str(rec.get("filtered_reread_note")), rec


def test_a_sql_source_notes_that_the_filtered_reread_ran(tmp_path, job_store, rereads):  # noqa: F811
    src, dst = tmp_path / "s.sqlite", tmp_path / "d.sqlite"
    _sqlite_table(src, "people")
    res = _run(job_store, _request(_sqlite_source(src), dst, "people", "eq", mode="full_refresh_overwrite"))
    assert res.success, res.error
    rec = res.reconciliation or {}
    assert rec.get("filtered_reread") == {"run": True, "engine": "sqlite"}, rec.get("filtered_reread")
    assert not rec.get("filtered_reread_note")


def _skipped(report, *, endpoint, records=None):
    from src.transfer.reconcile_step import _note_filtered_reread_skipped

    out = dict(report)
    _note_filtered_reread_skipped(out, {"source_filter": {"column": "qty", "op": "gt", "value": 1}}, endpoint, records)
    return out


def _pg(**extra):
    from src.transfer.models import EndpointConfig

    return EndpointConfig(kind="database", format="postgresql", table="t", extra=extra)


def test_a_ladder_that_compared_buffered_records_notes_the_reread_did_not_run():
    out = _skipped({}, endpoint=_pg(), records=[{"qty": 5}])
    assert out["filtered_reread"] == {"run": False, "engine": "postgresql", "reason": "buffered_records"}
    assert "compared the rows this run read and filtered itself" in out["filtered_reread_note"]


def test_a_procedure_source_notes_the_reread_did_not_run():
    out = _skipped({}, endpoint=_pg(source_read_mode="procedure", source_procedure="CALL p()"))
    assert out["filtered_reread"]["reason"] == "callable_source", out
    assert "a procedure source cannot be re-read" in out["filtered_reread_note"]


def test_a_declined_ladder_note_repeats_its_reason():
    out = _skipped({"ladder_declined_reason": "population_exceeds_ladder_budget"}, endpoint=_pg(), records=[{"qty": 5}])
    assert out["filtered_reread"]["reason"] == "population_exceeds_ladder_budget"
    assert "stopped first: population_exceeds_ladder_budget" in out["filtered_reread_note"]


def test_a_reread_that_ran_is_left_as_it_was():
    out = _skipped({"filtered_reread": {"run": True, "engine": "postgresql"}}, endpoint=_pg(), records=[{"qty": 5}])
    assert out["filtered_reread"] == {"run": True, "engine": "postgresql"} and "filtered_reread_note" not in out


def test_an_unfiltered_run_gets_no_note():
    from src.transfer.reconcile_step import _note_filtered_reread_skipped

    out: dict = {}
    _note_filtered_reread_skipped(out, {}, _pg(), [{"qty": 5}])
    assert out == {}
