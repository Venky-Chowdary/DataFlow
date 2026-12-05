"""A declared dedupe key is checked by the column name the writer created (train 6a).

D402 sent ``dedupe_key`` to the engine and added a PostgreSQL pre-commit check
of the declared key. The check named the key by its source header, so a CSV
key ``Customer ID`` (stored as ``Customer_ID`` by the writer's identifier rule)
raised ``UndefinedColumn`` and the check refused a correct, de-duplicated
overwrite: "dedupe on Customer ID was requested but the pre-commit check could
not run (UndefinedColumn) ... the previous table was kept" (CI api-tests 4/6 on
766ad1bbb, ``test_keep_last_on_a_spaced_key_header_verifies_green[postgresql]``).

The post-write check (``dedupe_key_targets``) and the keep_last equality probe
named the key the same raw way. Every one now resolves a declared key through
the mapping and then the destination writer's identifier rule, the rule
Gate-8 already reads back by.

Unit cases run anywhere; the live cases run where PostgreSQL / MySQL are
configured (CI api-tests).
"""

from __future__ import annotations

import csv
import io
import os
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

from services.dedupe_postwrite import (  # noqa: E402
    KEYS_TARGET,
    _target_names,
    stamp_dedupe_request,
)


# --- unit: the name every dedupe check grades -----------------------------


@pytest.mark.parametrize("dest", ["postgresql", "mysql", "sqlserver", "sqlite"])
def test_a_spaced_header_key_is_checked_by_the_writers_name(dest):
    assert _target_names(["Customer ID"], [], dest) == ["Customer_ID"]


def test_a_mixed_case_key_keeps_its_case_as_the_writer_does():
    assert _target_names(["CustomerID"], [], "postgresql") == ["CustomerID"]


def test_a_renamed_key_follows_its_mapping_then_the_writer_rule():
    mappings = [{"source": "Customer ID", "target": "cust key"}]
    assert _target_names(["Customer ID"], mappings, "postgresql") == ["cust_key"]
    # Mapping objects (not dicts) are read the same way.
    objs = [SimpleNamespace(source="Customer ID", target="cust key")]
    assert _target_names(["customer id"], objs, "mysql") == ["cust_key"]


def test_a_document_store_or_no_destination_keeps_the_name_exactly():
    assert _target_names(["Customer ID"], [], "mongodb") == ["Customer ID"]
    assert _target_names(["Customer ID"], [], None) == ["Customer ID"]


def test_the_stamped_post_write_key_is_the_database_writers_name():
    request = SimpleNamespace(
        source=SimpleNamespace(kind="file", extra={"dedupe_key": "Customer ID"}),
        destination=SimpleNamespace(kind="database", format="postgresql",
                                    extra={"dedupe_key": "Customer ID"}),
        mappings=[], stream_contracts=None,
    )
    summary: dict = {}
    stamp_dedupe_request(summary, request)
    assert summary[KEYS_TARGET] == ["Customer_ID"]


def test_a_file_export_keeps_the_stamped_key_as_declared():
    request = SimpleNamespace(
        source=SimpleNamespace(kind="file", extra={"dedupe_key": "Customer ID"}),
        destination=SimpleNamespace(kind="file", format="csv", extra={"dedupe_key": "Customer ID"}),
        mappings=[], stream_contracts=None,
    )
    summary: dict = {}
    stamp_dedupe_request(summary, request)
    assert summary[KEYS_TARGET] == ["Customer ID"]


def test_the_pre_commit_check_matches_the_tables_own_spelling():
    from services.dedupe_postwrite import names_on_table

    assert names_on_table(["customer_id"], ["Customer_ID", "amount"]) == ["Customer_ID"]
    assert names_on_table(["Customer_ID"], ["Customer_ID"]) == ["Customer_ID"]
    # Missing, or ambiguous by case: kept as asked, so the check fails closed.
    assert names_on_table(["nope"], ["Customer_ID"]) == ["nope"]
    assert names_on_table(["id"], ["ID", "Id"]) == ["id"]


# --- live: keep_last overwrite on PostgreSQL / MySQL -----------------------


def _csv(header: str) -> bytes:
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow([header, "Order Note", "amount"])
    for i in range(1, 11):
        writer.writerow([i, f"note {i}", f"{i}.50"])
    writer.writerow([3, "note 3 LATEST", "3.75"])
    return buf.getvalue().encode("utf-8")


_CASES = {
    # header, mappings, stored key column
    "spaced": ("Customer ID", None, "Customer_ID"),
    "mixed_case": ("CustomerID", None, "CustomerID"),
    "renamed": ("Customer ID", "cust key", "cust_key"),
}


@pytest.mark.parametrize("case", sorted(_CASES))
@pytest.mark.parametrize("kind", ["postgresql", "mysql"])
def test_keep_last_overwrite_on_the_declared_key_lands_and_verifies(tmp_path: Path, monkeypatch, kind, case):
    from tests import value_fidelity_route as r

    r.connect(kind).close()  # skips when the engine is not configured

    import services.sync_cursor as sc
    import src.transfer.engine as engine_mod
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest
    from tests.test_property2_golden_path_never_blocked import _FakeMongo

    fake = _FakeMongo()
    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: fake)
    monkeypatch.setattr(sc, "STORE_PATH", tmp_path / "sync_cursors.json")
    monkeypatch.setattr(sc, "_mongo_cursors", lambda: None)

    header, renamed, stored = _CASES[case]
    dedupe = {"in_file_dedupe": "keep_last", "dedupe_key": header}
    mappings = []
    if renamed:
        # A user-supplied rename is a confirmed mapping (confidence 1.0), as in
        # the other D402 route tests; without it G4 blocks the run first.
        mappings = [{"source": header, "target": renamed, "confidence": 1.0},
                    {"source": "Order Note", "target": "Order Note", "confidence": 1.0},
                    {"source": "amount", "target": "amount", "confidence": 1.0}]
    table = "d402n_" + uuid.uuid4().hex[:8]
    cfg = r.dest_config(kind)
    request = TransferRequest(
        source=EndpointConfig(kind="file", format="csv", extra=dict(dedupe)),
        source_filename="customers.csv", source_content=_csv(header),
        destination=EndpointConfig(kind="database", format=kind, table=table, host=cfg["host"],
                                   port=cfg["port"], database=cfg["database"],
                                   username=cfg["username"], password=cfg["password"],
                                   schema=str(cfg.get("schema") or ""), extra=dict(dedupe)),
        sync_mode="full_refresh_overwrite", schema_policy="propagate_columns",
        validation_mode="strict", mappings=mappings,
    )
    job_id = "d402n" + uuid.uuid4().hex[:16]
    fake.update_job_status(job_id, "pending", transfer_request={})
    try:
        result = UniversalTransferEngine().execute_tracked(request, job_id)
        assert result.success, result.error
        if kind == "mysql":
            got = r.query(kind, f"SELECT `{stored}`, `Order_Note` FROM `{table}`")
        else:
            got = r.query(kind, f'SELECT "{stored}", "Order_Note" FROM public."{table}"')
        rows = {int(k): note for k, note in got}
        assert len(rows) == 10 and rows[3] == "note 3 LATEST"
    finally:
        r.drop(kind, table)
