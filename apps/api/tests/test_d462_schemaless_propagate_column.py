"""DW-D456 / DW-D462: propagate_columns carries a new source column.

A schedule replays the mappings stored before ``tier`` existed. The policy
carries that column onto a destination that already exists and onto one this
run creates, on a table and on a document sink. The created column uses the
destination engine's type for the source catalog type. A column the operator
declared omitted stays omitted. ``manual_review`` still refuses.
"""

from __future__ import annotations

import pytest

from src.transfer.engine_schema_propagation import (
    _plan_schema_auto_propagate,
    _record_schema_propagation,
)
from src.transfer.models import EndpointConfig, TransferRequest
from src.transfer.source_column_coverage import SourceColumnsUnaccounted


class _Store:
    def update_job_status(self, *_args, **_kwargs):
        return True


def _request(fmt: str, *, policy: str = "propagate_columns", skip: bool = True) -> TransferRequest:
    return TransferRequest(
        source=EndpointConfig(kind="database", format="postgresql", table="accounts"),
        destination=EndpointConfig(kind="database", format=fmt, table="accounts"),
        mappings=[
            {"source": "id", "target": "id", "confidence": 0.99},
            {"source": "name", "target": "name", "confidence": 0.99},
        ],
        schema_policy=policy,
        skip_preflight=skip,
        sync_mode="incremental_upsert",
    )


def _plan(fmt: str, **kwargs):
    request = _request(fmt, **kwargs)
    return _plan_schema_auto_propagate(
        request=request,
        columns=["id", "name", "tier"],
        schema={"id": "INTEGER", "name": "TEXT", "tier": "TEXT"},
        mappings=list(request.mappings),
        dest_schema_types={"id": "string", "name": "string"},
    )


# Node ids must not contain "mongodb": the suite skips those when no server
# is listening, and these tests never open one. They plan the write.
@pytest.mark.parametrize("fmt", ["mongodb", "dynamodb"], ids=["document", "keyvalue"])
def test_propagate_carries_a_new_field_into_an_existing_document_sink(fmt):
    planned = _plan(fmt)
    sources = {m.get("source") for m in planned}
    assert "tier" in sources, planned
    tier = next(m for m in planned if m.get("source") == "tier")
    assert tier["target"] == "tier"
    assert tier.get("propagated") is True

    request = _request(fmt)
    _record_schema_propagation(
        _Store(), "job", ["id", "name", "tier"], planned,
        {"id": "string", "name": "string"}, request,
    )


@pytest.mark.parametrize("fmt", ["mongodb", "dynamodb"], ids=["document", "keyvalue"])
def test_manual_review_still_refuses_the_unmapped_field(fmt):
    planned = _plan(fmt, policy="manual_review")
    assert "tier" not in {m.get("source") for m in planned}

    request = _request(fmt, policy="manual_review")
    with pytest.raises(SourceColumnsUnaccounted, match="neither mapped nor declared omitted: tier"):
        _record_schema_propagation(
            _Store(), "job", ["id", "name", "tier"], planned,
            {"id": "string", "name": "string"}, request,
        )


def test_an_omitted_field_is_not_carried_into_a_document_sink():
    request = _request("mongodb")
    stored = [
        *request.mappings,
        {"source": "tier", "target": "", "intentional_omit": True},
    ]
    planned = _plan_schema_auto_propagate(
        request=request,
        columns=["id", "name", "tier"],
        schema={"id": "INTEGER", "name": "TEXT", "tier": "TEXT"},
        mappings=stored,
        dest_schema_types={"id": "string", "name": "string"},
    )
    writes = [m for m in planned if m.get("source") == "tier" and m.get("target")]
    assert writes == []
    _record_schema_propagation(
        _Store(), "job", ["id", "name", "tier"], planned,
        {"id": "string", "name": "string"}, request,
    )


def test_an_existing_sink_with_an_empty_profile_still_carries_the_field():
    """A cold sample of a collection that exists returns no fields.

    The probe still says the collection exists. Leaving the profile empty
    refused ``tier`` once and then succeeded once the sample was warm.
    """
    from src.transfer.source_column_coverage import DEST_EXISTED_PROBE_KEY

    request = _request("mongodb")
    request.destination.extra = {DEST_EXISTED_PROBE_KEY: True}
    planned = _plan_schema_auto_propagate(
        request=request,
        columns=["id", "name", "tier"],
        schema={"id": "INTEGER", "name": "TEXT", "tier": "TEXT"},
        mappings=list(request.mappings),
        dest_schema_types={},
    )
    assert "tier" in {m.get("source") for m in planned}
    _record_schema_propagation(
        _Store(), "job", ["id", "name", "tier"], planned, {}, request,
    )


def test_an_existing_object_store_with_an_empty_profile_carries_the_field():
    """The same rule is every sink with no column DDL, not one engine."""
    from src.transfer.source_column_coverage import DEST_EXISTED_PROBE_KEY

    request = _request("s3")
    request.destination.extra = {DEST_EXISTED_PROBE_KEY: True}
    planned = _plan_schema_auto_propagate(
        request=request,
        columns=["id", "name", "tier"],
        schema={"id": "INTEGER", "name": "TEXT", "tier": "TEXT"},
        mappings=list(request.mappings),
        dest_schema_types={},
    )
    assert "tier" in {m.get("source") for m in planned}


def test_a_new_document_sink_carries_the_column_before_it_exists():
    """Cold run: the collection is not there yet, and ``tier`` is still written."""
    request = _request("mongodb")
    planned = _plan_schema_auto_propagate(
        request=request,
        columns=["id", "name", "tier"],
        schema={"id": "INTEGER", "name": "TEXT", "tier": "TEXT"},
        mappings=list(request.mappings),
        dest_schema_types={},
    )
    assert "tier" in {m.get("source") for m in planned}
    _record_schema_propagation(
        _Store(), "job", ["id", "name", "tier"], planned, {}, request,
    )


def test_a_new_relational_table_keeps_the_source_decimal_precision():
    """MySQL DECIMAL(12,2) → a PostgreSQL table this run creates is not text."""
    request = _request("postgresql")
    planned = _plan_schema_auto_propagate(
        request=request,
        columns=["id", "name", "amount"],
        schema={"id": "INT", "name": "VARCHAR(40)", "amount": "DECIMAL(12,2)"},
        mappings=list(request.mappings),
        dest_schema_types={},
    )
    amount = next(m for m in planned if m.get("source") == "amount")
    stamped = str(amount.get("target_type") or "").upper().replace(" ", "")
    assert "12" in stamped and "2" in stamped, stamped
    assert "TEXT" not in stamped and "CHAR" not in stamped, stamped


def test_validate_adopts_the_field_before_the_coverage_gate():
    from services.preflight_service import run_file_preflight

    result = run_file_preflight(
        columns=["id", "name", "tier"],
        column_types={"id": "INTEGER", "name": "TEXT", "tier": "TEXT"},
        row_count=2,
        mappings=[
            {"source": "id", "target": "id", "confidence": 0.99, "target_type": "INTEGER"},
            {"source": "name", "target": "name", "confidence": 0.99, "target_type": "TEXT"},
        ],
        sample_rows=[
            {"id": 1, "name": "a", "tier": "gold"},
            {"id": 2, "name": "b", "tier": "silver"},
        ],
        destination_connected=True,
        destination_db_type="mongodb",
        destination_table_exists=True,
        destination_column_types={"id": "string", "name": "string"},
        destination_can_write=True,
        schema_policy="propagate_columns",
        skip_population_fit=True,
        sync_mode="incremental_upsert",
    )
    sources = [m["source"] for m in result["plan"]["mappings"]]
    assert "tier" in sources, result["plan"]
    blockers = " ".join(str(b.get("message") or b) for b in result.get("blockers") or [])
    assert "neither mapped nor declared omitted" not in blockers, blockers


def test_validate_creates_a_missing_table_with_the_new_column():
    """Studio Validate and Execute share the cold-create decision (rule 12)."""
    from services.preflight_service import run_file_preflight

    result = run_file_preflight(
        columns=["id", "name", "amount"],
        column_types={"id": "INT", "name": "VARCHAR(40)", "amount": "DECIMAL(12,2)"},
        row_count=1,
        mappings=[
            {"source": "id", "target": "id", "confidence": 0.99, "target_type": "INTEGER"},
            {"source": "name", "target": "name", "confidence": 0.99, "target_type": "VARCHAR(40)"},
        ],
        sample_rows=[{"id": 1, "name": "a", "amount": "10.25"}],
        source_kind="database",
        source_format="mysql",
        destination_connected=True,
        destination_db_type="postgresql",
        destination_table_exists=False,
        destination_column_types={},
        destination_can_write=True,
        schema_policy="propagate_columns",
        skip_population_fit=True,
        sync_mode="full_refresh_overwrite",
    )
    amount = next(m for m in result["plan"]["mappings"] if m.get("source") == "amount")
    stamped = str(amount.get("target_type") or "").upper().replace(" ", "")
    assert "12" in stamped and "2" in stamped, stamped
    blockers = " ".join(str(b.get("message") or b) for b in result.get("blockers") or [])
    assert "neither mapped nor declared omitted" not in blockers, blockers
