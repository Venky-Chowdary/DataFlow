"""DW-D464: a CDC schedule key with no configured transform must run.

QA round 92 (build cb16e0f681f5): SQL Server → MySQL, SQL Server → PostgreSQL
and MySQL → PostgreSQL CDC schedules were refused before any batch with
"CDC primary-key transform 'integer' on 'id'". The schedule GET stored
``transform: none`` (or no transform), ``column_profile.numeric_kind``
``integer`` and suggested carrier INTEGER. The write path's numeric wire
guard rewrites that declaration to ``integer`` so one bad cell quarantines.
That stamp is not a configured key transform (BR-43, BR-47).

A stored ``upper`` or a code crosswalk is still refused, and schedule save
refuses it with the same function Execute uses (R8, BR-31, BR-47).
"""

from __future__ import annotations

from unittest.mock import patch

import pytest

from services.plan_execute_blockers import schedule_plan_refusal
from services.schedule_store import PipelineSchedule
from services.transform_resolver import attach_transforms_to_mappings
from src.transfer.mapping_write_stamp import enrich_mappings_with_types

# The three pairs QA refused on cb16e0f681f5, with each engine's integer spelling.
_PAIRS = [
    ("sqlserver", "mysql", "int", "int"),
    ("sqlserver", "postgresql", "int", "integer"),
    ("mysql", "postgresql", "int", "integer"),
]


def _stored_key_mapping(*, transform: str | None = "none", **extra: object) -> dict:
    """The mapping shape GET /schedules returns for an untransformed integer key."""
    row: dict = {
        "source": "id",
        "target": "id",
        "confidence": 0.99,
        "source_type": "int",
        "target_type": "INTEGER",
        "column_profile": {
            "numeric_kind": "integer",
            "suggested_carrier": "INTEGER",
        },
    }
    if transform is not None:
        row["transform"] = transform
    row.update(extra)
    return row


def _schedule_body(mapping: dict) -> dict:
    """Round-trip the stored row through the schedule document GET returns."""
    sched = PipelineSchedule(
        id="sched-d464",
        name="s6",
        source_connector_id="src",
        source_table="dbo.widget",
        dest_connector_id="dst",
        dest_table="widget",
        interval="hourly",
        sync_mode="cdc",
        primary_key="id",
        mappings=[mapping, {"source": "name", "target": "name", "transform": "none", "confidence": 0.99}],
        stream_contracts=[{
            "name": "dbo.widget",
            "sync_mode": "cdc",
            "primary_key": "id",
            "cursor_field": "id",
            "selected": True,
        }],
    )
    body = sched.to_dict()
    stored = body["mappings"][0]
    if "transform" in mapping:
        assert stored.get("transform") == mapping["transform"]
    else:
        assert "transform" not in stored
    assert stored["column_profile"]["numeric_kind"] == "integer"
    assert stored["column_profile"]["suggested_carrier"] == "INTEGER"
    assert not body.get("shape_recipe")
    return body


def _enriched(mapping: dict, source_type: str, dest_type: str) -> list[dict]:
    body = _schedule_body(mapping)
    return enrich_mappings_with_types(
        body["mappings"],
        column_types={"id": source_type, "name": "varchar"},
        dest_types={"id": dest_type, "name": "varchar"},
    )


@pytest.mark.parametrize("src_fmt,dst_fmt,src_type,dst_type", _PAIRS)
@pytest.mark.parametrize("stored_transform", ["none", ""])
def test_wire_cast_on_an_unconfigured_key_is_not_refused(
    src_fmt, dst_fmt, src_type, dst_type, stored_transform
):
    """AC-1 / AC-3: profile, carrier and the inferred integer cast are not a user transform."""
    # "" means the GET row has no transform key at all (a key nobody configured).
    mapping = _stored_key_mapping(transform=None if stored_transform == "" else stored_transform)
    if stored_transform == "":
        mapping.pop("transform", None)
    enriched = _enriched(mapping, src_type, dst_type)
    assert enriched[0]["transform"] == "integer", (src_fmt, dst_fmt, enriched[0])
    assert str(enriched[0].get("declared_transform") or "") in {"", "none"}
    from src.transfer.cdc_transfer import _refuse_cdc_key_transforms

    _refuse_cdc_key_transforms(enriched, ["id"], ["id"])
    # The pair is part of the contract: the same rows must pass the run entry.
    _assert_run_passes_the_guard(src_fmt, dst_fmt, src_type, enriched)


def _assert_run_passes_the_guard(src_fmt: str, dst_fmt: str, src_type: str, mappings: list[dict]) -> None:
    from src.transfer.cdc_transfer import run_cdc_database_transfer
    from src.transfer.models import EndpointConfig

    class _PastGuard(Exception):
        pass

    source = EndpointConfig(kind="database", format=src_fmt, database="app", table="widget")
    destination = EndpointConfig(kind="database", format=dst_fmt, database="app", table="widget")
    with patch("src.transfer.cdc_transfer.get_watermark", side_effect=_PastGuard("past-guard")):
        with pytest.raises(_PastGuard):
            run_cdc_database_transfer(
                source,
                destination,
                mappings,
                {"id": src_type, "name": "varchar"},
                stream_contracts=[{
                    "name": "widget",
                    "sync_mode": "cdc",
                    "primary_key": "id",
                    "cursor_field": "id",
                    "selected": True,
                }],
            )


def test_column_profile_and_suggested_transform_are_not_a_configured_transform():
    """AC-3: numeric_kind, suggested carrier and suggested_transform are not the declaration."""
    from src.transfer.cdc_transfer import _refuse_cdc_key_transforms

    mapping = _stored_key_mapping(transform="none", suggested_transform="integer")
    _refuse_cdc_key_transforms([mapping], ["id"], ["id"])
    enriched = _enriched(mapping, "int", "int")
    assert enriched[0]["column_profile"]["numeric_kind"] == "integer"
    assert enriched[0]["transform"] == "integer"
    _refuse_cdc_key_transforms(enriched, ["id"], ["id"])


@pytest.mark.parametrize("src_fmt,dst_fmt,src_type,dst_type", _PAIRS)
def test_configured_integer_cast_is_still_refused(src_fmt, dst_fmt, src_type, dst_type):
    """Negative control: an operator-stored integer cast still cannot ride a delete identity."""
    from src.transfer.cdc_transfer import _refuse_cdc_key_transforms

    enriched = _enriched(_stored_key_mapping(transform="integer"), src_type, dst_type)
    assert enriched[0]["declared_transform"] == "integer"
    with pytest.raises(ValueError, match=r"CDC primary-key transform 'integer' on 'id'"):
        _refuse_cdc_key_transforms(enriched, ["id"], ["id"])


@pytest.mark.parametrize("key_rule,named", [
    ({"transform": "upper"}, "upper"),
    ({"transform": "uppercase"}, "uppercase"),
    ({"transform": "none", "code_crosswalk": {"1": "2"}}, "crosswalk"),
])
def test_schedule_save_refuses_a_configured_key_transform(key_rule, named):
    """AC-2: save (R8) refuses a real key transform and names it. BR-31, BR-43, BR-47."""
    mapping = _stored_key_mapping(**key_rule)
    body = _schedule_body(mapping)
    refusal = str(schedule_plan_refusal(body))
    assert "primary-key" in refusal.lower()
    assert named in refusal.lower()
    assert "integer" not in refusal.lower() or named == "integer"


def test_schedule_save_allows_an_unconfigured_integer_key():
    """AC-1 at save: transform none, a column profile and no recipe are not a refusal."""
    body = _schedule_body(_stored_key_mapping(transform="none"))
    refusal = str(schedule_plan_refusal(body))
    assert "primary-key transform" not in refusal.lower()
    assert "crosswalk" not in refusal.lower()


@pytest.mark.parametrize("edited", ["upper", "hash_pii", "mask_pii", "trim"])
def test_map_render_then_edit_is_refused_at_save_and_at_run(edited):
    """A Map row copied as ``{...row, transform: edited}`` must not keep a stale stamp.

    The mapping screen resolves with ``for_write=False`` and must not emit
    ``declared_transform``. Save and the run both refuse the edited key.
    """
    from src.transfer.cdc_transfer import _refuse_cdc_key_transforms

    rendered = attach_transforms_to_mappings(
        [_stored_key_mapping(transform="none")],
        column_types={"id": "int"},
        dest_types={"id": "int"},
        for_write=False,
    )
    assert "declared_transform" not in rendered[0]
    edited_row = {**rendered[0], "transform": edited}
    # A client that still sends the old empty stamp cannot hide the edit.
    stale = {**edited_row, "declared_transform": ""}
    for row in (edited_row, stale):
        body = {
            "sync_mode": "cdc",
            "primary_key": "id",
            "mappings": [row],
            "stream_contracts": [{
                "name": "widget",
                "sync_mode": "cdc",
                "primary_key": "id",
                "selected": True,
            }],
        }
        refusal = str(schedule_plan_refusal(body))
        assert edited in refusal.lower(), refusal
        enriched = attach_transforms_to_mappings(
            [row],
            column_types={"id": "int"},
            dest_types={"id": "int"},
            for_write=True,
        )
        with pytest.raises(ValueError, match=edited):
            _refuse_cdc_key_transforms(enriched, ["id"], ["id"])
    stored = PipelineSchedule(
        id="sched-d464-edit",
        name="s6",
        source_connector_id="src",
        source_table="widget",
        dest_connector_id="dst",
        dest_table="widget",
        interval="hourly",
        sync_mode="cdc",
        primary_key="id",
        mappings=[stale],
    ).to_dict()
    assert "declared_transform" not in stored["mappings"][0]
    assert stored["mappings"][0]["transform"] == edited


@pytest.mark.parametrize("mapping", [
    {"source": "id", "target": "id", "transform": "integer", "declared_transform": "none",
     "source_type": "VARCHAR", "target_type": "INTEGER"},
    {"source": "id", "target": "id", "transform": "datetime", "declared_transform": "none",
     "source_type": "TIMESTAMP", "target_type": "TIMESTAMP"},
    {"source": "id", "target": "id", "transform": "uuid", "declared_transform": "",
     "source_type": "UUID", "target_type": "UUID"},
])
def test_non_identity_casts_are_not_exempt(mapping):
    """Only integer/decimal on a numeric source and target is an identity wire cast."""
    from src.transfer.cdc_transfer import _refuse_cdc_key_transforms

    with pytest.raises(ValueError, match="CDC primary-key transform"):
        _refuse_cdc_key_transforms([mapping], ["id"], ["id"])


def test_text_integer_cast_of_00042_is_refused_after_the_write_stamp():
    rendered = attach_transforms_to_mappings(
        [{
            "source": "id",
            "target": "id",
            "transform": "none",
            "source_type": "VARCHAR",
            "target_type": "INTEGER",
        }],
        column_types={"id": "VARCHAR"},
        dest_types={"id": "INTEGER"},
        for_write=True,
    )
    from src.transfer.cdc_transfer import _refuse_cdc_key_transforms

    assert rendered[0]["transform"] == "integer"
    with pytest.raises(ValueError, match="integer"):
        _refuse_cdc_key_transforms(rendered, ["id"], ["id"])


def test_schedule_save_allows_a_key_with_no_transform_field():
    mapping = _stored_key_mapping(transform=None)
    mapping.pop("transform", None)
    body = _schedule_body(mapping)
    assert "transform" not in body["mappings"][0]
    refusal = str(schedule_plan_refusal(body))
    assert "primary-key transform" not in refusal.lower()
