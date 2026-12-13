from __future__ import annotations

from unittest.mock import Mock, patch

import pytest

from services.cdc_engine import ChangeBatch
from src.transfer.cdc_transfer import _apply_change_batch


@pytest.mark.parametrize("delivery", ["at_least_once", "exactly_once"])
@pytest.mark.parametrize("key", ["id", "tenant,id"])
def test_transformed_cdc_key_is_refused_before_any_batch_side_effect(delivery, key):
    maps = [
        {"source": "id", "target": "id", "transform": "uppercase", "transform_override": True},
        {"source": "tenant", "target": "tenant"},
        {"source": "content", "target": "content"},
    ]
    change = ChangeBatch(
        inserts=[{"id": "abc", "tenant": "west", "content": "new"}],
        deletes=["abc" if key == "id" else "west\x1fabc"],
        resume_token={"lsn": "0/10"},
    )
    with (
        patch("src.transfer.cdc_transfer._write_batch") as write,
        patch("src.transfer.cdc_transfer.delete_by_primary_keys") as delete,
        patch("connectors.cdc_eos_sql.apply_change_batch_exactly_once") as eos,
    ):
        with pytest.raises(ValueError, match="CDC.*primary.key.*transform"):
            _apply_change_batch(
                "sqlite", None, {}, "docs", change, maps, {}, ["tenant", "id", "content"],
                key, 0, 1, delivery_guarantee=delivery,
                pk_source_cols=key.split(","),
            )
    write.assert_not_called()
    delete.assert_not_called()
    eos.assert_not_called()


def test_cdc_run_refuses_transformed_key_before_source_read_or_write():
    from src.transfer.cdc_transfer import run_cdc_database_transfer
    from src.transfer.models import EndpointConfig

    source = EndpointConfig(kind="database", format="generic_sql", database="test", table="src")
    destination = EndpointConfig(kind="database", format="generic_sql", database="test", table="dst")
    with (
        patch("src.transfer.cdc_transfer._read_batch") as read,
        patch("src.transfer.cdc_transfer._write_batch") as write,
    ):
        with pytest.raises(ValueError, match="CDC.*primary.key.*transform"):
            run_cdc_database_transfer(
                source, destination,
                mappings=[{"source": "id", "target": "id", "transform": "uppercase"}],
                schema={"id": "string"},
                stream_contracts=[{"sync_mode": "cdc", "primary_key": "id", "cursor_field": "id"}],
            )
    read.assert_not_called()
    write.assert_not_called()


@pytest.mark.parametrize("key_rule", [
    {"transform": "uppercase"},
    {"code_crosswalk": {"abc": "ABC"}},
])
def test_changed_key_delete_leaves_existing_destination_unchanged(tmp_path, monkeypatch, key_rule):
    import sqlite3
    from contextlib import closing

    monkeypatch.setenv("DATAFLOW_SQLITE_ROOT", str(tmp_path))
    path = tmp_path / "dest.db"
    with closing(sqlite3.connect(path)) as conn:
        conn.execute("CREATE TABLE docs (id TEXT PRIMARY KEY)")
        conn.execute("INSERT INTO docs VALUES ('ABC')")
        conn.commit()
    with pytest.raises(ValueError, match="CDC.*primary.key"):
        _apply_change_batch(
            "sqlite", None, {"database": str(path)}, "docs",
            ChangeBatch(deletes=["abc"]),
            [{"source": "id", "target": "id", **key_rule}],
            {}, ["id"], "id", 0, 1, pk_source_cols=["id"],
        )
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute("SELECT id FROM docs").fetchall() == [("ABC",)]


@pytest.mark.parametrize("refusal", ["key_transform", "bookmark_order", "oracle_checkpoint"])
def test_shared_reader_does_not_fallback_after_safety_refusal(refusal):
    from unittest.mock import MagicMock
    from connectors.oracle_logminer import OracleLogMinerResumeTokenInvalid
    from services.sync_cursor import SyncContract
    from src.transfer.cdc_transfer import CdcKeyTransformUnsupported, _run_cdc_multi_stream
    from services.cdc_exactly_once import CdcSnapshotBookmarkOrderAmbiguous

    source = MagicMock(format="postgresql", table="a,b", collection="")
    destination = MagicMock(format="postgresql", table="out", collection="")
    selected = [
        SyncContract(name="a", sync_mode="cdc", primary_key="id"),
        SyncContract(name="b", sync_mode="cdc", primary_key="id"),
    ]
    errors = {
        "key_transform": CdcKeyTransformUnsupported("CDC primary-key transform refused"),
        "bookmark_order": CdcSnapshotBookmarkOrderAmbiguous("CDC bookmark ordering ambiguous"),
        "oracle_checkpoint": OracleLogMinerResumeTokenInvalid("invalid checkpoint"),
    }
    error = errors[refusal]
    with (
        patch("src.transfer.cdc_transfer._judge_cdc_tables", return_value=[]),
        patch("src.transfer.cdc_transfer._run_cdc_shared_multi_table", side_effect=error),
        patch("src.transfer.cdc_transfer._run_cdc_multi_stream_sequential") as sequential,
        patch("src.transfer.stream_dest_procedure.refuse_cdc_destination_row_apply"),
    ):
        with pytest.raises(type(error)):
            _run_cdc_multi_stream(
                source, destination, [], {}, None, sync_mode="cdc", stream_contracts=[],
                selected=selected, job_id="job", checkpoint=None, checkpoint_service=None,
                backfill_new_fields=False, validation_mode="strict", limit=0,
            )
    sequential.assert_not_called()


@pytest.mark.parametrize("delivery", ["at_least_once", "exactly_once"])
@pytest.mark.parametrize("key_rule", [
    {"transform": "uppercase"},
    {"code_crosswalk": {"abc": "ABC"}},
    {"intentional_omit": True},
])
def test_shared_stream_declared_key_rule_refused_before_reader(delivery, key_rule, tmp_path):
    from services.sync_cursor import SyncContract
    from src.transfer.cdc_transfer import _run_cdc_shared_multi_table
    from src.transfer.models import EndpointConfig

    source = EndpointConfig(kind="database", format="postgresql", database="app", table="orders")
    destination = EndpointConfig(kind="database", format="sqlite", database=str(tmp_path / "dst.db"))
    selected = [
        SyncContract(name="orders", primary_key="id", sync_mode="cdc"),
        SyncContract(name="users", primary_key="id", sync_mode="cdc"),
    ]
    contracts = [
        {"name": "orders", "primary_key": "id", "mappings": [
            {"source": "id", "target": "id", **key_rule}]},
        {"name": "users", "primary_key": "id", "mappings": [
            {"source": "id", "target": "id"}]},
    ]
    with patch("src.transfer.cdc_transfer.PostgreSqlChangeStreamCdc") as reader:
        with pytest.raises(ValueError, match="CDC.*primary.key"):
            _run_cdc_shared_multi_table(
                source, destination, [], {"id": "string"}, None,
                sync_mode="cdc", stream_contracts=contracts, selected=selected, job_id="job",
                checkpoint=None, checkpoint_service=None, backfill_new_fields=False,
                validation_mode="strict", limit=0, delivery_guarantee=delivery,
            )
    reader.assert_not_called()


def test_non_key_transform_does_not_trigger_key_guard():
    from src.transfer.cdc_transfer import _refuse_cdc_key_transforms

    _refuse_cdc_key_transforms(
        [{"source": "id", "target": "doc_id"},
         {"source": "name", "target": "name", "transform": "uppercase"}],
        ["id"], ["doc_id"],
    )


@pytest.mark.parametrize("delivery", ["at_least_once", "exactly_once"])
def test_composite_key_cannot_collapse_to_one_destination_column(delivery):
    maps = [
        {"source": "tenant", "target": "identity"},
        {"source": "id", "target": "IDENTITY"},
    ]
    change = ChangeBatch(inserts=[{"tenant": "west", "id": "1"}], deletes=["west\x1f1"])
    with (
        patch("src.transfer.cdc_transfer._write_batch") as write,
        patch("src.transfer.cdc_transfer.delete_by_primary_keys") as delete,
        patch("connectors.cdc_eos_sql.apply_change_batch_exactly_once") as eos,
    ):
        with pytest.raises(ValueError, match="CDC.*primary.key.*distinct"):
            _apply_change_batch(
                "sqlite", None, {}, "docs", change, maps, {}, ["tenant", "id"],
                "identity,IDENTITY", 0, 1, delivery_guarantee=delivery,
                pk_source_cols=["tenant", "id"],
            )
    write.assert_not_called()
    delete.assert_not_called()
    eos.assert_not_called()


@pytest.mark.parametrize("delivery", ["at_least_once", "exactly_once"])
@pytest.mark.parametrize("mappings", [
    [{"source": "id", "target": "identity"}, {"source": "name", "target": "IDENTITY"}],
    [{"source": "name", "target": "IDENTITY"}, {"source": "id", "target": "identity"}],
])
def test_non_key_cannot_write_into_cdc_key_target(delivery, mappings):
    change = ChangeBatch(inserts=[{"id": "1", "name": "other"}], deletes=["1"])
    with (
        patch("src.transfer.cdc_transfer._write_batch") as write,
        patch("src.transfer.cdc_transfer.delete_by_primary_keys") as delete,
        patch("connectors.cdc_eos_sql.apply_change_batch_exactly_once") as eos,
    ):
        with pytest.raises(ValueError, match="CDC.*primary.key.*target"):
            _apply_change_batch(
                "sqlite", None, {}, "docs", change, mappings, {}, ["id", "name"],
                "identity", 0, 1, delivery_guarantee=delivery, pk_source_cols=["id"],
            )
    write.assert_not_called()
    delete.assert_not_called()
    eos.assert_not_called()


def test_omitted_non_key_does_not_conflict_with_key_target():
    from src.transfer.cdc_transfer import _refuse_cdc_key_transforms

    _refuse_cdc_key_transforms(
        [{"source": "id", "target": "identity"},
         {"source": "name", "target": "identity", "intentional_omit": True}],
        ["id"], ["identity"],
    )


def test_key_target_collision_is_refused_when_source_keys_are_not_supplied():
    from src.transfer.cdc_transfer import _refuse_cdc_key_transforms

    with pytest.raises(ValueError, match="CDC.*primary.key.*target"):
        _refuse_cdc_key_transforms(
            [{"source": "id", "target": "identity"},
             {"source": "name", "target": "identity"}],
            [], ["identity"],
        )


def test_cdc_run_rejects_collapsed_composite_key_before_source_read():
    from src.transfer.cdc_transfer import run_cdc_database_transfer
    from src.transfer.models import EndpointConfig

    source = EndpointConfig(kind="database", format="generic_sql", database="test", table="src")
    destination = EndpointConfig(kind="database", format="generic_sql", database="test", table="dst")
    with (
        patch("src.transfer.cdc_transfer._read_batch") as read,
        patch("src.transfer.cdc_transfer._write_batch") as write,
    ):
        with pytest.raises(ValueError, match="CDC.*primary.key.*distinct"):
            run_cdc_database_transfer(
                source, destination,
                mappings=[
                    {"source": "tenant", "target": "identity"},
                    {"source": "id", "target": "IDENTITY"},
                ],
                schema={"tenant": "string", "id": "string"},
                stream_contracts=[
                    {"sync_mode": "cdc", "primary_key": "tenant,id", "cursor_field": "id"}
                ],
            )
    read.assert_not_called()
    write.assert_not_called()


def test_cdc_run_rejects_unmapped_primary_key_before_source_read():
    from src.transfer.cdc_transfer import run_cdc_database_transfer
    from src.transfer.models import EndpointConfig

    source = EndpointConfig(kind="database", format="generic_sql", database="test", table="src")
    destination = EndpointConfig(kind="database", format="generic_sql", database="test", table="dst")
    with (
        patch("src.transfer.cdc_transfer._read_batch") as read,
        patch("src.transfer.cdc_transfer._write_batch") as write,
    ):
        with pytest.raises(ValueError, match="CDC.*primary.key.*map"):
            run_cdc_database_transfer(
                source, destination,
                mappings=[{"source": "name", "target": "name"}],
                schema={"id": "string", "name": "string"},
                stream_contracts=[
                    {"sync_mode": "cdc", "primary_key": "id", "cursor_field": "id"}
                ],
            )
    read.assert_not_called()
    write.assert_not_called()


def test_shared_stream_rejects_collapsed_composite_key_before_reader(tmp_path):
    from services.sync_cursor import SyncContract
    from src.transfer.cdc_transfer import _run_cdc_shared_multi_table
    from src.transfer.models import EndpointConfig

    source = EndpointConfig(kind="database", format="postgresql", database="app", table="orders")
    destination = EndpointConfig(kind="database", format="sqlite", database=str(tmp_path / "dst.db"))
    selected = [
        SyncContract(name="orders", primary_key="tenant,id", sync_mode="cdc"),
        SyncContract(name="users", primary_key="id", sync_mode="cdc"),
    ]
    contracts = [
        {"name": "orders", "primary_key": "tenant,id", "mappings": [
            {"source": "tenant", "target": "identity"},
            {"source": "id", "target": "IDENTITY"},
        ]},
        {"name": "users", "primary_key": "id", "mappings": [
            {"source": "id", "target": "id"},
        ]},
    ]
    with patch("src.transfer.cdc_transfer.PostgreSqlChangeStreamCdc") as reader:
        with pytest.raises(ValueError, match="CDC.*primary.key.*distinct"):
            _run_cdc_shared_multi_table(
                source, destination, [], {"tenant": "string", "id": "string"}, None,
                sync_mode="cdc", stream_contracts=contracts, selected=selected, job_id="job",
                checkpoint=None, checkpoint_service=None, backfill_new_fields=False,
                validation_mode="strict", limit=0,
            )
    reader.assert_not_called()


def test_shared_stream_rejects_unmapped_declared_key_before_reader(tmp_path):
    from services.sync_cursor import SyncContract
    from src.transfer.cdc_transfer import _run_cdc_shared_multi_table
    from src.transfer.models import EndpointConfig

    source = EndpointConfig(kind="database", format="postgresql", database="app", table="orders")
    destination = EndpointConfig(kind="database", format="sqlite", database=str(tmp_path / "dst.db"))
    selected = [
        SyncContract(name="orders", primary_key="id", sync_mode="cdc"),
        SyncContract(name="users", primary_key="id", sync_mode="cdc"),
    ]
    contracts = [
        {"name": "orders", "primary_key": "id", "mappings": [
            {"source": "name", "target": "name"},
        ]},
        {"name": "users", "primary_key": "id", "mappings": [
            {"source": "id", "target": "id"},
        ]},
    ]
    with patch("src.transfer.cdc_transfer.PostgreSqlChangeStreamCdc") as reader:
        with pytest.raises(ValueError, match="CDC.*primary.key.*map"):
            _run_cdc_shared_multi_table(
                source, destination, [], {"id": "string", "name": "string"}, None,
                sync_mode="cdc", stream_contracts=contracts, selected=selected, job_id="job",
                checkpoint=None, checkpoint_service=None, backfill_new_fields=False,
                validation_mode="strict", limit=0,
            )
    reader.assert_not_called()


@pytest.mark.parametrize("transform", ["uppercase", "trim_id", "uuid", "integer"])
def test_key_transform_is_refused_for_renamed_composite_key(transform):
    from src.transfer.cdc_transfer import _refuse_cdc_key_transforms

    with pytest.raises(ValueError, match="CDC.*primary.key.*transform"):
        _refuse_cdc_key_transforms(
            [{"source": "region", "target": "tenant"},
             {"source": "id", "target": "doc_id", "transform": transform}],
            ["region", "id"], ["tenant", "doc_id"],
        )


@pytest.mark.parametrize("delivery", ["at_least_once", "exactly_once"])
@pytest.mark.parametrize("key_rule", [
    {"code_crosswalk": {"abc": "ABC"}},
    {"code_crosswalk": {}},
    {"intentional_omit": True},
    {"intentionalOmit": True},
    {"engine_transform": "omit"},
])
def test_key_crosswalk_or_omission_is_refused_before_batch_side_effects(delivery, key_rule):
    mapping = {"source": "id", "target": "id", "transform": "none", **key_rule}
    change = ChangeBatch(inserts=[{"id": "abc"}], deletes=["abc"])
    with (
        patch("src.transfer.cdc_transfer._write_batch") as write,
        patch("src.transfer.cdc_transfer.delete_by_primary_keys") as delete,
        patch("connectors.cdc_eos_sql.apply_change_batch_exactly_once") as eos,
    ):
        with pytest.raises(ValueError, match="CDC.*primary.key"):
            _apply_change_batch(
                "sqlite", None, {}, "docs", change, [mapping], {}, ["id"],
                "id", 0, 1, delivery_guarantee=delivery, pk_source_cols=["id"],
            )
    write.assert_not_called()
    delete.assert_not_called()
    eos.assert_not_called()


def test_non_key_crosswalk_does_not_trigger_key_guard():
    from src.transfer.cdc_transfer import _refuse_cdc_key_transforms

    _refuse_cdc_key_transforms(
        [{"source": "id", "target": "id"},
         {"source": "status", "target": "status", "code_crosswalk": {"a": "b"}}],
        ["id"], ["id"],
    )


def test_null_key_crosswalk_is_not_a_declaration():
    from src.transfer.cdc_transfer import _refuse_cdc_key_transforms

    _refuse_cdc_key_transforms(
        [{"source": "id", "target": "id", "code_crosswalk": None}],
        ["id"], ["id"],
    )


def test_key_crosswalk_rewrites_the_written_identity():
    from connectors.writer_common import _convert_mapped_cell

    mapping = {"source": "id", "target": "id", "transform": "none",
               "code_crosswalk": {"abc": "ABC"}}
    value, error = _convert_mapped_cell(
        "abc", "none", mapping, empty_cells_as_null=False,
        dest_nullability={}, target="id",
    )
    assert error is None
    assert value == "ABC"


@pytest.mark.parametrize("delivery", ["at_least_once", "exactly_once"])
@pytest.mark.parametrize("delete_only", [False, True])
def test_inherited_key_crosswalk_refused_after_alignment(delivery, delete_only):
    mapping = {"source": "id", "target": "id", "code_crosswalk": {"abc": "ABC"}}
    change = ChangeBatch(deletes=["abc"]) if delete_only else ChangeBatch(inserts=[{"id": "abc"}])
    lock = {"mappings": [mapping], "headers": ["id"]} if delete_only else {}
    with (
        patch("src.transfer.cdc_transfer._write_batch") as write,
        patch("src.transfer.cdc_transfer.delete_by_primary_keys") as delete,
        patch("connectors.cdc_eos_sql.apply_change_batch_exactly_once") as eos,
    ):
        with pytest.raises(ValueError, match="CDC.*primary.key.*crosswalk"):
            _apply_change_batch(
                "sqlite", None, {}, "docs", change, [mapping], {}, ["id"],
                "id", 0, 1, delivery_guarantee=delivery, mappings_inherited=True,
                pk_source_cols=["id"], align_lock=lock,
            )
    write.assert_not_called()
    delete.assert_not_called()
    eos.assert_not_called()


@pytest.mark.parametrize("delivery", ["at_least_once", "exactly_once"])
def test_shared_inherited_key_crosswalk_never_acknowledges_unsafe_batch(delivery, tmp_path):
    from types import SimpleNamespace

    from services.sync_cursor import SyncContract
    from src.transfer.cdc_transfer import _run_cdc_shared_multi_table
    from src.transfer.models import EndpointConfig

    reader = SimpleNamespace(
        is_available=lambda: True,
        snapshot=lambda: iter([ChangeBatch(
            inserts=[{"id": "abc"}], table="orders",
            resume_token="slot=s|phase=streaming|lsn=0/1", ack_barrier=True,
        )]),
        close=lambda: None,
    )
    reader.ack = Mock()
    source = EndpointConfig(kind="database", format="postgresql", database="app", table="orders")
    destination = EndpointConfig(kind="database", format="sqlite", database=str(tmp_path / "dst.db"))
    selected = [SyncContract(name=name, primary_key="id", sync_mode="cdc")
                for name in ("orders", "users")]
    opened = SimpleNamespace(resume=None, fence_epoch=0, dest_lsn=None, fence_raised=False)
    with (
        patch("src.transfer.cdc_transfer.PostgreSqlChangeStreamCdc", return_value=reader),
        patch("src.transfer.cdc_transfer.get_watermark", return_value=None),
        patch("src.transfer.cdc_transfer.set_watermark") as watermark,
        patch("src.transfer.cdc_transfer._write_batch") as write,
        patch("connectors.cdc_eos_sql.open_eos_session", return_value=opened),
        patch("connectors.cdc_eos_sql.apply_eos_bundle") as bundle,
        patch("src.transfer.cdc_transfer._seed_cdc_lease_from_dest_fence"),
        patch("src.transfer.adapters_introspect._introspect_table_schema_rich",
              return_value=({}, {}, [])),
    ):
        with pytest.raises(ValueError, match="CDC.*primary.key.*crosswalk"):
            _run_cdc_shared_multi_table(
                source, destination,
                [{"source": "id", "target": "id", "code_crosswalk": {"abc": "ABC"}}],
                {"id": "string"}, None, sync_mode="cdc",
                stream_contracts=[{"name": name, "primary_key": "id"}
                                  for name in ("orders", "users")],
                selected=selected, job_id="test", checkpoint=None, checkpoint_service=None,
                backfill_new_fields=False, validation_mode="strict", limit=0,
                delivery_guarantee=delivery,
            )
    write.assert_not_called()
    bundle.assert_not_called()
    watermark.assert_not_called()
    reader.ack.assert_not_called()
