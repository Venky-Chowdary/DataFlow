"""Complete SQL Server Change Tracking + Oracle flashback CDC unit tests."""

from __future__ import annotations

import json
from decimal import Decimal
from unittest.mock import MagicMock, patch

import pytest

from connectors.oracle_change_stream import (
    OracleFlashbackCdc,
    decode_oracle_resume_token,
    encode_oracle_resume_token,
)
from connectors.sqlserver_change_stream import (
    SqlServerChangeTrackingCdc,
    decode_sqlserver_resume_token,
    encode_sqlserver_resume_token,
)
from services.cdc_engine import ChangeBatch


def test_sqlserver_resume_token_roundtrip() -> None:
    token = encode_sqlserver_resume_token(42, table="orders", phase="snapshot", offset=100)
    state = decode_sqlserver_resume_token(token)
    assert state["version"] == 42
    assert state["phase"] == "snapshot"
    assert state["offset"] == 100
    legacy = decode_sqlserver_resume_token("mssql-ct:orders:7")
    assert legacy["version"] == 7
    assert legacy["phase"] == "streaming"


def test_sqlserver_snapshot_dumps_rows_and_handoff() -> None:
    cdc = SqlServerChangeTrackingCdc(
        {"host": "localhost", "database": "app"},
        table="orders",
        primary_key="id",
        schema="dbo",
        batch_size=2,
    )
    conn = MagicMock()
    cur = MagicMock()
    cur.description = [("id",), ("amount",)]
    # current version, then two dump pages, then empty
    cur.fetchone.side_effect = [(10,),]
    cur.fetchall.side_effect = [
        [("1", "10"), ("2", "20")],
        [("3", "30")],
        [],
    ]
    conn.__enter__ = MagicMock(return_value=conn)
    conn.__exit__ = MagicMock(return_value=False)
    conn.cursor.return_value.__enter__ = MagicMock(return_value=cur)
    conn.cursor.return_value.__exit__ = MagicMock(return_value=False)

    with patch.object(cdc, "_conn", return_value=conn):
        batches = list(cdc.snapshot())

    assert len(batches) == 3  # 2 data + handoff
    assert len(batches[0].inserts) == 2
    assert decode_sqlserver_resume_token(batches[0].resume_token)["phase"] == "snapshot"
    assert decode_sqlserver_resume_token(batches[-1].resume_token)["phase"] == "streaming"
    assert decode_sqlserver_resume_token(batches[-1].resume_token)["version"] == 10
    assert sum(len(b.inserts) for b in batches) == 3


def test_sqlserver_poll_hydrates_and_deletes() -> None:
    token = encode_sqlserver_resume_token(5, table="orders", phase="streaming")
    cdc = SqlServerChangeTrackingCdc(
        {"host": "localhost", "database": "app"},
        table="orders",
        primary_key="id",
        resume_token=token,
    )
    conn = MagicMock()
    cur = MagicMock()
    # min_valid + current, then CT rows, then hydrate SELECT *
    cur.fetchone.return_value = (1, 100)
    cur.description = [("id",), ("amount",)]
    cur.fetchall.side_effect = [
        [(6, "I", "1"), (7, "U", "2"), (8, "D", "3")],
        [("1", "100"), ("2", "200")],
    ]
    conn.__enter__ = MagicMock(return_value=conn)
    conn.__exit__ = MagicMock(return_value=False)
    conn.cursor.return_value.__enter__ = MagicMock(return_value=cur)
    conn.cursor.return_value.__exit__ = MagicMock(return_value=False)

    with patch.object(cdc, "_conn", return_value=conn):
        batches = list(cdc.poll())

    assert len(batches) == 1
    batch = batches[0]
    assert batch.deletes == ["3"]
    assert any(r.get("id") == "1" for r in batch.inserts)
    assert any(r.get("id") == "2" for r in batch.updates)
    assert decode_sqlserver_resume_token(batch.resume_token)["version"] == 8


def test_sqlserver_poll_raises_ct_gap_before_changetable() -> None:
    """Microsoft: last_sync_version < min_valid must not call CHANGETABLE."""
    import pytest

    from services.cdc_cursor_gap import CdcCtGapError

    token = encode_sqlserver_resume_token(5, table="orders", phase="streaming")
    cdc = SqlServerChangeTrackingCdc(
        {"host": "localhost", "database": "app"},
        table="orders",
        primary_key="id",
        resume_token=token,
    )
    conn = MagicMock()
    cur = MagicMock()
    cur.fetchone.return_value = (10, 12)
    conn.__enter__ = MagicMock(return_value=conn)
    conn.__exit__ = MagicMock(return_value=False)
    conn.cursor.return_value.__enter__ = MagicMock(return_value=cur)
    conn.cursor.return_value.__exit__ = MagicMock(return_value=False)

    with patch.object(cdc, "_conn", return_value=conn):
        with pytest.raises(CdcCtGapError) as exc:
            list(cdc.poll())

    assert exc.value.code == "cdc_ct_gap"
    assert exc.value.resume == "5"
    assert exc.value.retained == "10"
    changetable_calls = [
        str(c.args[0]) for c in cur.execute.call_args_list if c.args and "CHANGETABLE" in str(c.args[0])
    ]
    assert changetable_calls == []


def test_assert_resume_version_in_retention_allows_edge() -> None:
    from connectors.sqlserver_change_stream import assert_resume_version_in_retention
    from services.cdc_cursor_gap import CdcCtGapError

    assert_resume_version_in_retention(10, 5, cursor_key="ck")
    assert_resume_version_in_retention(5, 5, cursor_key="ck")
    try:
        assert_resume_version_in_retention(4, 5, cursor_key="ck")
    except CdcCtGapError as exc:
        assert exc.code == "cdc_ct_gap"
        return
    raise AssertionError("expected CdcCtGapError")


def test_oracle_resume_token_and_snapshot() -> None:
    token = encode_oracle_resume_token(1000, table="ORDERS", phase="snapshot", offset=50)
    state = decode_oracle_resume_token(token)
    assert state["scn"] == 1000
    assert state["offset"] == 50

    cdc = OracleFlashbackCdc(
        {"host": "localhost", "username": "APP"},
        table="orders",
        primary_key="id",
        schema="APP",
        batch_size=2,
    )
    conn = MagicMock()
    cur = MagicMock()
    cur.description = [("ID",), ("AMOUNT",)]
    cur.fetchone.side_effect = [(9000,)]
    cur.fetchall.side_effect = [
        [("1", "10"), ("2", "20")],
        [],
    ]
    conn.__enter__ = MagicMock(return_value=conn)
    conn.__exit__ = MagicMock(return_value=False)
    conn.cursor.return_value.__enter__ = MagicMock(return_value=cur)
    conn.cursor.return_value.__exit__ = MagicMock(return_value=False)

    with patch.object(cdc, "_conn", return_value=conn):
        batches = list(cdc.snapshot())

    assert len(batches[0].inserts) == 2
    assert "DF_RN" not in batches[0].inserts[0]
    assert decode_oracle_resume_token(batches[-1].resume_token)["scn"] == 9000
    assert decode_oracle_resume_token(batches[-1].resume_token)["phase"] == "streaming"
    select_sql = [
        str(c.args[0])
        for c in cur.execute.call_args_list
        if c.args and "SELECT" in str(c.args[0]).upper() and "FROM" in str(c.args[0]).upper()
    ]
    dump_sql = [s for s in select_sql if "V$DATABASE" not in s.upper()]
    assert dump_sql
    assert all("ROW_NUMBER" not in s.upper() for s in dump_sql)
    assert all("OFFSET" not in s.upper() for s in dump_sql)


@pytest.mark.parametrize("token", [
    "broken", "oracle-scn:orders:nope", '{"kind":"oracle-scn","scn":"oops"}',
    '{"kind":"other","scn":10}', '{"kind":"oracle-scn","scn":10,"phase":"typo"}',
    '{"kind":"oracle-scn","scn":0,"phase":"streaming"}',
    '{"kind":"oracle-scn","scn":10,"phase":"snapshot","offset":-1}',
    '{"kind":"oracle-scn","scn":10.5,"phase":"streaming"}',
    '{"kind":"oracle-scn","scn":true,"phase":"streaming"}',
    '{"kind":"oracle-scn","scn":10,"phase":"snapshot","snapshot_pinned":true,"last_pk":{"id":10}}',
    '{"kind":"oracle-scn","scn":10,"phase":"snapshot","snapshot_pinned":true,"last_pk":10}',
    '{"kind":"oracle-scn","scn":10,"phase":"snapshot","snapshot_pinned":"true"}',
    '{"kind":"oracle-scn","scn":10,"phase":"streaming","table":["orders"]}',
    '{"kind":"oracle-scn","scn":10,"phase":"streaming","schema":null}',
    '{"kind":"oracle-scn","scn":10,"phase":"streaming","primary_key":["id"]}',
])
def test_oracle_refuses_invalid_nonempty_resume_token(token) -> None:
    from connectors.oracle_change_stream import OracleFlashbackResumeTokenInvalid

    with pytest.raises(OracleFlashbackResumeTokenInvalid):
        OracleFlashbackCdc(
            {"username": "APP"}, table="orders", primary_key="id", resume_token=token
        )


@pytest.mark.parametrize("token", ["17", "oracle-scn:orders:17"])
def test_oracle_accepts_legacy_streaming_resume_tokens(token) -> None:
    cdc = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id", resume_token=token
    )
    assert (cdc.scn, cdc.phase) == (17, "streaming")


def test_oracle_legacy_named_streaming_token_refuses_other_table() -> None:
    from connectors.oracle_change_stream import OracleFlashbackResumeTokenInvalid

    with pytest.raises(OracleFlashbackResumeTokenInvalid, match="identity"):
        OracleFlashbackCdc(
            {"username": "APP"}, table="orders", primary_key="id",
            resume_token="oracle-scn:customers:17",
        )


@pytest.mark.parametrize("token", [
    "oracle-scn:customers:17:18", "oracle-scn::17",
])
def test_oracle_refuses_ambiguous_legacy_streaming_tokens(token) -> None:
    from connectors.oracle_change_stream import OracleFlashbackResumeTokenInvalid

    with pytest.raises(OracleFlashbackResumeTokenInvalid):
        OracleFlashbackCdc(
            {"username": "APP"}, table="orders", primary_key="id", resume_token=token
        )


@pytest.mark.parametrize("token", [
    "corrupt-watermark",
    "oracle-scn:customers:17",
    encode_oracle_resume_token(17, table="customers", schema="APP", primary_key="ID"),
    encode_oracle_resume_token(17, table="orders", schema="APP", primary_key="OTHER_ID"),
])
def test_oracle_invalid_resume_token_never_falls_back_to_query(token) -> None:
    from connectors.oracle_change_stream import OracleFlashbackResumeTokenInvalid
    from src.transfer.cdc_transfer import run_cdc_database_transfer
    from src.transfer.models import EndpointConfig

    class UnavailableLogMiner:
        def __init__(self, *_args, **_kwargs):
            pass

        def is_available(self):
            return False

    source = EndpointConfig(kind="database", format="oracle", table="orders", schema="APP")
    destination = EndpointConfig(kind="database", format="sqlite", database="unused", table="dst")
    with (
        patch("src.transfer.cdc_transfer.OracleLogMinerCdc", UnavailableLogMiner),
        patch("src.transfer.cdc_transfer.CdcEngine") as query,
        patch("src.transfer.cdc_transfer.get_watermark", return_value=token),
        patch("src.transfer.cdc_transfer.set_watermark") as watermark,
    ):
        with pytest.raises(OracleFlashbackResumeTokenInvalid):
            run_cdc_database_transfer(
                source, destination,
                mappings=[{"source": "id", "target": "id"}],
                schema={"id": "INTEGER"},
                stream_contracts=[
                    {"sync_mode": "cdc", "primary_key": "id", "cursor_field": "id"}
                ],
                job_id="oracle-invalid-watermark",
            )
    query.assert_not_called()
    watermark.assert_not_called()


def test_oracle_flashback_watermark_keeps_capture_route() -> None:
    from src.transfer.cdc_transfer import run_cdc_database_transfer
    from src.transfer.models import EndpointConfig

    source = EndpointConfig(kind="database", format="oracle", table="orders", schema="APP")
    destination = EndpointConfig(kind="database", format="sqlite", database="unused", table="dst")
    token = encode_oracle_resume_token(17, table="orders", phase="streaming")
    with (
        patch("src.transfer.cdc_transfer.OracleLogMinerCdc") as logminer,
        patch("src.transfer.cdc_transfer.OracleFlashbackCdc") as flashback,
        patch("src.transfer.cdc_transfer.CdcEngine") as query,
        patch("src.transfer.cdc_transfer.get_watermark", return_value=token),
        patch("src.transfer.cdc_transfer.set_watermark") as watermark,
    ):
        flashback.return_value.is_available.return_value = False
        with pytest.raises(RuntimeError, match="existing Flashback checkpoint"):
            run_cdc_database_transfer(
                source, destination,
                mappings=[{"source": "id", "target": "id"}],
                schema={"id": "INTEGER"},
                stream_contracts=[
                    {"sync_mode": "cdc", "primary_key": "id", "cursor_field": "id"}
                ],
                job_id="oracle-flashback-watermark",
            )
    logminer.assert_not_called()
    query.assert_not_called()
    watermark.assert_not_called()


@pytest.mark.parametrize("available", [True, False])
def test_oracle_logminer_watermark_never_changes_capture_route(available) -> None:
    from connectors.oracle_logminer import OracleLogMinerResumeTokenInvalid, encode_logminer_token
    from src.transfer.cdc_transfer import run_cdc_database_transfer
    from src.transfer.models import EndpointConfig

    source = EndpointConfig(kind="database", format="oracle", table="orders", schema="APP")
    destination = EndpointConfig(kind="database", format="sqlite", database="unused", table="dst")
    token = (
        '{"kind":"oracle-logminer","scn":"invalid"}'
        if available else encode_logminer_token(17, table="orders")
    )
    with (
        patch("src.transfer.cdc_transfer.OracleLogMinerCdc.is_available", return_value=available),
        patch("src.transfer.cdc_transfer.OracleFlashbackCdc") as flashback,
        patch("src.transfer.cdc_transfer.CdcEngine") as query,
        patch("src.transfer.cdc_transfer.get_watermark", return_value=token),
        patch("src.transfer.cdc_transfer.set_watermark") as watermark,
    ):
        error = OracleLogMinerResumeTokenInvalid if available else RuntimeError
        with pytest.raises(error):
            run_cdc_database_transfer(
                source, destination,
                mappings=[{"source": "id", "target": "id"}],
                schema={"id": "INTEGER"},
                stream_contracts=[
                    {"sync_mode": "cdc", "primary_key": "id", "cursor_field": "id"}
                ],
                job_id="oracle-logminer-watermark",
            )
    flashback.assert_not_called()
    query.assert_not_called()
    watermark.assert_not_called()


def test_oracle_accepts_wrapped_flashback_resume_token() -> None:
    token = encode_oracle_resume_token(
        17, table="orders", phase="snapshot", offset=4, snapshot_pinned=True
    )
    state = decode_oracle_resume_token(json.dumps(json.dumps(token)))
    assert (state["scn"], state["phase"], state["offset"], state["snapshot_pinned"]) == (
        17, "snapshot", 4, True
    )


def test_oracle_refuses_malformed_ack_without_changing_snapshot_position() -> None:
    from connectors.oracle_change_stream import OracleFlashbackResumeTokenInvalid

    token = encode_oracle_resume_token(
        17, table="orders", phase="snapshot", offset=4, last_pk="4", snapshot_pinned=True
    )
    reader = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id", resume_token=token
    )
    before = (reader.scn, reader.phase, reader.snapshot_offset, reader.snapshot_last_pk)
    with pytest.raises(OracleFlashbackResumeTokenInvalid):
        reader.ack('{"kind":"oracle-scn","scn":17,"phase":"snapshot",'
                   '"snapshot_pinned":true,"last_pk":{"id":10}}')
    assert (reader.scn, reader.phase, reader.snapshot_offset, reader.snapshot_last_pk) == before


@pytest.mark.parametrize(
    ("table", "schema", "primary_key"),
    [("customers", "APP", "id"), ("orders", "OTHER", "id"), ("orders", "APP", "other_id")],
)
def test_oracle_checkpoint_refuses_changed_source_identity(table, schema, primary_key) -> None:
    from connectors.oracle_change_stream import OracleFlashbackResumeTokenInvalid

    token = encode_oracle_resume_token(
        17, table="orders", schema="APP", primary_key="ID", phase="streaming"
    )
    with pytest.raises(OracleFlashbackResumeTokenInvalid, match="identity"):
        OracleFlashbackCdc(
            {"username": "APP"}, table=table, schema=schema,
            primary_key=primary_key, resume_token=token,
        )


def test_oracle_foreign_ack_does_not_change_position() -> None:
    from connectors.oracle_change_stream import OracleFlashbackResumeTokenInvalid

    reader = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id",
        resume_token=encode_oracle_resume_token(17, table="orders"),
    )
    token = encode_oracle_resume_token(
        99, table="orders", schema="APP", primary_key="OTHER_ID"
    )
    with pytest.raises(OracleFlashbackResumeTokenInvalid, match="identity"):
        reader.ack(token)
    assert (reader.scn, reader.phase) == (17, "streaming")


def test_oracle_legacy_named_checkpoint_refuses_a_different_table() -> None:
    from connectors.oracle_change_stream import OracleFlashbackResumeTokenInvalid

    token = encode_oracle_resume_token(17, table="customers")
    with pytest.raises(OracleFlashbackResumeTokenInvalid, match="identity"):
        OracleFlashbackCdc(
            {"username": "APP"}, table="orders", primary_key="id", resume_token=token
        )


def test_oracle_new_checkpoints_bind_source_identity() -> None:
    reader = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id",
        resume_token=encode_oracle_resume_token(17, table="orders"),
    )
    conn, cur = MagicMock(), MagicMock()
    conn.__enter__.return_value = conn
    conn.cursor.return_value.__enter__.return_value = cur
    cur.fetchone.return_value = (17,)
    with patch.object(reader, "_conn", return_value=conn), patch.object(reader, "_acquire_cdc_lease"):
        batch, = list(reader.poll())
    state = decode_oracle_resume_token(batch.resume_token)
    assert (state["table"], state["schema"], state["primary_key"]) == ("orders", "APP", "ID")


@pytest.mark.parametrize("mode", ["scan", "keyset", "offset"])
def test_oracle_snapshot_preserves_source_column_named_df_rn(mode) -> None:
    token = None
    if mode != "scan":
        token = encode_oracle_resume_token(
            100, table="orders", phase="snapshot", offset=1,
            last_pk="1" if mode == "keyset" else "", snapshot_pinned=True,
        )
    cdc = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id", resume_token=token,
    )
    conn, cur = MagicMock(), MagicMock()
    conn.__enter__.return_value = conn
    conn.cursor.return_value.__enter__.return_value = cur
    cur.fetchone.return_value = (100,)
    cur.description = [("ID",), ("DF_RN",)] + ([("DF_RN",)] if mode == "offset" else [])
    row = (2, "source-value") + ((2,) if mode == "offset" else ())
    cur.fetchmany.return_value = [row]
    cur.fetchall.return_value = [row]
    with patch.object(cdc, "_conn", return_value=conn), patch.object(cdc, "_acquire_cdc_lease"):
        batch = next(cdc.snapshot())
    assert batch.inserts[0]["DF_RN"] == "source-value"


def test_oracle_poll_preserves_source_columns_named_like_version_metadata() -> None:
    token = encode_oracle_resume_token(10, table="orders", phase="streaming")
    cdc = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id", resume_token=token,
    )
    conn, cur = MagicMock(), MagicMock()
    conn.__enter__.return_value = conn
    conn.cursor.return_value.__enter__.return_value = cur
    cur.fetchone.return_value = (20,)
    cur.description = [("ID",), ("DF_OP",), ("DF_SCN",), ("DF_OP",), ("DF_SCN",)]
    cur.fetchall.return_value = [(1, "source-op", "source-scn", "I", 12)]
    with patch.object(cdc, "_conn", return_value=conn), patch.object(cdc, "_acquire_cdc_lease"):
        batch, = list(cdc.poll())
    assert batch.inserts[0]["DF_OP"] == "source-op"
    assert batch.inserts[0]["DF_SCN"] == "source-scn"


@pytest.mark.parametrize(("description", "row"), [
    ([("ID",), ("DF_OP",)], (1, "I")),
    ([("ID",), ("DF_OP",), ("DF_SCN",)], (1, "I")),
])
def test_oracle_poll_refuses_invalid_version_row_shape(description, row) -> None:
    token = encode_oracle_resume_token(10, table="orders", phase="streaming")
    cdc = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id", resume_token=token,
    )
    conn, cur = MagicMock(), MagicMock()
    conn.__enter__.return_value = conn
    conn.cursor.return_value.__enter__.return_value = cur
    cur.fetchone.return_value = (20,)
    cur.description = description
    cur.fetchall.return_value = [row]
    with patch.object(cdc, "_conn", return_value=conn), patch.object(cdc, "_acquire_cdc_lease"):
        with pytest.raises(RuntimeError, match="version (metadata|row)"):
            list(cdc.poll())
    assert cdc.scn == 10


@pytest.mark.parametrize("primary_key", ["region,id", ["region", "id"], ("region", "id")])
def test_oracle_flashback_rejects_composite_identity_explicitly(primary_key) -> None:
    with pytest.raises(ValueError, match="Flashback.*composite primary key"):
        OracleFlashbackCdc(
            {"username": "APP"}, table="orders", primary_key=primary_key,
        )


@pytest.mark.parametrize("key", [None, ""])
def test_oracle_flashback_refuses_delete_without_key_without_advancing_scn(key) -> None:
    token = encode_oracle_resume_token(10, table="orders", phase="streaming")
    cdc = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id", resume_token=token,
    )
    conn, cur = MagicMock(), MagicMock()
    conn.__enter__.return_value = conn
    conn.cursor.return_value.__enter__.return_value = cur
    cur.fetchone.return_value = (20,)
    cur.description = [("ID",), ("DF_OP",), ("DF_SCN",)]
    cur.fetchall.return_value = [(1, "I", 12), (key, "D", 15)]
    with patch.object(cdc, "_conn", return_value=conn), patch.object(cdc, "_acquire_cdc_lease"):
        with pytest.raises(RuntimeError, match="D event.*primary key"):
            list(cdc.poll())
    assert cdc.scn == 10


def test_oracle_flashback_preserves_valid_delete_and_advances_scn() -> None:
    token = encode_oracle_resume_token(10, table="orders", phase="streaming")
    cdc = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id", resume_token=token,
    )
    conn, cur = MagicMock(), MagicMock()
    conn.__enter__.return_value = conn
    conn.cursor.return_value.__enter__.return_value = cur
    cur.fetchone.return_value = (20,)
    cur.description = [("ID",), ("DF_OP",), ("DF_SCN",)]
    cur.fetchall.return_value = [(0, "D", 15)]
    with patch.object(cdc, "_conn", return_value=conn), patch.object(cdc, "_acquire_cdc_lease"):
        batches = list(cdc.poll())
    assert batches[0].deletes == ["0"]
    assert decode_oracle_resume_token(batches[0].resume_token)["scn"] == 20


def test_oracle_flashback_replays_batch_until_acknowledged() -> None:
    from src.transfer.cdc_transfer import _drain_log_reader

    token = encode_oracle_resume_token(10, table="orders", phase="streaming")
    cdc = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id", resume_token=token,
    )
    conn, cur = MagicMock(), MagicMock()
    conn.__enter__.return_value = conn
    conn.cursor.return_value.__enter__.return_value = cur
    cur.fetchone.return_value = (20,)
    cur.description = [("ID",), ("DF_OP",), ("DF_SCN",)]
    cur.fetchall.return_value = [(1, "I", 12)]
    with patch.object(cdc, "_conn", return_value=conn), patch.object(cdc, "_acquire_cdc_lease"):
        with pytest.raises(OSError, match="destination failed"):
            _drain_log_reader(
                cdc, MagicMock(side_effect=OSError("destination failed")),
                max_idle=1, max_rounds=1, sleep_sec=0,
            )
        assert cdc.scn == 10
        replay, = list(cdc.poll())
        assert replay.inserts[0]["ID"] == "1"
        assert cdc.scn == 10
        cdc.ack(replay.resume_token)
        assert cdc.scn == 20
        idle, = list(cdc.poll())
        assert not idle.inserts


def test_oracle_flashback_drain_acknowledges_after_apply() -> None:
    from src.transfer.cdc_transfer import _drain_log_reader

    token = encode_oracle_resume_token(10, table="orders", phase="streaming")
    cdc = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id", resume_token=token,
    )
    conn, cur = MagicMock(), MagicMock()
    conn.__enter__.return_value = conn
    conn.cursor.return_value.__enter__.return_value = cur
    cur.fetchone.return_value = (20,)
    cur.description = [("ID",), ("DF_OP",), ("DF_SCN",)]
    cur.fetchall.return_value = [(1, "I", 12)]
    seen = []

    def apply(change):
        seen.append((cdc.scn, list(change.inserts)))
        cdc.ack(change.resume_token)
        return bool(change.inserts)

    with patch.object(cdc, "_conn", return_value=conn), patch.object(cdc, "_acquire_cdc_lease"):
        _drain_log_reader(cdc, apply, max_idle=1, max_rounds=2, sleep_sec=0)
    assert [scn for scn, _ in seen] == [10, 20]
    assert seen[0][1][0]["ID"] == "1"
    assert cdc.scn == 20


def test_oracle_flashback_excludes_pre_window_versions_before_limiting() -> None:
    token = encode_oracle_resume_token(10, table="orders", phase="streaming")
    cdc = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id", resume_token=token,
    )
    conn, cur = MagicMock(), MagicMock()
    conn.__enter__.return_value = conn
    conn.cursor.return_value.__enter__.return_value = cur
    cur.fetchone.return_value = (20,)
    cur.description = [("ID",), ("DF_OP",), ("DF_SCN",)]
    cur.fetchall.return_value = [(1, "I", 12)]
    with patch.object(cdc, "_conn", return_value=conn), patch.object(cdc, "_acquire_cdc_lease"):
        list(cdc.poll())
    sql = " ".join(str(cur.execute.call_args.args[0]).upper().split())
    assert "WHERE VERSIONS_STARTSCN IS NOT NULL OR VERSIONS_OPERATION IS NOT NULL" in sql
    assert sql.index("WHERE VERSIONS_STARTSCN IS NOT NULL") < sql.index("ROWNUM <= :LIM")


@pytest.mark.parametrize(("op", "scn"), [
    (None, 12), ("X", 12), ("", 12), ("U", None),
    ("U", 10), ("U", 21), ("U", "invalid"), ("U", 12.5), ("U", True),
    ("U", Decimal("12.5")), ("U", 12.0),
])
def test_oracle_flashback_refuses_invalid_version_metadata(op, scn) -> None:
    from src.transfer.cdc_transfer import _drain_log_reader

    token = encode_oracle_resume_token(10, table="orders", phase="streaming")
    cdc = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id", resume_token=token,
    )
    conn, cur = MagicMock(), MagicMock()
    conn.__enter__.return_value = conn
    conn.cursor.return_value.__enter__.return_value = cur
    cur.fetchone.return_value = (20,)
    cur.description = [("ID",), ("DF_OP",), ("DF_SCN",)]
    cur.fetchall.return_value = [(1, op, scn)]
    apply_one = MagicMock()
    with patch.object(cdc, "_conn", return_value=conn), patch.object(cdc, "_acquire_cdc_lease"):
        with pytest.raises(RuntimeError, match="version metadata"):
            _drain_log_reader(cdc, apply_one, max_idle=1, max_rounds=1, sleep_sec=0)
    apply_one.assert_not_called()
    assert cdc.scn == 10


@pytest.mark.parametrize("operations", [("D", "I"), ("I", "D"), ("I", "U"), ("U", "U")])
def test_oracle_flashback_refuses_multiple_versions_for_same_key(operations) -> None:
    from src.transfer.cdc_transfer import _drain_log_reader

    token = encode_oracle_resume_token(10, table="orders", phase="streaming")
    cdc = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id", resume_token=token,
    )
    conn, cur = MagicMock(), MagicMock()
    conn.__enter__.return_value = conn
    conn.cursor.return_value.__enter__.return_value = cur
    cur.fetchone.return_value = (20,)
    cur.description = [("ID",), ("VAL",), ("DF_OP",), ("DF_SCN",)]
    cur.fetchall.return_value = [(1, "old", operations[0], 12), (1, "new", operations[1], 15)]
    apply_one = MagicMock()
    with patch.object(cdc, "_conn", return_value=conn), patch.object(cdc, "_acquire_cdc_lease"):
        with pytest.raises(RuntimeError, match="multiple versions.*primary key"):
            _drain_log_reader(cdc, apply_one, max_idle=1, max_rounds=1, sleep_sec=0)
    apply_one.assert_not_called()
    assert cdc.scn == 10


@pytest.mark.parametrize("operation", ["I", "U"])
def test_oracle_flashback_refuses_unkeyed_write(operation) -> None:
    token = encode_oracle_resume_token(10, table="orders", phase="streaming")
    cdc = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id", resume_token=token,
    )
    conn, cur = MagicMock(), MagicMock()
    conn.__enter__.return_value = conn
    conn.cursor.return_value.__enter__.return_value = cur
    cur.fetchone.return_value = (20,)
    cur.description = [("ID",), ("DF_OP",), ("DF_SCN",)]
    cur.fetchall.return_value = [(None, operation, 12)]
    with patch.object(cdc, "_conn", return_value=conn), patch.object(cdc, "_acquire_cdc_lease"):
        with pytest.raises(RuntimeError, match="no usable primary key"):
            list(cdc.poll())
    assert cdc.scn == 10


def test_oracle_flashback_allows_mixed_events_for_distinct_exact_keys() -> None:
    token = encode_oracle_resume_token(10, table="orders", phase="streaming")
    cdc = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id", resume_token=token,
    )
    conn, cur = MagicMock(), MagicMock()
    conn.__enter__.return_value = conn
    conn.cursor.return_value.__enter__.return_value = cur
    cur.fetchone.return_value = (20,)
    cur.description = [("ID",), ("DF_OP",), ("DF_SCN",)]
    cur.fetchall.return_value = [("1", "D", 12), (" 1", "I", 13), ("2", "U", 14)]
    with patch.object(cdc, "_conn", return_value=conn), patch.object(cdc, "_acquire_cdc_lease"):
        batch, = list(cdc.poll())
    assert batch.deletes == ["1"]
    assert batch.inserts[0]["ID"] == " 1"
    assert batch.updates[0]["ID"] == "2"
    assert decode_oracle_resume_token(batch.resume_token)["scn"] == 20


@pytest.mark.parametrize("stage", ["head", "versions", "fetch"])
def test_oracle_flashback_poll_errors_are_not_treated_as_idle(stage) -> None:
    from src.transfer.cdc_transfer import _drain_log_reader

    token = encode_oracle_resume_token(10, table="orders", phase="streaming")
    cdc = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id", resume_token=token,
    )
    conn, cur = MagicMock(), MagicMock()
    conn.__enter__.return_value = conn
    conn.cursor.return_value.__enter__.return_value = cur
    cur.fetchone.return_value = (20,)
    failure = OSError("oracle read failed")
    if stage == "head":
        cur.execute.side_effect = failure
    elif stage == "versions":
        cur.execute.side_effect = [None, failure]
    else:
        cur.description = [("ID",), ("DF_OP",), ("DF_SCN",)]
        cur.fetchall.side_effect = failure
    apply_one = MagicMock()
    with patch.object(cdc, "_conn", return_value=conn), patch.object(cdc, "_acquire_cdc_lease"):
        with pytest.raises(OSError, match="oracle read failed"):
            _drain_log_reader(cdc, apply_one, max_idle=1, max_rounds=1, sleep_sec=0)
    apply_one.assert_not_called()
    assert cdc.scn == 10


@pytest.mark.parametrize("head", [
    None, (None,), (0,), (9,), (20.5,), (True,), ("bad",), (Decimal("20.5"),), (20.0,),
])
def test_oracle_flashback_refuses_missing_or_regressed_head(head) -> None:
    token = encode_oracle_resume_token(10, table="orders", phase="streaming")
    cdc = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id", resume_token=token,
    )
    conn, cur = MagicMock(), MagicMock()
    conn.__enter__.return_value = conn
    conn.cursor.return_value.__enter__.return_value = cur
    cur.fetchone.return_value = head
    with patch.object(cdc, "_conn", return_value=conn), patch.object(cdc, "_acquire_cdc_lease"):
        with pytest.raises(RuntimeError, match="current SCN"):
            list(cdc.poll())
    assert cur.execute.call_count == 1
    assert cdc.scn == 10


def test_oracle_flashback_unchanged_head_returns_idle_without_invalid_range() -> None:
    token = encode_oracle_resume_token(10, table="orders", phase="streaming")
    cdc = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id", resume_token=token,
    )
    conn, cur = MagicMock(), MagicMock()
    conn.__enter__.return_value = conn
    conn.cursor.return_value.__enter__.return_value = cur
    cur.fetchone.return_value = (10,)
    with patch.object(cdc, "_conn", return_value=conn), patch.object(cdc, "_acquire_cdc_lease"):
        batches = list(cdc.poll())
    assert cur.execute.call_count == 1
    assert len(batches) == 1
    assert not batches[0].inserts and not batches[0].updates and not batches[0].deletes
    assert decode_oracle_resume_token(batches[0].resume_token)["scn"] == 10


def test_oracle_flashback_accepts_integral_decimal_scn_values() -> None:
    token = encode_oracle_resume_token(10, table="orders", phase="streaming")
    cdc = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id", resume_token=token,
    )
    conn, cur = MagicMock(), MagicMock()
    conn.__enter__.return_value = conn
    conn.cursor.return_value.__enter__.return_value = cur
    cur.fetchone.return_value = (Decimal("20"),)
    cur.description = [("ID",), ("DF_OP",), ("DF_SCN",)]
    cur.fetchall.return_value = [(1, "I", Decimal("12"))]
    with patch.object(cdc, "_conn", return_value=conn), patch.object(cdc, "_acquire_cdc_lease"):
        batch, = list(cdc.poll())
    assert batch.inserts[0]["ID"] == "1"
    assert decode_oracle_resume_token(batch.resume_token)["scn"] == 20
    assert cdc.scn == 10


@pytest.mark.parametrize("head", [None, (None,), (0,)])
def test_oracle_flashback_snapshot_refuses_missing_handoff_scn(head) -> None:
    cdc = OracleFlashbackCdc({"username": "APP"}, table="orders", primary_key="id")
    conn, cur = MagicMock(), MagicMock()
    conn.__enter__.return_value = conn
    conn.cursor.return_value.__enter__.return_value = cur
    cur.fetchone.return_value = head
    with patch.object(cdc, "_conn", return_value=conn), patch.object(cdc, "_acquire_cdc_lease"):
        with pytest.raises(RuntimeError, match="current SCN"):
            list(cdc.snapshot())
    assert cur.execute.call_count == 1
    assert cdc.scn == 0
    assert cdc.phase == "initial"


def test_oracle_flashback_snapshot_resume_refuses_missing_original_scn() -> None:
    token = encode_oracle_resume_token(
        0, table="orders", phase="snapshot", offset=4, last_pk="4"
    )
    cdc = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id", resume_token=token,
    )
    conn, cur = MagicMock(), MagicMock()
    conn.__enter__.return_value = conn
    conn.cursor.return_value.__enter__.return_value = cur
    cur.fetchone.return_value = (20,)
    with patch.object(cdc, "_conn", return_value=conn), patch.object(cdc, "_acquire_cdc_lease"):
        with pytest.raises(RuntimeError, match="snapshot.*SCN"):
            list(cdc.snapshot())
    assert cur.execute.call_count == 0
    assert cdc.scn == 0


@pytest.mark.parametrize("mode", ["scan", "keyset", "offset"])
def test_oracle_flashback_snapshot_reads_at_handoff_scn(mode) -> None:
    token = None
    if mode != "scan":
        token = encode_oracle_resume_token(
            100, table="orders", phase="snapshot", offset=2,
            last_pk="2" if mode == "keyset" else "", snapshot_pinned=True,
        )
    cdc = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id", resume_token=token,
    )
    conn, cur = MagicMock(), MagicMock()
    conn.__enter__.return_value = conn
    conn.cursor.return_value.__enter__.return_value = cur
    cur.fetchone.return_value = (100,)
    cur.description = [("ID",)] + ([("DF_RN",)] if mode == "offset" else [])
    cur.fetchall.return_value = [(3, 3)] if mode == "offset" else [(3,)]
    with patch.object(cdc, "_conn", return_value=conn), patch.object(cdc, "_acquire_cdc_lease"):
        batches = list(cdc.snapshot())
    query = next(c for c in cur.execute.call_args_list if "ORDER BY" in str(c.args[0]))
    assert "AS OF SCN :SNAPSHOT_SCN" in str(query.args[0]).upper()
    assert query.args[1]["snapshot_scn"] == 100
    state = decode_oracle_resume_token(batches[0].resume_token)
    assert (state["snapshot_pinned"], state["schema"], state["primary_key"]) == (
        True, "APP", "ID"
    )


def test_oracle_flashback_rejects_legacy_unpinned_snapshot_resume() -> None:
    token = encode_oracle_resume_token(100, table="orders", phase="snapshot", last_pk="2")
    cdc = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id", resume_token=token,
    )
    with patch.object(cdc, "_conn") as conn, patch.object(cdc, "_acquire_cdc_lease"):
        with pytest.raises(RuntimeError, match="unpinned snapshot"):
            list(cdc.snapshot())
    conn.assert_not_called()


def test_oracle_pinned_snapshot_marker_survives_token_persistence() -> None:
    from services.cdc_resume_tokens import serialize_resume_token

    token = encode_oracle_resume_token(
        100, table="orders", phase="snapshot", offset=2, last_pk="2", snapshot_pinned=True
    )
    saved = serialize_resume_token(token)
    cdc = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id", resume_token=saved
    )
    assert cdc.snapshot_pinned is True
    assert (cdc.scn, cdc.phase, cdc.snapshot_offset, cdc.snapshot_last_pk) == (
        100, "snapshot", 2, "2"
    )


def test_oracle_flashback_snapshot_too_old_does_not_emit_streaming_handoff() -> None:
    cdc = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id", batch_size=1,
    )
    conn, cur = MagicMock(), MagicMock()
    conn.__enter__.return_value = conn
    conn.cursor.return_value.__enter__.return_value = cur
    cur.fetchone.return_value = (100,)
    cur.description = [("ID",)]
    cur.fetchmany.side_effect = [[(1,)], OSError("ORA-01555: snapshot too old")]
    with patch.object(cdc, "_conn", return_value=conn), patch.object(cdc, "_acquire_cdc_lease"):
        batches = cdc.snapshot()
        first = next(batches)
        assert decode_oracle_resume_token(first.resume_token)["snapshot_pinned"] is True
        with pytest.raises(OSError, match="ORA-01555"):
            next(batches)
    assert cdc.phase == "initial"
    assert cdc.scn == 0


def test_oracle_snapshot_handoff_remains_uncommitted_until_ack() -> None:
    token = encode_oracle_resume_token(
        100, table="orders", phase="snapshot", offset=1, last_pk="1", snapshot_pinned=True
    )
    cdc = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id", resume_token=token,
    )
    conn, cur = MagicMock(), MagicMock()
    conn.__enter__.return_value = conn
    conn.cursor.return_value.__enter__.return_value = cur
    cur.description = [("ID",)]
    cur.fetchall.return_value = []
    with patch.object(cdc, "_conn", return_value=conn), patch.object(cdc, "_acquire_cdc_lease"):
        handoff, = list(cdc.snapshot())
        state = decode_oracle_resume_token(handoff.resume_token)
        assert (state["phase"], state["schema"], state["primary_key"]) == (
            "streaming", "APP", "ID"
        )
        assert (cdc.phase, cdc.scn, cdc.snapshot_offset, cdc.snapshot_last_pk) == (
            "snapshot", 100, 1, "1"
        )
        replay, = list(cdc.poll())
        assert replay.resume_token == handoff.resume_token
        cdc.ack(replay.resume_token)
        assert (cdc.phase, cdc.scn, cdc.snapshot_offset, cdc.snapshot_last_pk) == (
            "streaming", 100, 0, ""
        )


def test_oracle_acknowledged_snapshot_page_preserves_resume_position() -> None:
    token = encode_oracle_resume_token(
        100, table="orders", phase="snapshot", offset=1, last_pk="1", snapshot_pinned=True
    )
    cdc = OracleFlashbackCdc(
        {"username": "APP"}, table="orders", primary_key="id", resume_token=token,
    )
    page = encode_oracle_resume_token(
        100, table="orders", phase="snapshot", offset=2, last_pk="2", snapshot_pinned=True
    )
    cdc.ack(page)
    assert (cdc.phase, cdc.scn, cdc.snapshot_offset, cdc.snapshot_last_pk, cdc.snapshot_pinned) == (
        "snapshot", 100, 2, "2", True
    )


def test_oracle_composite_flashback_refusal_never_falls_back_to_query() -> None:
    from connectors.oracle_change_stream import OracleFlashbackCompositeKeyUnsupported
    from src.transfer.cdc_transfer import run_cdc_database_transfer
    from src.transfer.models import EndpointConfig

    source = EndpointConfig(kind="database", format="oracle", table="orders", schema="APP")
    destination = EndpointConfig(kind="database", format="sqlite", database="unused", table="dst")

    class UnavailableLogMiner:
        def __init__(self, *_args, **_kwargs):
            pass

        def is_available(self):
            return False

    with (
        patch("src.transfer.cdc_transfer.OracleLogMinerCdc", UnavailableLogMiner),
        patch("src.transfer.cdc_transfer.CdcEngine") as query,
        patch("src.transfer.cdc_transfer.get_watermark", return_value=None),
        patch("src.transfer.cdc_transfer.set_watermark") as watermark,
    ):
        with pytest.raises(OracleFlashbackCompositeKeyUnsupported):
            run_cdc_database_transfer(
                source, destination,
                mappings=[
                    {"source": "region", "target": "region"},
                    {"source": "id", "target": "id"},
                ],
                schema={"region": "VARCHAR", "id": "INTEGER"},
                stream_contracts=[
                    {"sync_mode": "cdc", "primary_key": ["region", "id"], "cursor_field": "id"}
                ],
                job_id="oracle-composite",
            )
    query.assert_not_called()
    watermark.assert_not_called()


def test_cdc_transfer_sqlserver_branch_end_to_end() -> None:
    from src.transfer.cdc_transfer import run_cdc_database_transfer
    from src.transfer.models import EndpointConfig

    source = EndpointConfig(
        kind="database", format="sqlserver", database="app", table="orders", schema="dbo"
    )
    destination = EndpointConfig(
        kind="database", format="sqlite", database="/tmp/x.db", table="dst"
    )

    class FakeCt:
        def __init__(self, *a, **k):
            pass

        def is_available(self):
            return True

        def snapshot(self):
            yield ChangeBatch(
                inserts=[{"id": "1", "amount": "10"}],
                resume_token=encode_sqlserver_resume_token(1, table="orders", phase="snapshot", offset=1),
            )
            yield ChangeBatch(
                resume_token=encode_sqlserver_resume_token(1, table="orders", phase="streaming"),
            )

        def poll(self):
            yield ChangeBatch(
                updates=[{"id": "1", "amount": "11"}],
                deletes=["9"],
                resume_token=encode_sqlserver_resume_token(2, table="orders", phase="streaming"),
            )
            return
            yield  # pragma: no cover

        def ack(self, token=None):
            self.acked = token

        def lag_seconds(self):
            return 0.0

    mock_write = MagicMock(return_value=(1, "chk", {}))
    mock_delete = MagicMock(return_value=1)

    def _resolve_driver(fmt: str) -> str:
        key = (fmt or "").strip().lower().replace("-", "_")
        if key in {"mssql", "sql_server", "ms_sql", "sqlserver"}:
            return "sqlserver"
        if key in {"sqlite", "generic_sql", "postgresql", "mysql"}:
            return key
        return key or "generic_sql"

    class NativeCdcOff:
        """Native CDC is not enabled on this table (the CT branch is under test).

        Without this the real reader dialled SQL Server: unreachable (no server
        on this runner) is a lost connection and now fails the run (D427),
        instead of being taken for "native CDC is off".
        """

        def __init__(self, *a, **k):
            pass

        def is_available(self):
            return False

    with (
        patch("src.transfer.cdc_transfer.SqlServerNativeCdc", NativeCdcOff),
        patch("src.transfer.cdc_transfer.SqlServerChangeTrackingCdc", FakeCt),
        patch("connectors.sqlserver_change_stream.SqlServerChangeTrackingCdc", FakeCt),
        patch("src.transfer.cdc_transfer.resolve_driver_type", side_effect=_resolve_driver),
        patch("src.transfer.cdc_transfer._write_batch", mock_write),
        patch("src.transfer.cdc_transfer.delete_by_primary_keys", mock_delete),
        patch("src.transfer.cdc_transfer.get_watermark", return_value=None),
        patch("src.transfer.cdc_transfer.set_watermark"),
        patch.dict("os.environ", {"DATAFLOW_CDC_MAX_IDLE_POLLS": "1", "DATAFLOW_CDC_MAX_POLL_ROUNDS": "2"}),
    ):
        rows, ddl, summary, _ = run_cdc_database_transfer(
            source,
            destination,
            mappings=[{"source": "id", "target": "id"}, {"source": "amount", "target": "amount"}],
            schema={"id": "string", "amount": "string"},
            stream_contracts=[{"sync_mode": "cdc", "primary_key": "id", "cursor_field": "id"}],
            job_id="cdc-mssql",
        )

    assert rows >= 1
    assert summary["cdc"]["inserts"] >= 1
    assert summary["cdc"]["deletes"] >= 1
    assert any("change_tracking" in line for line in ddl)
    assert mock_delete.called
