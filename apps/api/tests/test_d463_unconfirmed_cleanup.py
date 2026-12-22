"""DW-D463: a failed cleanup must not claim a rollback it could not confirm.

QA round 91, PostgreSQL → MySQL incremental_append (QAR91-SD2): Gate-8 could
not read the destination, then the undo said the table this run created was
dropped and the watermark was rolled back to unset. The 30 rows stayed. The
next append wrote the source again (61 rows / 32 ids).

A destination that does not answer is not proof the drop happened (BR-40,
BR-20, BR-21, BR-03). The watermark stays, so the next append does not
re-read the full source on top of rows that may remain.
"""

from __future__ import annotations

import pytest

from services.batch_undo import undo_failed_batch_if_dest_was_empty
from services.dest_precount import PRECOUNT_KEY
from src.transfer.engine import _failed_run_records_transferred
from src.transfer.models import EndpointConfig


def _mysql() -> EndpointConfig:
    return EndpointConfig(
        kind="database",
        format="mysql",
        host="db.internal",
        port=3306,
        database="app",
        username="u",
        password="p",
        table="orders",
    )


def _pg() -> EndpointConfig:
    return EndpointConfig(
        kind="database",
        format="postgresql",
        host="pg.internal",
        port=5432,
        database="app",
        username="u",
        password="p",
        table="orders",
    )


def _summary() -> dict:
    return {
        PRECOUNT_KEY: 0,
        "dest_table_existed_before": False,
        "table": "orders",
        "rows_written": 30,
        "sync_mode": "incremental_append",
        "watermark_restore_point": {"cursor_key": "route-sd2", "watermark": None},
    }


def _unreachable(*_args, **_kwargs):
    raise OSError("Can't connect to MySQL server on 'db.internal' (timed out)")


@pytest.mark.parametrize("destination", [_mysql(), _pg()], ids=["mysql", "postgresql"])
@pytest.mark.parametrize("drop_result", ["raises", "false", "unreadable"])
def test_unreachable_created_table_does_not_claim_a_rollback(monkeypatch, destination, drop_result):
    """AC-1, AC-2, AC-4: PG→MySQL (and the PostgreSQL sink) after the write."""
    import services.batch_undo as bu

    cleared: list[str] = []

    def _clear_watermark(key):
        cleared.append(key)
        return {"cleared": True}

    monkeypatch.setattr("services.sync_cursor.clear_watermark", _clear_watermark)
    if drop_result == "raises":
        monkeypatch.setattr(bu, "_drop_run_created", _unreachable)
    elif drop_result == "false":
        monkeypatch.setattr(bu, "_drop_run_created", lambda *_a, **_k: False)
        monkeypatch.setattr(bu, "precount_table", _unreachable)
    else:
        monkeypatch.setattr(bu, "_drop_run_created", lambda *_a, **_k: False)
        monkeypatch.setattr(bu, "precount_table", lambda *_a, **_k: None)

    summary = _summary()
    note = undo_failed_batch_if_dest_was_empty(
        destination=destination,
        dest_summary=summary,
        sync_mode="incremental_append",
    )
    lowered = note.lower()
    assert "could not drop" in lowered
    assert "was dropped" not in lowered
    assert "byte-identical" not in lowered
    assert "30" in note
    assert "not rolled back" in lowered
    assert summary.get("partial_batch_removed") is not True
    assert summary["partial_batch_undo"] == "retained"
    assert summary["needs_reconciliation"] is True
    assert summary["cleanup_unconfirmed"] is True
    assert cleared == []
    assert _failed_run_records_transferred(summary, 30) == 30


def test_a_missing_object_error_is_still_a_confirmed_absence(monkeypatch):
    """Negative control: the driver saying the table is gone is not 'unreachable'."""
    import services.batch_undo as bu

    def _gone(*_a, **_k):
        raise RuntimeError("Table 'app.orders' doesn't exist")

    monkeypatch.setattr(bu, "_drop_run_created", _gone)
    summary = _summary()
    note = undo_failed_batch_if_dest_was_empty(
        destination=_mysql(),
        dest_summary=summary,
        sync_mode="incremental_append",
    )
    assert summary.get("partial_batch_removed") is True
    assert "byte-identical" in note.lower()
    assert summary.get("needs_reconciliation") is not True


def test_main_table_drop_rewinds_even_when_the_quarantine_drop_cannot_connect(monkeypatch):
    """Case (a): the data table is gone. A later DLQ timeout must not keep the cursor."""
    import services.batch_undo as bu

    cleared: list[str] = []

    def _drop(*args, **kwargs):
        table = args[2] if len(args) > 2 else kwargs.get("table")
        if str(table).endswith("_df_quarantine"):
            raise OSError("Can't connect to MySQL server on 'db.internal' (timed out)")
        return True

    monkeypatch.setattr(bu, "_drop_run_created", _drop)
    monkeypatch.setattr(bu, "precount_table", lambda *_a, **_k: 0)
    monkeypatch.setattr("services.sync_cursor.get_watermark", lambda _key: "100")
    monkeypatch.setattr(
        "services.sync_cursor.clear_watermark",
        lambda key: cleared.append(key) or {"cleared": True},
    )
    summary = _summary()
    note = undo_failed_batch_if_dest_was_empty(
        destination=_mysql(),
        dest_summary=summary,
        sync_mode="incremental_append",
    )
    assert summary.get("partial_batch_removed") is True
    assert "byte-identical" in note.lower()
    assert summary.get("cleanup_unconfirmed") is not True
    assert cleared, "the main table was dropped, so the cursor must rewind"


def test_object_store_delete_then_failed_listing_rewinds(monkeypatch):
    """Case (b): S3 deletes returned, then the follow-up listing failed."""
    calls = {"n": 0}

    def _list(*_a, **_k):
        calls["n"] += 1
        if calls["n"] == 1:
            return ["qa/out/orders.csv"]
        return None

    monkeypatch.setattr(
        "connectors.object_store_leftover._delete_object_key",
        lambda *_a, **_k: None,
    )
    monkeypatch.setattr("services.dest_precount.observed_object_export_keys", _list)
    cleared: list[str] = []
    monkeypatch.setattr("services.sync_cursor.get_watermark", lambda _key: "100")
    monkeypatch.setattr(
        "services.sync_cursor.clear_watermark",
        lambda key: cleared.append(key) or {"cleared": True},
    )
    summary = {
        PRECOUNT_KEY: 0,
        "table": "out/orders.csv",
        "rows_written": 30,
        "watermark_restore_point": {"cursor_key": "route-s3", "watermark": None},
    }
    note = undo_failed_batch_if_dest_was_empty(
        destination=EndpointConfig(
            kind="database",
            format="s3",
            database="bucket",
            schema="qa",
            table="out/orders.csv",
        ),
        dest_summary=summary,
        sync_mode="incremental_append",
    )
    assert summary.get("partial_batch_removed") is True
    assert "rolled back" in note.lower()
    assert "byte-identical" not in note.lower()
    assert cleared


def test_database_or_role_missing_is_not_a_confirmed_table_drop():
    from services.batch_undo import _missing_object_error

    class _Pg(Exception):
        pgcode = "42P01"

    class _Mysql(Exception):
        def __init__(self):
            super().__init__(1146, "Table 'app.orders' doesn't exist")

    assert _missing_object_error(RuntimeError("role \"app\" does not exist")) is False
    assert _missing_object_error(RuntimeError("role \"object_owner\" does not exist")) is False
    assert _missing_object_error(RuntimeError("database \"app\" does not exist")) is False
    assert _missing_object_error(RuntimeError("(1146, \"Table 'app.orders' doesn't exist\")")) is True
    assert _missing_object_error(_Mysql()) is True
    assert _missing_object_error(RuntimeError("error 11460 is unrelated")) is False
    assert _missing_object_error(_Pg("relation \"orders\" does not exist")) is True
    assert _missing_object_error(RuntimeError("Object 'DB.SCH.T' does not exist")) is True
    assert _missing_object_error(
        RuntimeError("Object 'DB.SCH.T' does not exist or not authorized")
    ) is False
    assert _missing_object_error(RuntimeError("Invalid object name 'dbo.orders'. (208)")) is True
    assert _missing_object_error(
        RuntimeError("Invalid object name 'dbo.orders'. Msg 208, Level 16")
    ) is True
    assert _missing_object_error(
        RuntimeError("Can't connect to MySQL server on '10.20.30.208' (timed out)")
    ) is False
    assert _missing_object_error(
        RuntimeError("Can't connect to MySQL server on 'db.internal' port 1146 (timed out)")
    ) is False
    assert _missing_object_error(
        RuntimeError("Can't connect to MySQL server on 'db-208.internal' (timed out)")
    ) is False
    assert _missing_object_error(RuntimeError("Lost connection after 208 ms")) is False


def test_a_timeout_that_mentions_208_does_not_claim_a_rollback(monkeypatch):
    """10.20.30.208 is an address, not SQL Server error 208."""
    import services.batch_undo as bu

    cleared: list[str] = []

    def _drop(*_a, **_k):
        raise OSError("Can't connect to MySQL server on '10.20.30.208' (timed out)")

    monkeypatch.setattr(bu, "_drop_run_created", _drop)
    monkeypatch.setattr(
        "services.sync_cursor.clear_watermark",
        lambda key: cleared.append(key) or {"cleared": True},
    )
    summary = _summary()
    note = undo_failed_batch_if_dest_was_empty(
        destination=_mysql(),
        dest_summary=summary,
        sync_mode="incremental_append",
    )
    lowered = note.lower()
    assert summary.get("partial_batch_removed") is not True
    assert "byte-identical" not in lowered
    assert "could not drop" in lowered
    assert cleared == []


def test_validate_shows_a_pending_reconciliation_as_a_blocker():
    from services.cleanup_reconciliation import CleanupReconciliationNeeded
    from services.preflight_cursor_gate import build_sync_contract_gate, resolve_read_scope
    from services.sync_cursor import IncrementalReadScope

    gate = build_sync_contract_gate(
        [{"name": "orders", "sync_mode": "incremental_append", "cursor_field": "id", "selected": True}],
        sync="incremental_append",
        validation="strict",
        dest="mysql",
        src="postgresql",
        kind="database",
        source_columns=["id"],
        pass_status="pass",
        block_status="block",
        read_scope=IncrementalReadScope(
            reconciliation_refusal=(
                "The previous run could not confirm cleanup of orders: "
                "the destination could not be read after the write."
            ),
        ),
    )
    assert gate["status"] == "block"
    assert "could not confirm cleanup" in gate["message"]

    def _raise(**_kwargs):
        raise CleanupReconciliationNeeded("pending reconciliation: count failed")

    import services.preflight_cursor_gate as gate_mod

    original = gate_mod.resolve_incremental_read_scope
    gate_mod.resolve_incremental_read_scope = _raise
    try:
        scope = resolve_read_scope(
            sync_mode="incremental_append",
            stream_contracts=[{"name": "orders", "sync_mode": "incremental_append",
                               "cursor_field": "id", "selected": True}],
            source_format="postgresql",
            source_config={"database": "app"},
            source_table="orders",
            destination_db_type="mysql",
            destination_config={"database": "app", "host": "db"},
            destination_table="orders",
        )
    finally:
        gate_mod.resolve_incremental_read_scope = original
    assert "count failed" in scope.reconciliation_refusal


def test_next_incremental_run_settles_the_marker_before_reading(tmp_path, monkeypatch):
    """Absent or empty rewinds; the expected count keeps the position; anything else refuses."""
    import services.sync_cursor as sync_cursor
    from services.cleanup_reconciliation import CleanupReconciliationNeeded
    from services.sync_cursor import resolve_incremental_read_scope

    monkeypatch.setattr(sync_cursor, "STORE_PATH", tmp_path / "cursors.json")
    monkeypatch.setattr(sync_cursor, "_mongo_cursors", lambda: None)
    destination = _mysql()
    contracts = [{
        "name": "orders",
        "selected": True,
        "sync_mode": "incremental_append",
        "cursor_field": "updated_at",
        "primary_key": "id",
    }]

    def _scope():
        return resolve_incremental_read_scope(
            sync_mode="incremental_append",
            stream_contracts=contracts,
            source_type="postgresql",
            source_database="app",
            source_object="orders",
            dest_type="mysql",
            dest_database="app",
            dest_object="orders",
            destination=destination,
        )

    key = _scope().cursor_key
    sync_cursor.set_watermark(
        key,
        "100",
        metadata={
            "cursor_column": "updated_at",
            "cleanup_reconciliation": {
                "restore_point": None,
                "rows_may_remain": 30,
                "table": "orders",
                "cause": "the destination could not be read after the write",
            },
        },
    )

    monkeypatch.setattr("services.dest_precount.precount_table", lambda *_a, **_k: 0)
    rewound = _scope()
    assert rewound.watermark in (None, "")
    assert sync_cursor.get_watermark(key) in (None, "")

    sync_cursor.set_watermark(
        key,
        "100",
        metadata={
            "cursor_column": "updated_at",
            "cleanup_reconciliation": {
                "restore_point": None,
                "rows_may_remain": 30,
                "table": "orders",
                "cause": "the destination could not be read after the write",
            },
        },
    )
    monkeypatch.setattr("services.dest_precount.precount_table", lambda *_a, **_k: 30)
    kept = _scope()
    assert kept.watermark == "100"
    _value, meta = sync_cursor.get_watermark_record(key)
    assert not meta.get("cleanup_reconciliation")

    sync_cursor.set_watermark(
        key,
        "100",
        metadata={
            "cursor_column": "updated_at",
            "cleanup_reconciliation": {
                "restore_point": None,
                "rows_may_remain": 30,
                "table": "orders",
                "cause": "the destination could not be read after the write",
            },
        },
    )
    monkeypatch.setattr("services.dest_precount.precount_table", lambda *_a, **_k: 12)
    with pytest.raises(CleanupReconciliationNeeded, match="could not be read"):
        _scope()


def test_unreachable_object_store_does_not_claim_the_file_was_removed(monkeypatch):
    """AC-5: a non-transactional sink (S3) whose listing cannot be read."""
    monkeypatch.setattr(
        "connectors.object_store_leftover._delete_object_key",
        lambda *_a, **_k: None,
    )
    monkeypatch.setattr(
        "services.dest_precount.observed_object_export_keys",
        lambda *_a, **_k: None,
    )
    summary = {
        PRECOUNT_KEY: 0,
        "table": "out/orders.csv",
        "rows_written": 30,
        "watermark_restore_point": {"cursor_key": "route-s3", "watermark": None},
    }
    note = undo_failed_batch_if_dest_was_empty(
        destination=EndpointConfig(
            kind="database",
            format="s3",
            database="bucket",
            schema="qa",
            table="out/orders.csv",
        ),
        dest_summary=summary,
        sync_mode="incremental_append",
    )
    lowered = note.lower()
    assert "could not drop" in lowered
    assert "removed" not in lowered
    assert "byte-identical" not in lowered
    assert summary.get("partial_batch_removed") is not True
    assert summary["needs_reconciliation"] is True
    assert "30" in note


def test_validate_does_not_rewind_a_pending_cleanup(tmp_path, monkeypatch):
    """Opening Validate must report the cursor, not clear it."""
    import services.sync_cursor as sync_cursor
    from services.preflight_cursor_gate import resolve_read_scope

    monkeypatch.setattr(sync_cursor, "STORE_PATH", tmp_path / "cursors.json")
    monkeypatch.setattr(sync_cursor, "_mongo_cursors", lambda: None)
    contracts = [{
        "name": "orders",
        "selected": True,
        "sync_mode": "incremental_append",
        "cursor_field": "updated_at",
        "primary_key": "id",
    }]
    kwargs = dict(
        sync_mode="incremental_append",
        stream_contracts=contracts,
        source_format="postgresql",
        source_config={"database": "app"},
        source_table="orders",
        destination_db_type="mysql",
        destination_config={"database": "app", "host": "db"},
        destination_table="orders",
    )
    key = resolve_read_scope(**kwargs).cursor_key
    sync_cursor.set_watermark(
        key,
        "100",
        metadata={
            "cursor_column": "updated_at",
            "cleanup_reconciliation": {
                "restore_point": None,
                "rows_may_remain": 30,
                "table": "orders",
                "cause": "the destination could not be read after the write",
            },
        },
    )
    monkeypatch.setattr("services.dest_precount.precount_table", lambda *_a, **_k: 0)
    scope = resolve_read_scope(**kwargs)
    assert scope.watermark == "100"
    assert sync_cursor.get_watermark(key) == "100"
    _value, meta = sync_cursor.get_watermark_record(key)
    assert meta.get("cleanup_reconciliation")
    assert scope.reconciliation_refusal == ""


def test_an_unknown_leftover_count_is_not_called_none(monkeypatch):
    from services.cleanup_reconciliation import CleanupReconciliationNeeded, settle_cleanup_marker

    monkeypatch.setattr(
        "services.cleanup_reconciliation._live_count",
        lambda *_a, **_k: (12, False, ""),
    )
    with pytest.raises(CleanupReconciliationNeeded) as caught:
        settle_cleanup_marker(
            "route-sd2",
            "100",
            {
                "cleanup_reconciliation": {
                    "restore_point": None,
                    "rows_may_remain": None,
                    "table": "orders",
                    "cause": "the destination could not be read after the write",
                }
            },
        )
    message = str(caught.value)
    assert "None would mean" not in message
    assert "does not know how many" in message
    assert "12" in message


def _assert_unconfirmed_cleanup(summary, note, cleared):
    from services.schedule_run_lifecycle import ledger_row_counts
    from services.sync_cursor import get_watermark_record

    lowered = note.lower()
    assert "byte-identical" not in lowered
    assert "dropped, so the destination" not in lowered
    assert "could not drop" in lowered
    assert summary.get("partial_batch_removed") is not True
    assert summary["needs_reconciliation"] is True
    assert summary["cleanup_unconfirmed"] is True
    assert summary["rows_may_remain"] == 30
    assert cleared == []
    _value, meta = get_watermark_record("route-sd2")
    marker = (meta or {}).get("cleanup_reconciliation") or {}
    assert marker.get("rows_may_remain") == 30
    counts = ledger_row_counts(
        {"rows_written": None},
        {"destination_summary": summary, "records_processed": 30},
    )
    assert counts["rows_written"] == 30


def test_a_drop_that_returns_while_rows_remain_is_not_called_byte_identical(
    monkeypatch, tmp_path
):
    """DROP returned, but the table still holds the rows. Do not claim a rollback."""
    import services.batch_undo as bu
    import services.sync_cursor as sync_cursor

    cleared: list[str] = []
    monkeypatch.setattr(sync_cursor, "STORE_PATH", tmp_path / "cursors.json")
    monkeypatch.setattr(sync_cursor, "_mongo_cursors", lambda: None)
    monkeypatch.setattr(bu, "_drop_run_created", lambda *_a, **_k: True)
    monkeypatch.setattr(bu, "precount_table", lambda *_a, **_k: 30)
    monkeypatch.setattr(bu, "_delete_all_rows", _unreachable)
    monkeypatch.setattr(
        "services.sync_cursor.clear_watermark",
        lambda key: cleared.append(key) or {"cleared": True},
    )
    summary = _summary()
    note = undo_failed_batch_if_dest_was_empty(
        destination=_mysql(),
        dest_summary=summary,
        sync_mode="incremental_append",
    )
    _assert_unconfirmed_cleanup(summary, note, cleared)


def test_a_delete_that_returns_false_still_requires_reconciliation(monkeypatch, tmp_path):
    import services.batch_undo as bu
    import services.sync_cursor as sync_cursor

    cleared: list[str] = []
    monkeypatch.setattr(sync_cursor, "STORE_PATH", tmp_path / "cursors.json")
    monkeypatch.setattr(sync_cursor, "_mongo_cursors", lambda: None)
    monkeypatch.setattr(bu, "_drop_run_created", lambda *_a, **_k: True)
    monkeypatch.setattr(bu, "precount_table", lambda *_a, **_k: 30)
    monkeypatch.setattr(bu, "_delete_all_rows", lambda *_a, **_k: False)
    monkeypatch.setattr(
        "services.sync_cursor.clear_watermark",
        lambda key: cleared.append(key) or {"cleared": True},
    )
    summary = _summary()
    note = undo_failed_batch_if_dest_was_empty(
        destination=_mysql(),
        dest_summary=summary,
        sync_mode="incremental_append",
    )
    _assert_unconfirmed_cleanup(summary, note, cleared)


def test_a_drop_that_returns_but_cannot_be_read_back_is_unconfirmed(monkeypatch):
    import services.batch_undo as bu

    cleared: list[str] = []
    monkeypatch.setattr(bu, "_drop_run_created", lambda *_a, **_k: True)
    monkeypatch.setattr(bu, "precount_table", _unreachable)
    monkeypatch.setattr(
        "services.sync_cursor.clear_watermark",
        lambda key: cleared.append(key) or {"cleared": True},
    )
    summary = _summary()
    note = undo_failed_batch_if_dest_was_empty(
        destination=_mysql(),
        dest_summary=summary,
        sync_mode="incremental_append",
    )
    lowered = note.lower()
    assert "could not drop" in lowered
    assert "could not drop the created table because the destination could not be read after the drop" in lowered
    assert "30" in note
    assert "byte-identical" not in lowered
    assert summary["needs_reconciliation"] is True
    assert cleared == []


def test_schedule_history_keeps_rows_written_when_cleanup_is_unconfirmed():
    from services.schedule_runner import _run_entry
    from services.schedule_run_lifecycle import run_view

    entry = _run_entry(
        "job-d463",
        "failed",
        0,
        __import__("datetime").datetime(2026, 12, 22, tzinfo=__import__("datetime").timezone.utc),
        {
            "status": "failed",
            "records_processed": 30,
            "row_accounting": {"rows_written": None, "rows_read": 30},
            "destination_summary": {
                "cleanup_unconfirmed": True,
                "needs_reconciliation": True,
                "rows_may_remain": 30,
                "rows_written": 30,
            },
        },
    )
    assert entry["rows_written"] == 30
    assert run_view(entry)["rows_written"] == 30


def test_unset_cursor_still_stores_the_cleanup_marker(tmp_path, monkeypatch):
    import services.sync_cursor as sync_cursor
    from services.cleanup_reconciliation import remember_unconfirmed_cleanup

    monkeypatch.setattr(sync_cursor, "STORE_PATH", tmp_path / "cursors.json")
    monkeypatch.setattr(sync_cursor, "_mongo_cursors", lambda: None)
    remember_unconfirmed_cleanup({
        "watermark_restore_point": {"cursor_key": "route-d463", "watermark": None},
        "rows_may_remain": 30,
        "table": "orders",
        "cleanup_unconfirmed_cause": "cleanup could not drop the created table",
    })
    _value, meta = sync_cursor.get_watermark_record("route-d463")
    marker = (meta or {}).get("cleanup_reconciliation") or {}
    assert marker.get("rows_may_remain") == 30
    assert marker.get("table") == "orders"
