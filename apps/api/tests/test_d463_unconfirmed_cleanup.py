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
    assert "could not be confirmed" in lowered
    assert "dropped" not in lowered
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
    assert "could not be confirmed" in lowered
    assert "removed" not in lowered
    assert "byte-identical" not in lowered
    assert summary.get("partial_batch_removed") is not True
    assert summary["needs_reconciliation"] is True
    assert "30" in note
