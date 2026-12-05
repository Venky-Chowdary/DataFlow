"""A failed checksum must not leave a partial batch in a table this run found empty."""

from __future__ import annotations

import sqlite3

from services.batch_undo import undo_failed_batch_if_dest_was_empty
from services.dest_precount import PRECOUNT_KEY
from src.transfer.models import EndpointConfig


def _endpoint(path: str, table: str = "orders") -> EndpointConfig:
    return EndpointConfig(
        kind="database",
        format="sqlite",
        database=path,
        table=table,
    )


def _seed(path: str, rows: int) -> None:
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, name TEXT)")
    conn.executemany(
        "INSERT INTO orders (id, name) VALUES (?, ?)",
        [(i, f"n{i}") for i in range(1, rows + 1)],
    )
    conn.commit()
    conn.close()


def _count(path: str) -> int:
    conn = sqlite3.connect(path)
    n = conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
    conn.close()
    return int(n)


def test_empty_destination_loses_the_partial_batch(tmp_path):
    path = str(tmp_path / "empty.db")
    _seed(path, 40)
    summary = {PRECOUNT_KEY: 0, "table": "orders", "sync_mode": "full_refresh_append"}
    note = undo_failed_batch_if_dest_was_empty(
        destination=_endpoint(path),
        dest_summary=summary,
        sync_mode="full_refresh_append",
    )
    assert _count(path) == 0
    assert summary["partial_batch_removed"] is True
    assert "removed" in note
    again = undo_failed_batch_if_dest_was_empty(
        destination=_endpoint(path),
        dest_summary=summary,
        sync_mode="full_refresh_append",
    )
    assert again == note


def test_an_unchanged_count_alone_is_not_a_rollback(tmp_path):
    """An overwrite or upsert can replace or update rows and keep the count."""
    from services.batch_undo import ROWS_COMMITTED_KEY

    for mode in ("full_refresh_overwrite", "upsert"):
        path = str(tmp_path / f"same_count_{mode}.db")
        _seed(path, 12)
        summary = {PRECOUNT_KEY: 12, "table": "orders"}
        note = undo_failed_batch_if_dest_was_empty(
            destination=_endpoint(path), dest_summary=summary, sync_mode=mode,
        )
        assert "Nothing was written" not in note and "rolled" not in note, (mode, note)
        assert "left in place" in note, (mode, note)
        assert ROWS_COMMITTED_KEY not in summary, (mode, summary)


def test_occupied_destination_is_not_cleared(tmp_path):
    path = str(tmp_path / "occupied.db")
    _seed(path, 40)
    summary = {PRECOUNT_KEY: 10, "table": "orders"}
    note = undo_failed_batch_if_dest_was_empty(
        destination=_endpoint(path),
        dest_summary=summary,
        sync_mode="incremental_append",
    )
    assert _count(path) == 40
    assert summary["partial_batch_undo"] == "retained"
    assert "already held 10" in note


def test_cdc_is_not_rolled_back_as_a_batch(tmp_path):
    path = str(tmp_path / "cdc.db")
    _seed(path, 40)
    summary = {PRECOUNT_KEY: 0, "table": "orders", "sync_mode": "cdc"}
    undo_failed_batch_if_dest_was_empty(
        destination=_endpoint(path),
        dest_summary=summary,
        sync_mode="cdc",
    )
    assert _count(path) == 40
    assert summary["partial_batch_undo"] == "retained"


def test_unmeasured_precount_does_not_delete(tmp_path):
    path = str(tmp_path / "unknown.db")
    _seed(path, 40)
    summary = {"table": "orders"}
    undo_failed_batch_if_dest_was_empty(
        destination=_endpoint(path),
        dest_summary=summary,
        sync_mode="full_refresh_append",
    )
    assert _count(path) == 40
    assert "not measured" in summary["partial_batch_undo_note"]


def test_the_stream_undo_claims_no_rollback_and_keeps_no_flag(tmp_path):
    """No route marks a row-path write rolled back, and the COPY failure never
    reaches this undo: a "Nothing was written" note here would be a claim no
    real run measures, and a flag left on the summary could reach a second
    undo (review LOW-2)."""
    from types import SimpleNamespace

    from services.job_status import mark_write_rolled_back
    from src.transfer.stream_write_ledger import _undo_failed_write

    path = str(tmp_path / "stream_marked.db")
    _seed(path, 12)
    summary = {PRECOUNT_KEY: 12, "table": "orders"}
    run = SimpleNamespace(
        cfg=SimpleNamespace(
            destination=_endpoint(path), effective_sync="full_refresh_overwrite",
            job_id="j-marked", dest_table="orders",
        ),
        tally=SimpleNamespace(dest_summary=summary),
    )
    marked = RuntimeError("new row violates check constraint")
    mark_write_rolled_back(marked)
    _undo_failed_write(run, marked)
    assert "Nothing was written" not in str(getattr(marked, "failed_batch_undo_note", ""))
    assert "write_rolled_back" not in summary, summary
    assert _count(path) == 12
