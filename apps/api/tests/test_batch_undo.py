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


def _undo_occupied(path: str, *, evidence: bool, mode: str = "full_refresh_overwrite") -> tuple[str, dict]:
    from services.batch_undo import WRITE_ROLLED_BACK_KEY

    summary = {PRECOUNT_KEY: 12, "table": "orders"}
    if evidence:
        summary[WRITE_ROLLED_BACK_KEY] = True
    note = undo_failed_batch_if_dest_was_empty(
        destination=_endpoint(path), dest_summary=summary, sync_mode=mode,
    )
    return note, summary


def test_a_rolled_back_write_says_nothing_was_written(tmp_path):
    """The route marked its transaction rolled back, and the recount agrees."""
    from services.batch_undo import ROWS_COMMITTED_KEY

    path = str(tmp_path / "rolled.db")
    _seed(path, 12)
    note, summary = _undo_occupied(path, evidence=True)
    assert _count(path) == 12
    assert "Nothing was written" in note and "rolled" in note, note
    assert "12 row(s)" in note, note
    assert "left in place" not in note
    assert summary[ROWS_COMMITTED_KEY] == 0


def test_an_unchanged_count_alone_is_not_a_rollback(tmp_path):
    """An overwrite or upsert can replace or update rows and keep the count."""
    from services.batch_undo import ROWS_COMMITTED_KEY

    for mode in ("full_refresh_overwrite", "upsert"):
        path = str(tmp_path / f"same_count_{mode}.db")
        _seed(path, 12)
        note, summary = _undo_occupied(path, evidence=False, mode=mode)
        assert "Nothing was written" not in note and "rolled" not in note, (mode, note)
        assert "left in place" in note, (mode, note)
        assert ROWS_COMMITTED_KEY not in summary, (mode, summary)


def test_rollback_evidence_the_recount_contradicts_is_not_repeated(tmp_path):
    from services.batch_undo import ROWS_COMMITTED_KEY

    path = str(tmp_path / "grew.db")
    _seed(path, 15)  # held 12 before the run; three rows are there now
    note, summary = _undo_occupied(path, evidence=True)
    assert "Nothing was written" not in note, note
    assert "left in place" in note, note
    assert ROWS_COMMITTED_KEY not in summary, summary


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


def test_the_stream_undo_carries_the_route_rollback_evidence(tmp_path):
    """A failure marked rolled back by its route reaches the undo's recount."""
    from types import SimpleNamespace

    from services.job_status import mark_write_rolled_back
    from src.transfer.stream_write_ledger import _undo_failed_write

    def _run(path: str) -> SimpleNamespace:
        return SimpleNamespace(
            cfg=SimpleNamespace(
                destination=_endpoint(path), effective_sync="full_refresh_overwrite",
                job_id="j-rolled", dest_table="orders",
            ),
            tally=SimpleNamespace(dest_summary={PRECOUNT_KEY: 12, "table": "orders"}),
        )

    path = str(tmp_path / "stream_rolled.db")
    _seed(path, 12)
    marked = RuntimeError("new row violates check constraint")
    mark_write_rolled_back(marked)
    _undo_failed_write(_run(path), marked)
    assert "Nothing was written" in marked.failed_batch_undo_note
    assert marked.rows_committed_measured == 0

    unmarked = RuntimeError("new row violates check constraint")
    _undo_failed_write(_run(path), unmarked)
    assert "Nothing was written" not in str(getattr(unmarked, "failed_batch_undo_note", ""))
