"""A primary-key UPDATE must retire the old key (Debezium: delete + create).

Live PG CDC applied only the after-image of ``UPDATE t SET id=30 WHERE id=3``,
so the destination kept both 3 and 30 and reconcile still passed.
"""

from __future__ import annotations

from services.cdc_multi_table import MultiTableTransactionBuffer
from services.cdc_snapshot_window import _retired_key_events
from services.cdc_transaction_buffer import TransactionBuffer


def test_single_table_buffer_deletes_old_key_on_key_change() -> None:
    buf = TransactionBuffer()
    buf.begin("x1")
    buf.update({"id": "30", "name": "c"}, pk="30", old_pk="3")
    batch = buf.commit(lsn="0/1")
    assert batch is not None
    assert batch.deletes == ["3"]
    assert [r["id"] for r in batch.updates] == ["30"]


def test_single_table_buffer_same_key_update_has_no_delete() -> None:
    buf = TransactionBuffer()
    buf.begin("x1")
    buf.update({"id": "2", "name": "B"}, pk="2", old_pk="2")
    batch = buf.commit(lsn="0/1")
    assert batch is not None and batch.deletes == []


def test_multi_table_buffer_deletes_old_key_on_key_change() -> None:
    buf = MultiTableTransactionBuffer()
    buf.begin("x1")
    buf.update("t", {"id": "30", "name": "c"}, pk="30", old_pk="3")
    batches = buf.commit(lsn="0/1")
    deletes = [d for b in batches for d in b.deletes]
    assert deletes == ["3"]


def test_transaction_buffer_preserves_whitespace_and_reserved_looking_keys() -> None:
    buf = TransactionBuffer()
    buf.begin("x1")
    buf.insert({"id": " x "}, pk=" x ")
    buf.insert({"id": "x"}, pk="x")
    buf.delete("__row_123")
    batch = buf.commit(lsn="0/1")
    assert batch is not None
    assert [row["id"] for row in batch.inserts] == [" x ", "x"]
    assert batch.deletes == ["__row_123"]


def test_multi_table_buffer_preserves_exact_delete_keys() -> None:
    buf = MultiTableTransactionBuffer()
    buf.begin("x1")
    buf.delete("t", " x ")
    buf.delete("t", "x")
    buf.delete("t", "__row_123")
    batches = buf.commit(lsn="0/1")
    assert [key for batch in batches for key in batch.deletes] == [
        " x ", "x", "__row_123",
    ]


def test_buffered_delete_keeps_exact_identity_at_sqlite_destination(tmp_path) -> None:
    import sqlite3
    from contextlib import closing

    from connectors.table_manager import delete_by_primary_keys

    database = tmp_path / "keys.db"
    with closing(sqlite3.connect(database)) as conn:
        conn.execute("CREATE TABLE docs (id TEXT PRIMARY KEY)")
        conn.executemany("INSERT INTO docs VALUES (?)", [(" x ",), ("x",), ("__row_123",)])
        conn.commit()
    buf = TransactionBuffer()
    buf.begin("x1")
    buf.delete(" x ")
    buf.delete("__row_123")
    batch = buf.commit(lsn="0/1")
    assert batch is not None
    assert delete_by_primary_keys("sqlite", {"database": str(database)}, "docs", "id", batch.deletes) == 2
    with closing(sqlite3.connect(database)) as conn:
        assert conn.execute("SELECT id FROM docs").fetchall() == [("x",)]


def test_window_events_retire_composite_old_key() -> None:
    events = _retired_key_events("us\x1f3", "us\x1f30", ["region", "id"])
    assert events == [{"op": "d", "pk": "us\x1f3", "row": {"region": "us", "id": "3"}}]
    assert _retired_key_events("us\x1f3", "us\x1f3", ["region", "id"]) == []
    assert _retired_key_events("", "us\x1f3", ["region", "id"]) == []


def test_oracle_redo_key_change_retires_old_key() -> None:
    from connectors.oracle_logminer import classify_sql_redo, pop_retired_key

    _kind, row = classify_sql_redo(
        'update "DATAFLOW"."T" set "ID" = \'30\' where "ID" = \'3\' and "NAME" = \'c\'',
        op="update",
    )
    assert pop_retired_key(row, "id") == "3"
    assert row == {"ID": "30", "NAME": "c"}


def test_oracle_redo_composite_key_change_and_same_key_update() -> None:
    from connectors.oracle_logminer import classify_sql_redo, pop_retired_key, redo_key

    _kind, row = classify_sql_redo(
        'update "T" set "ID" = \'30\' where "REGION" = \'us\' and "ID" = \'3\'',
        op="update",
    )
    assert redo_key(row, "REGION,ID") == "us\x1f30"
    assert pop_retired_key(row, "REGION,ID") == "us\x1f3"
    _kind, same = classify_sql_redo(
        'update "T" set "NAME" = \'B\' where "REGION" = \'eu\' and "ID" = \'2\'',
        op="update",
    )
    assert pop_retired_key(same, "REGION,ID") is None
