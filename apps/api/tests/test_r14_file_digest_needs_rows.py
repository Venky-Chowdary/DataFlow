"""Round 14 item 4 follow-up: an identical file is a no-op only where its rows still are.

Recording the digest after every verified load made the file ledger's
"already loaded" no-op fire wherever the digest matched. The route key names
the destination engine, database and table, not a SQLite file's path, and
the ledger outlives the table. So the same file loaded into a fresh SQLite
file, or into a table that was dropped or emptied since, was declared
"nothing written" and left the destination empty. An identical file is now
a no-op only when the destination table existed before the run and held
rows. Otherwise the file is loaded.
"""

from __future__ import annotations

import sqlite3
import uuid

import pytest

ROWS = b"id,name\n1,a\n2,b\n"


@pytest.fixture(autouse=True)
def _isolated(tmp_path, monkeypatch):
    from tests.r4_route_harness import isolate

    isolate(tmp_path, monkeypatch)


def _load(db, mode="upsert"):
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest

    req = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"), source_filename="same14.csv", source_content=ROWS,
        destination=EndpointConfig(kind="database", format="sqlite", connection_string=str(db), table="same14"),
        sync_mode=mode, validation_mode="strict", skip_preflight=True,
        mappings=[{"source": c, "target": c, "approved": True, "confidence": 0.99} for c in ("id", "name")],
        stream_contracts=[{"name": "same14", "primary_key": ["id"], "sync_mode": mode, "selected": True}],
    )
    return UniversalTransferEngine().execute_tracked(req, "r14n" + uuid.uuid4().hex[:12])


def _count(db) -> int | None:
    conn = sqlite3.connect(str(db))
    try:
        return conn.execute("SELECT count(*) FROM same14").fetchone()[0]
    except sqlite3.OperationalError:
        return None
    finally:
        conn.close()


def _sql(db, statement):
    conn = sqlite3.connect(str(db))
    try:
        conn.execute(statement)
        conn.commit()
    finally:
        conn.close()


@pytest.mark.parametrize("mode", ["upsert", "full_refresh_append"])
def test_an_identical_file_loads_into_a_table_that_does_not_hold_it(tmp_path, mode):
    first, second = tmp_path / "first.db", tmp_path / "second.db"
    r1 = _load(first, mode)
    assert r1.success and _count(first) == 2, r1.error

    r2 = _load(second, mode)  # a fresh SQLite file: same route key, no table
    assert r2.success and _count(second) == 2, r2.error
    assert not (r2.destination_summary or {}).get("file_already_loaded")

    if mode == "upsert":  # an append refuses a dropped or emptied table (append continuity)
        _sql(first, "DROP TABLE same14")
        r3 = _load(first, mode)  # the table was dropped since
        assert r3.success and _count(first) == 2, r3.error

        _sql(first, "DELETE FROM same14")
        r4 = _load(first, mode)  # the table was emptied since
        assert r4.success and _count(first) == 2, r4.error

    r5 = _load(first, mode)  # the rows are there: the identical file is a measured no-op
    assert r5.success, r5.error
    assert (r5.destination_summary or {}).get("file_already_loaded") is True
    assert _count(first) == 2
