"""INTEG-1 — the proof re-read reads a filter column under the source's own name.

df5fc0ce6 made the verification re-read add the declared filter's columns by
exact name (a source may hold ``code`` and ``CODE`` as two columns). A filter
on ``REGION`` over a column spelled ``region`` then read ``REGION`` beside the
projected ``region``: the SQLite reader has no such key and hands back NULL on
every row, so ``REGION is_null`` kept rows the write had dropped. A single
stream upsert re-run failed "row id='1' is among the source rows this run
compared but not on the destination" over an exact destination; two streams
failed "Column-profile / verification ladder failed" on the first run.

The write's filter read ``region`` (exact, else the one case-insensitive
match). The re-read reads each filter column under ``source_filter_columns``
(D442 records it at the write, the same hunk as D442 r8); a run without that
record resolves it from the source catalog by the same rule.

Legs: SQLite -> SQLite (in process: one stream overwrite, one stream upsert
re-run, two streams) and live MariaDB -> SQLite. Each leg also pins what the
proof re-read kept.
"""

from __future__ import annotations

import sqlite3
import uuid

import pytest

from src.transfer.models import EndpointConfig, TransferRequest
from tests.test_multi_stream_append_reconcile import job_store  # noqa: F401

pytestmark = pytest.mark.timeout(900)

REGIONS = ["eu", None, "eu", None, "us", None]
KEEP = {
    "is_null": [2, 4, 6],
    "is_not_null": [1, 3, 5],
    "eq": [1, 3],
}


def _spec(op: str) -> dict:
    return {"column": "REGION", "op": op, **({"value": "eu"} if op == "eq" else {})}


def _maps() -> list[dict]:
    return [{"source": c, "target": c, "source_type": "INTEGER" if c == "id" else "TEXT",
             "target_type": "INTEGER" if c == "id" else "TEXT", "confidence": 1.0,
             "assignment_strategy": "identity_passthrough"} for c in ("id", "label", "region")]


def _request(source: EndpointConfig, dst, table: str, op: str, mode: str = "full_refresh_overwrite") -> TransferRequest:
    return TransferRequest(
        source=source,
        destination=EndpointConfig(kind="database", format="sqlite", database=str(dst), table=table),
        sync_mode=mode,
        stream_contracts=[{"name": source.table, "primary_key": ["id"], "selected": True, "mappings": _maps(),
                           "sync_mode": mode}],
        source_filter=_spec(op), validation_mode="strict",
    )


@pytest.fixture()
def rereads(monkeypatch):
    """``(columns, rows kept)`` for every filtered proof re-read of the run."""
    import src.transfer.proof_source_reader as psr

    seen: list[tuple[list[str], int]] = []
    orig = psr.filtered_source_reread

    def _spy(*args, **kwargs):
        out = orig(*args, **kwargs)
        seen.append((list(args[2] or []), len(out)))
        return out

    monkeypatch.setattr(psr, "filtered_source_reread", _spy)
    return seen


def _run(store, request):
    from src.transfer.engine import UniversalTransferEngine

    job_id = "i1" + uuid.uuid4().hex[:12]
    store.update_job_status(job_id, "pending", transfer_request={})
    return UniversalTransferEngine().execute_tracked(request, job_id)


def _ids(db, table: str) -> list[int]:
    conn = sqlite3.connect(str(db))
    try:
        return [r[0] for r in conn.execute(f'SELECT id FROM "{table}" ORDER BY id')]
    finally:
        conn.close()


def _sqlite_table(db, table: str) -> None:
    conn = sqlite3.connect(str(db))
    with conn:
        conn.execute(f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, label TEXT, region TEXT)")
        conn.executemany(f"INSERT INTO {table} VALUES (?,?,?)",
                         [(i, f"l{i}", r) for i, r in enumerate(REGIONS, start=1)])
    conn.close()


def _assert_proved(res, dst, table: str, op: str, rereads) -> None:
    assert res.success is True, res.error
    assert _ids(dst, table) == KEEP[op]
    assert rereads and all(n == len(KEEP[op]) for _, n in rereads), rereads


def _sqlite_source(src, table: str = "people") -> EndpointConfig:
    return EndpointConfig(kind="database", format="sqlite", database=str(src), table=table)


@pytest.mark.parametrize("op", sorted(KEEP))
def test_sqlite_filter_named_in_another_case_than_the_column_proves(tmp_path, job_store, rereads, op):  # noqa: F811
    src, dst = tmp_path / "s.sqlite", tmp_path / "d.sqlite"
    _sqlite_table(src, "people")
    _assert_proved(_run(job_store, _request(_sqlite_source(src), dst, "people", op)), dst, "people", op, rereads)


@pytest.mark.parametrize("op", sorted(KEEP))
def test_sqlite_upsert_rerun_with_a_filter_in_another_case_stays_green(tmp_path, job_store, rereads, op):  # noqa: F811
    """One stream, no D442: run 2 failed "row id='1' is among the source rows this
    run compared but not on the destination" on ``REGION is_null``."""
    src, dst = tmp_path / "s.sqlite", tmp_path / "d.sqlite"
    _sqlite_table(src, "people")
    for _ in range(2):
        res = _run(job_store, _request(_sqlite_source(src), dst, "people", op, mode="upsert"))
        assert res.success is True, res.error
    _assert_proved(res, dst, "people", op, rereads)


@pytest.mark.parametrize("op", sorted(KEEP))
def test_sqlite_two_streams_filter_named_in_another_case_prove(tmp_path, job_store, rereads, op):  # noqa: F811
    """D442's round-7 shape: ``orders`` false-failed "Column-profile / verification
    ladder failed" on ``REGION is_null``."""
    src, dst = tmp_path / "s.sqlite", tmp_path / "d.sqlite"
    _sqlite_table(src, "people")
    _sqlite_table(src, "orders")
    request = _request(_sqlite_source(src), dst, "people", op)
    request.stream_contracts.append({"name": "orders", "primary_key": ["id"], "selected": True, "mappings": _maps()})
    _assert_proved(_run(job_store, request), dst, "people", op, rereads)
    assert _ids(dst, "orders") == KEEP[op]


@pytest.mark.parametrize("op", sorted(KEEP))
def test_mariadb_upsert_rerun_with_a_filter_in_another_case_stays_green(tmp_path, job_store, rereads, op):  # noqa: F811
    from tests.c3_live_helpers import mysql_endpoint, mysql_sql
    from tests.helpers.live_env import mysql_up

    if not mysql_up():
        pytest.skip("live MariaDB not available")
    table = f"integ1_{uuid.uuid4().hex[:10]}"
    mysql_sql(f"CREATE TABLE `{table}` (id INT PRIMARY KEY, label VARCHAR(20), region VARCHAR(20))")
    try:
        for i, r in enumerate(REGIONS, start=1):
            mysql_sql(f"INSERT INTO `{table}` VALUES (%s,%s,%s)", (i, f"l{i}", r))
        dst = tmp_path / "d.sqlite"
        for _ in range(2):
            res = _run(job_store, _request(mysql_endpoint(table), dst, table, op, mode="upsert"))
            assert res.success is True, res.error
        _assert_proved(res, dst, table, op, rereads)
    finally:
        mysql_sql(f"DROP TABLE IF EXISTS `{table}`")


def test_the_reread_reads_the_recorded_or_catalog_spelling_and_twins_stay_apart():
    from src.transfer.proof_source_reader import filtered_source_reread

    spec = {"and": [{"column": "REGION", "op": "is_null"}, {"column": "CODE", "op": "eq", "value": "x"},
                    {"column": "Qty", "op": "is_not_null"}, {"column": "dup", "op": "is_null"}]}
    reads: list[list[str]] = []

    def _read(cols):
        reads.append(list(cols))
        return []

    # REGION is the projected region; CODE is its own column beside code; Qty is
    # the catalog's unprojected qty; dup folds onto two columns and stays as declared.
    catalog = ["id", "region", "code", "CODE", "qty", "Dup", "DUP"]
    filtered_source_reread({"source_filter": spec}, "sqlite", ["id", "region", "code"], _read,
                           catalog=lambda: catalog)
    assert reads[-1] == ["id", "region", "code", "CODE", "qty", "dup"]
    # A run that recorded what it read (D442) is never second-guessed.
    filtered_source_reread({"source_filter": spec, "source_filter_columns": {"REGION": "region"}}, "sqlite",
                           ["id", "region"], _read, catalog=lambda: catalog)
    assert reads[-1] == ["id", "region", "CODE", "Qty", "dup"]
    # No catalog (or one that cannot answer): exact names, as before.
    for cat in (None, lambda: 1 / 0):
        filtered_source_reread({"source_filter": spec}, "sqlite", ["id", "region"], _read, catalog=cat)
        assert reads[-1] == ["id", "region", "REGION", "CODE", "Qty", "dup"]
