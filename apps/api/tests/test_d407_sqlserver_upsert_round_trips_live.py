"""D407 live on SQL Server (CI cdc-sqlserver, pyodbc and pymssql legs).

QA (PG 40k rows -> SQL Server, upsert): a retry after a cancel crawled to
2,048 of 40,000 rows in 13 minutes ("waiting for the source") while the only
source session sat idle in transaction. Each upsert batch staged its rows into
``#df_mrg_*`` one ``execute`` per row: 1,024 round trips per batch. The stage
is now multi-row INSERTs of 2,099 // columns rows each, with the target's bind types.

Here: PG -> SQL Server upsert of 3,000 rows (with a ``timestamptz`` whose
instant must survive the stage), then an upsert that changes every row. Every
batch's stage takes ceil(rows / (2,099 // 4)) statements (two for a full\nbatch), never one per row, and the destination is exact.
The driver model: ``test_d407_sqlserver_stage_round_trips.py``.
"""

from __future__ import annotations

import os
import uuid
from pathlib import Path

import pytest

os.environ.setdefault("DATAFLOW_JOB_STORE", "memory")
os.environ.setdefault("DATAFLOW_DISABLE_OBJECT_STORE", "1")

import src.transfer.engine as engine_mod  # noqa: E402
from tests.test_d335_boundary_sqlserver_live import _cfg, _drop, _endpoint, _ready  # noqa: E402

pytestmark = [
    pytest.mark.timeout(900),
    pytest.mark.skipif(
        not _ready(),
        reason="SQL Server not reachable (set DATAFLOW_SQLSERVER_* / DATAFLOW_TEST_MSSQL_PASSWORD)",
    ),
]

ROWS = 3000
_INSTANT_UTC = "2021-03-13T20:29:29.123456+00:00"


@pytest.fixture()
def store(tmp_path: Path, monkeypatch):
    from tests.test_property2_golden_path_never_blocked import _FakeMongo

    import services.sync_cursor as sc
    import src.transfer.stream as stream_mod

    fake = _FakeMongo()
    monkeypatch.setattr(engine_mod, "get_mongodb_service", lambda: fake)
    monkeypatch.setattr(sc, "STORE_PATH", tmp_path / "sync_cursors.json")
    monkeypatch.setattr(sc, "_mongo_cursors", lambda: None)
    monkeypatch.setattr(stream_mod, "CHUNK_SIZE", 1024)
    return fake


def _statements():
    """Every statement sent to SQL Server while the block runs."""
    import sqlalchemy as sa

    seen: list[str] = []

    def _note(conn, _cursor, statement, _params, _context, _executemany):
        if conn.dialect.name == "mssql":
            seen.append(str(statement))

    sa.event.listen(sa.engine.Engine, "before_cursor_execute", _note)
    return seen, lambda: sa.event.remove(sa.engine.Engine, "before_cursor_execute", _note)


def _upsert(store, src_t: str, dst_t: str):
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import TransferRequest
    from tests.c3_live_helpers import pg_endpoint

    request = TransferRequest(
        source=pg_endpoint(src_t), destination=_endpoint(dst_t), sync_mode="upsert",
        validation_mode="balanced",
        source_filter={"column": "id", "op": "gt", "value": 0},
        skip_preflight=True,
    )
    job_id = "d407l" + uuid.uuid4().hex[:12]
    store.update_job_status(job_id, "pending", transfer_request={})
    return UniversalTransferEngine().execute_tracked(request, job_id)


def test_live_pg_to_sqlserver_upsert_stages_each_batch_in_a_few_statements(store):
    from tests.c3_live_helpers import pg_sql, sqlalchemy_sql

    tag = uuid.uuid4().hex[:8]
    src_t, dst_t = f"d407s_{tag}", f"d407d_{tag}"
    pg_sql(f"CREATE TABLE {src_t} (id INT PRIMARY KEY, name VARCHAR(40), qty BIGINT, seen_at TIMESTAMPTZ)")
    pg_sql(
        f"INSERT INTO {src_t} SELECT g, 'n' || g, g, TIMESTAMPTZ '{_INSTANT_UTC}' "  # nosec B608
        f"FROM generate_series(1, {ROWS}) g"
    )
    seen, stop = _statements()
    try:
        for run in (1, 2):
            if run == 2:
                pg_sql(f"UPDATE {src_t} SET qty = qty * 2, name = name || 'x'")  # nosec B608
            seen.clear()
            result = _upsert(store, src_t, dst_t)
            assert result.success, result.error
            merges = [s for s in seen if s.lstrip().upper().startswith("MERGE ")]
            stage = [s for s in seen if s.lstrip().upper().startswith(("INSERT INTO [#DF_MRG_", "INSERT INTO #DF_MRG_"))]
            assert merges, "the upsert never reached the SQL Server MERGE"
            # One batch of up to 1,024 rows of 4 columns is at most two
            # multi-row INSERTs (2,099 // 4 = 524 rows each), never one per row.
            assert len(stage) <= 2 * len(merges), (len(stage), len(merges))
            total, qty = sqlalchemy_sql(
                _cfg(), f"SELECT COUNT(*), SUM(CAST(qty AS BIGINT)) FROM dbo.{dst_t}", fetch=True,  # nosec B608
            )[0]
            want = ROWS * (ROWS + 1) // 2 * (2 if run == 2 else 1)
            assert (int(total), int(qty)) == (ROWS, want), (run, total, qty)
            moved = sqlalchemy_sql(
                _cfg(),
                f"SELECT COUNT(*) FROM dbo.{dst_t} WHERE seen_at IS NULL OR DATEDIFF_BIG(MICROSECOND, "  # nosec B608
                f"CAST('{_INSTANT_UTC}' AS DATETIMEOFFSET(7)), seen_at) <> 0",
                fetch=True,
            )[0][0]
            assert int(moved) == 0, f"{moved} rows changed instant in the stage"
            names = sqlalchemy_sql(
                _cfg(), f"SELECT COUNT(*) FROM dbo.{dst_t} WHERE name LIKE '%x'", fetch=True,  # nosec B608
            )[0][0]
            assert int(names) == (ROWS if run == 2 else 0), (run, names)
    finally:
        stop()
        _drop(dst_t)
        pg_sql(f"DROP TABLE IF EXISTS {src_t}")
