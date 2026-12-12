"""Streaming DB→DB integration test: SQLite source → SQLite destination."""

from __future__ import annotations

import sqlite3
import sys
import tempfile
from pathlib import Path

import pytest

_API_ROOT = Path(__file__).resolve().parents[1]
if str(_API_ROOT) not in sys.path:
    sys.path.insert(0, str(_API_ROOT))
_SRC = _API_ROOT / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from services.checkpoint_service import CheckpointService  # noqa: E402
from src.transfer.models import EndpointConfig  # noqa: E402
from src.transfer.stream import stream_database_transfer  # noqa: E402


class _FakeMongo:
    def __init__(self):
        self.jobs: dict[str, dict] = {}

    def get_job(self, job_id: str) -> dict | None:
        return self.jobs.get(job_id)

    def update_job_status(self, job_id: str, status: str, **kwargs) -> bool:
        self.jobs.setdefault(job_id, {})
        self.jobs[job_id].update(kwargs)
        self.jobs[job_id]["status"] = status
        return True


def _make_source(rows: int, tmp_path: Path, *, text_booleans: bool = True) -> Path:
    """``text_booleans`` stores ``'true'``/``'false'`` text — cells a BOOLEAN
    carrier cannot hold verbatim, so the identity COPY must decline them to the
    row path. ``False`` stores 0/1, the carrier-fitting shape the COPY moves."""
    db = tmp_path / "src.db"
    conn = sqlite3.connect(db)
    conn.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, amount TEXT, active TEXT)")
    for i in range(rows):
        truthy = i % 2 == 0
        active: object = ("true" if truthy else "false") if text_booleans else int(truthy)
        conn.execute(
            "INSERT INTO orders VALUES (?, ?, ?)",
            (i + 1, f"{i * 1.5:.2f}", active),
        )
    conn.commit()
    conn.close()
    return db


def test_stream_sqlite_to_sqlite_basic():
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        src = _make_source(250, tmp_path, text_booleans=False)
        dst = tmp_path / "dst.db"

        source = EndpointConfig(
            kind="database", format="sqlite", database=str(src), table="orders"
        )
        destination = EndpointConfig(
            kind="database", format="sqlite", database=str(dst), table="orders_out"
        )
        mappings = [
            {"source": "id", "target": "id"},
            {"source": "amount", "target": "amount"},
            {"source": "active", "target": "active"},
        ]
        schema = {"id": "integer", "amount": "decimal", "active": "boolean"}

        fake_mongo = _FakeMongo()
        rows_written, _ddl, summary, columns = stream_database_transfer(
            source,
            destination,
            mappings,
            schema,
            job_id="000000000000000000000000",
            checkpoint_service=CheckpointService(fake_mongo),
        )

        assert rows_written == 250
        assert "id" in columns
        assert summary.get("load_method") == "attach_insert_select_sqlite"
        assert summary.get("checksum") == "dest_count:250"
        assert summary.get("proof_scope") == "dest_count_equals_source_snapshot_count"
        assert int(summary.get("rejected_rows") or 0) == 0

        conn = sqlite3.connect(dst)
        count = conn.execute("SELECT count(*) FROM orders_out").fetchone()[0]
        conn.close()
        assert count == 250


def test_stream_sqlite_dest_insert_runs_on_the_procedure_writer():
    """A destination INSERT is the write. COPY must not skip it."""
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        src = _make_source(3, tmp_path, text_booleans=False)
        dst = tmp_path / "dst.db"
        conn = sqlite3.connect(dst)
        conn.execute(
            "CREATE TABLE orders_out (id INTEGER PRIMARY KEY, amount TEXT, active TEXT)"
        )
        conn.commit()
        conn.close()

        source = EndpointConfig(
            kind="database", format="sqlite", database=str(src), table="orders"
        )
        destination = EndpointConfig(
            kind="database",
            format="sqlite",
            database=str(dst),
            table="orders_out",
            extra={
                "dest_write_mode": "query",
                "dest_query_sql": (
                    "INSERT INTO orders_out (id, amount, active) "
                    "VALUES (:id, :amount, :active)"
                ),
            },
        )
        mappings = [
            {"source": "id", "target": "id"},
            {"source": "amount", "target": "amount"},
            {"source": "active", "target": "active"},
        ]
        rows_written, ddl, summary, _columns = stream_database_transfer(
            source,
            destination,
            mappings,
            {"id": "integer", "amount": "text", "active": "text"},
            job_id="000000000000000000000000",
            checkpoint_service=CheckpointService(_FakeMongo()),
        )
        assert rows_written == 3
        assert summary.get("load_method") == "dest_procedure"
        assert summary.get("dest_write_mode") == "query"
        assert "not a table copy" in str(summary.get("copy_decline_reason") or "")
        assert any("Dest query row-apply" in line for line in ddl)
        conn = sqlite3.connect(dst)
        count = conn.execute("SELECT count(*) FROM orders_out").fetchone()[0]
        conn.close()
        assert count == 3


def test_stream_sqlite_text_booleans_decline_copy_and_land_as_0_1():
    """'true'/'false' text under a BOOLEAN carrier: the identity COPY must not
    move the bytes verbatim — it declines and the row path normalizes to 0/1."""
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        src = _make_source(250, tmp_path, text_booleans=True)
        dst = tmp_path / "dst.db"

        source = EndpointConfig(
            kind="database", format="sqlite", database=str(src), table="orders"
        )
        destination = EndpointConfig(
            kind="database", format="sqlite", database=str(dst), table="orders_out"
        )
        mappings = [
            {"source": "id", "target": "id"},
            {"source": "amount", "target": "amount"},
            {"source": "active", "target": "active"},
        ]
        schema = {"id": "integer", "amount": "decimal", "active": "boolean"}

        rows_written, _ddl, summary, _columns = stream_database_transfer(
            source,
            destination,
            mappings,
            schema,
            job_id="000000000000000000000000",
            checkpoint_service=CheckpointService(_FakeMongo()),
        )

        assert rows_written == 250
        assert summary.get("copy_fast_path") == "declined"
        assert "active" in str(summary.get("copy_decline_reason") or "")
        assert summary.get("load_method") != "attach_insert_select_sqlite"
        assert int(summary.get("rejected_rows") or 0) == 0

        conn = sqlite3.connect(dst)
        landed = conn.execute(
            "SELECT active, typeof(active), COUNT(*) FROM orders_out GROUP BY 1, 2 ORDER BY 1"
        ).fetchall()
        conn.close()
        assert landed == [(0, "integer", 125), (1, "integer", 125)]


@pytest.mark.parametrize("pending", [False, True])
@pytest.mark.parametrize("filtered", [False, True])
def test_stream_reports_recipe_as_reason_for_declining_copy(tmp_path, pending, filtered):
    from services.shape_apply import build_shape_runner

    src = _make_source(3, tmp_path, text_booleans=False)
    dst = tmp_path / "dst.db"
    steps = [{"op": "trim", "column": "amount"}]
    runner = build_shape_runner(
        {"steps": steps},
        source_columns=["id", "amount", "active"],
        typed_values=True,
    )
    rows_written, _ddl, summary, _columns = stream_database_transfer(
        EndpointConfig(kind="database", format="sqlite", database=str(src), table="orders"),
        EndpointConfig(kind="database", format="sqlite", database=str(dst), table="orders_out"),
        [{"source": c, "target": c} for c in ("id", "amount", "active")],
        {"id": "integer", "amount": "text", "active": "text"},
        job_id="000000000000000000000000",
        checkpoint_service=CheckpointService(_FakeMongo()),
        shape_runner=None if pending else runner,
        shape_steps=steps if pending else None,
        source_filter={"column": "id", "op": ">", "value": 1} if filtered else None,
    )
    assert rows_written == (2 if filtered else 3)
    assert summary.get("copy_fast_path") == "declined"
    assert "trim" in summary.get("copy_decline_reason", "")
    if filtered:
        assert any("source filter" in reason for reason in summary["copy_decline_reasons"])
        with sqlite3.connect(dst) as conn:
            assert conn.execute("SELECT id FROM orders_out ORDER BY id").fetchall() == [(2,), (3,)]


def test_stream_sqlite_multibatch_source_count_is_committed_offset(monkeypatch):
    """Multi-batch stream: Gate-8 source_row_count must be the full reader-side
    population (committed_offset), never the last batch's writer-stamped count."""
    import src.transfer.stream as stream_mod

    monkeypatch.setenv("DATAFLOW_SQLITE_SQLITE_COPY", "0")
    monkeypatch.setattr(stream_mod, "CHUNK_SIZE", 40)
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        src = _make_source(213, tmp_path)  # 213 rows / 40 => 6 batches
        dst = tmp_path / "dst.db"

        source = EndpointConfig(
            kind="database", format="sqlite", database=str(src), table="orders"
        )
        destination = EndpointConfig(
            kind="database", format="sqlite", database=str(dst), table="orders_out"
        )
        mappings = [
            {"source": "id", "target": "id"},
            {"source": "amount", "target": "amount"},
            {"source": "active", "target": "active"},
        ]
        schema = {"id": "integer", "amount": "decimal", "active": "boolean"}

        rows_written, _ddl, summary, _cols = stream_database_transfer(
            source,
            destination,
            mappings,
            schema,
            job_id="000000000000000000000001",
            checkpoint_service=CheckpointService(_FakeMongo()),
        )

        assert rows_written == 213
        assert summary.get("batches") and summary["batches"] >= 2
        assert summary.get("source_row_count") == 213
        assert summary.get("source_row_count_source") == "committed_offset"


def test_stream_sqlite_non_procedure_chunk_uses_batch_writer(monkeypatch, tmp_path):
    monkeypatch.setenv("DATAFLOW_SQLITE_SQLITE_COPY", "0")
    src = _make_source(2, tmp_path, text_booleans=False)
    dst = tmp_path / "dst.db"
    source = EndpointConfig(
        kind="database", format="sqlite", database=str(src), table="orders"
    )
    destination = EndpointConfig(
        kind="database", format="sqlite", database=str(dst), table="orders_out"
    )

    rows_written, _ddl, summary, _columns = stream_database_transfer(
        source,
        destination,
        [
            {"source": "id", "target": "id"},
            {"source": "amount", "target": "amount"},
            {"source": "active", "target": "active"},
        ],
        {"id": "integer", "amount": "decimal", "active": "boolean"},
        job_id="000000000000000000000002",
        checkpoint_service=CheckpointService(_FakeMongo()),
    )

    assert rows_written == 2
    assert summary.get("load_method") != "attach_insert_select_sqlite"
    conn = sqlite3.connect(dst)
    count = conn.execute("SELECT count(*) FROM orders_out").fetchone()[0]
    conn.close()
    assert count == 2


def test_stream_sqlite_to_sqlite_resume_from_checkpoint():
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        src = _make_source(500, tmp_path)
        dst = tmp_path / "dst.db"

        # Pre-populate the destination as if a previous run wrote the first 250 rows.
        conn = sqlite3.connect(dst)
        conn.execute(
            "CREATE TABLE orders_out (id INTEGER, amount TEXT, active TEXT)"
        )
        for i in range(1, 251):
            conn.execute(
                "INSERT INTO orders_out VALUES (?, ?, ?)",
                (i, f"{i * 1.5:.2f}", "true" if (i - 1) % 2 == 0 else "false"),
            )
        conn.commit()
        conn.close()

        source = EndpointConfig(
            kind="database", format="sqlite", database=str(src), table="orders"
        )
        destination = EndpointConfig(
            kind="database", format="sqlite", database=str(dst), table="orders_out"
        )
        mappings = [
            {"source": "id", "target": "id"},
            {"source": "amount", "target": "amount"},
            {"source": "active", "target": "active"},
        ]
        schema = {"id": "integer", "amount": "decimal", "active": "boolean"}

        fake_mongo = _FakeMongo()
        # Simulate a prior run that committed the first 250 rows.
        from services.checkpoint_service import Checkpoint

        checkpoint = Checkpoint(
            job_id="000000000000000000000000",
            chunk_index=1,
            offset=250,
            rows_processed=250,
        )

        # Resume is only safe with an idempotent write. Declaring the primary key
        # upgrades the resumed chunk to an upsert so re-processing cannot duplicate
        # rows — the engine enforces this (see test below for the guard).
        stream_contracts = [
            {"name": "orders", "primary_key": "id", "sync_mode": "full_refresh_overwrite"}
        ]

        rows_written, _ddl, _summary, _columns = stream_database_transfer(
            source,
            destination,
            mappings,
            schema,
            job_id="000000000000000000000000",
            checkpoint=checkpoint,
            checkpoint_service=CheckpointService(fake_mongo),
            stream_contracts=stream_contracts,
        )

        # The first 250 rows should be skipped, then the remaining 250 upserted.
        # rows_written is cumulative (250 already + 250 new = 500).
        assert rows_written == 500
        conn = sqlite3.connect(dst)
        count = conn.execute("SELECT count(*) FROM orders_out").fetchone()[0]
        # No duplicate ids after idempotent resume.
        distinct = conn.execute("SELECT count(DISTINCT id) FROM orders_out").fetchone()[0]
        conn.close()
        assert count == 500
        assert distinct == 500


def test_stream_resume_insert_without_primary_key_is_refused():
    """Resuming an insert-mode stream without a primary key would risk duplicate
    rows, so the engine must refuse it rather than corrupt the destination."""
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        src = _make_source(500, tmp_path)
        dst = tmp_path / "dst.db"

        source = EndpointConfig(
            kind="database", format="sqlite", database=str(src), table="orders"
        )
        destination = EndpointConfig(
            kind="database", format="sqlite", database=str(dst), table="orders_out"
        )
        mappings = [
            {"source": "id", "target": "id"},
            {"source": "amount", "target": "amount"},
            {"source": "active", "target": "active"},
        ]
        schema = {"id": "integer", "amount": "decimal", "active": "boolean"}

        from services.checkpoint_service import Checkpoint

        checkpoint = Checkpoint(
            job_id="000000000000000000000000",
            chunk_index=1,
            offset=250,
            rows_processed=250,
        )

        with pytest.raises(ValueError, match="without a primary key"):
            stream_database_transfer(
                source,
                destination,
                mappings,
                schema,
                job_id="000000000000000000000000",
                checkpoint=checkpoint,
                checkpoint_service=CheckpointService(_FakeMongo()),
            )


def test_stream_sqlite_includes_ddl_log_and_summary():
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        src = _make_source(5, tmp_path, text_booleans=False)
        dst = tmp_path / "dst.db"

        source = EndpointConfig(
            kind="database", format="sqlite", database=str(src), table="orders"
        )
        destination = EndpointConfig(
            kind="database", format="sqlite", database=str(dst), table="orders_out"
        )
        mappings = [
            {"source": "id", "target": "id"},
            {"source": "amount", "target": "amount"},
            {"source": "active", "target": "active"},
        ]
        schema = {"id": "integer", "amount": "decimal", "active": "boolean"}

        fake_mongo = _FakeMongo()
        rows_written, ddl_log, summary, _columns = stream_database_transfer(
            source,
            destination,
            mappings,
            schema,
            job_id="000000000000000000000000",
            checkpoint_service=CheckpointService(fake_mongo),
        )

        assert rows_written == 5
        assert any("COPY SQLite" in line for line in ddl_log)
        assert summary["type"] == "sqlite"
        assert summary["table"] == "orders_out"
        assert summary.get("load_method") == "attach_insert_select_sqlite"
        conn = sqlite3.connect(dst)
        count = conn.execute("SELECT count(*) FROM orders_out").fetchone()[0]
        conn.close()
        assert count == 5


def test_stream_hard_fails_when_checkpoint_save_rejected(monkeypatch):
    """Fail-closed: a rejected checkpoint write must abort the transfer job."""
    from services.checkpoint_service import CheckpointPersistenceError

    class _RejectingMongo(_FakeMongo):
        def update_job_status(self, job_id: str, status: str, **kwargs) -> bool:
            return False

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        src = _make_source(50, tmp_path)
        dst = tmp_path / "dst.db"

        source = EndpointConfig(
            kind="database", format="sqlite", database=str(src), table="orders"
        )
        destination = EndpointConfig(
            kind="database", format="sqlite", database=str(dst), table="orders_out"
        )
        mappings = [
            {"source": "id", "target": "id"},
            {"source": "amount", "target": "amount"},
            {"source": "active", "target": "active"},
        ]
        schema = {"id": "integer", "amount": "decimal", "active": "boolean"}

        monkeypatch.setenv("DATAFLOW_SQLITE_SQLITE_COPY", "0")
        with pytest.raises(CheckpointPersistenceError, match="refusing to continue"):
            stream_database_transfer(
                source,
                destination,
                mappings,
                schema,
                job_id="000000000000000000000001",
                checkpoint_service=CheckpointService(_RejectingMongo()),
            )
