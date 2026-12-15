"""DW-D451: a document source must land every page, not only the first chunk.

Qdrant, DynamoDB and Redis page with a continuation token and ignore row
OFFSET. A 30-row collection read in chunks of 5 used to keep the first chunk
(5 rows, or 11 when the destination's memory cap sized the chunk that way)
and then stop. The source re-read saw the same first chunk, so the counts
agreed and the tail was gone.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from connectors.base import ReadBatch
from services.checkpoint_service import CheckpointService
from src.transfer.models import EndpointConfig
from src.transfer.stream import stream_database_transfer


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


_ROWS = 30
_HEADERS = ["id", "name"]


def _page(
    start: int, limit: int, *, total: int | None, cap: int | None = None
) -> tuple[ReadBatch, int | None]:
    size = max(int(limit or 1), 1)
    if cap is not None:
        size = min(size, cap)
    end = min(start + size, _ROWS)
    rows = [[str(i), f"row-{i}"] for i in range(start, end)]
    nxt = end if end < _ROWS else None
    return (
        ReadBatch(headers=list(_HEADERS), rows=rows, offset=0, total_rows=total),
        nxt,
    )


def _readers(total: int | None, cap: int | None):
    def qdrant(*, limit: int = 500, qdrant_offset=None, **_kwargs):
        return _page(int(qdrant_offset or 0), limit, total=total, cap=cap)

    def redis(*, limit: int = 500, scan_state=None, **_kwargs):
        batch, nxt = _page(int(scan_state or 0), limit, total=total, cap=cap)
        return batch, nxt

    def dynamo(*, limit: int = 500, exclusive_start_key=None, **_kwargs):
        start = 0
        if isinstance(exclusive_start_key, dict):
            start = int(exclusive_start_key.get("i") or 0)
        batch, nxt = _page(start, limit, total=None, cap=cap)
        return batch, ({"i": nxt} if nxt is not None else None)

    return {
        "qdrant": ("connectors.qdrant_reader.read_points_batch", qdrant),
        "redis": ("connectors.redis_reader.read_keys_batch", redis),
        "dynamodb": ("connectors.dynamodb_reader.read_table_batch", dynamo),
    }


@pytest.mark.parametrize("fmt", ["qdrant", "redis", "dynamodb"])
@pytest.mark.parametrize(
    "cap,total",
    [
        (5, _ROWS),
        # A page shorter than the chunk, and no catalog count. The token is
        # the only proof that more rows exist.
        (2, None),
    ],
)
def test_every_page_lands(tmp_path: Path, monkeypatch, fmt, cap, total):
    monkeypatch.setattr("src.transfer.stream.CHUNK_SIZE", 5)
    target, fn = _readers(total, cap)[fmt]
    monkeypatch.setattr(target, fn)
    dest = tmp_path / "dest.db"
    source = EndpointConfig(kind="database", format=fmt, database="src", table="items")
    destination = EndpointConfig(
        kind="database", format="sqlite", database=str(dest), table="items"
    )
    mappings = [
        {"source": "id", "target": "id", "source_type": "VARCHAR", "target_type": "VARCHAR"},
        {"source": "name", "target": "name", "source_type": "VARCHAR", "target_type": "VARCHAR"},
    ]
    written, _ddl, summary, _cols = stream_database_transfer(
        source,
        destination,
        mappings,
        {"id": "string", "name": "string"},
        job_id="d451" + "0" * 20,
        checkpoint_service=CheckpointService(_FakeMongo()),
        validation_mode="balanced",
    )
    assert written == _ROWS, summary
    with sqlite3.connect(dest) as conn:
        landed = conn.execute("SELECT id FROM items ORDER BY CAST(id AS INTEGER)").fetchall()
    assert [row[0] for row in landed] == [str(i) for i in range(_ROWS)]
