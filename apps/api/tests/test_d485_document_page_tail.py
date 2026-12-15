"""DW-D485: Qdrant and Redis must land every page, not only the first chunk.

Qdrant scroll and Redis SCAN ignore row OFFSET. A 30-row collection whose
pages are smaller than the adaptive chunk used to stop after the first page.
DynamoDB is not covered here: on this tree it already pages while its cursor
is set, and the round-93 DynamoDB loss is still open.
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
        # A real SCAN page is not the requested COUNT. Return at most `cap`
        # rows even when the engine asked for a larger adaptive chunk.
        batch, nxt = _page(int(scan_state or 0), limit, total=total, cap=cap)
        return batch, nxt

    return {
        "qdrant": ("connectors.qdrant_reader.read_points_batch", qdrant),
        "redis": ("connectors.redis_reader.read_keys_batch", redis),
    }


@pytest.mark.parametrize(
    "fmt,chunk,cap,total",
    [
        # Qdrant: a full chunk still stops on base because the next-page token
        # from the probe is dropped.
        ("qdrant", 5, 5, _ROWS),
        # Qdrant: a short page and no catalog count. The token is the only
        # proof that more points exist.
        ("qdrant", 5, 2, None),
        # Redis: adaptive chunk 11, each SCAN page only 5 keys, and no catalog
        # count. A known total of 30 does not stop on base (the catalog count
        # already keeps a short page open); this unmeasured page is the case
        # that drops the tail there.
        ("redis", 11, 5, None),
    ],
)
def test_every_page_lands(tmp_path: Path, monkeypatch, fmt, chunk, cap, total):
    monkeypatch.setattr("src.transfer.stream.CHUNK_SIZE", chunk)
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
