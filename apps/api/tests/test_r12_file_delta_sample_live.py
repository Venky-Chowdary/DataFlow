"""Round 12 (found on the way) — a file that grew past its peek is proven by the rows the run wrote.

CSV -> database, ``incremental_append``, row path. The reconcile sample was
the file's peek (its first rows) bounded by the watermark: when the file
grew only further down, every peeked row was behind the mark, the sample was
empty, and Gate-8 refused a correct append ("the writer recorded no source
sample"). The sample is now the first rows the write's own bound kept when
the peek's are all behind the mark.
"""

from __future__ import annotations

import uuid

import pytest

from tests import w2dat_live as live

pytestmark = pytest.mark.timeout(600)

N = 400


def _lines(n):
    return ["k,ts,x"] + [f"k{i:05d},2026-11-01 {10 + i // 3600:02d}:{(i // 60) % 60:02d}:{i % 60:02d},{i}" for i in range(n)]


def _go(dst, lines, dest):
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest

    req = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"), source_content="\n".join(lines).encode(),
        source_filename="grow12s.csv", destination=live.ep_my(dst) if dest == "my" else live.ep_pg(dst),
        sync_mode="incremental_append", validation_mode="strict", skip_preflight=True,
        mappings=[{"source": c, "target": c, "approved": True, "confidence": 0.99} for c in ("k", "ts", "x")],
        stream_contracts=[{"name": "grow12s", "primary_key": ["k"], "cursor_field": "ts",
                           "cursor_semantics": "modification_timestamp", "sync_mode": "incremental_append",
                           "selected": True}],
    )
    return UniversalTransferEngine().execute_tracked(req, "r12s" + uuid.uuid4().hex[:12])


@pytest.mark.parametrize("dest", ["pg", "my"])
def test_a_file_that_grew_past_its_peek_appends_and_is_proven(tmp_path, monkeypatch, dest):
    from tests.r4_route_harness import isolate

    live.need_pg()
    if dest == "my":
        live.need_mysql()
    isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("DATAFLOW_CSV_LOCAL_COPY", "0")
    dst = f"r12s_{live.uid()}"
    try:
        r1 = _go(dst, _lines(N), dest)
        assert r1.success, r1.error
        r2 = _go(dst, _lines(N + 3), dest)
        assert r2.success, r2.error
        count = (live.my(f"SELECT count(*) FROM `{dst}`") if dest == "my"
                 else live.pg(f'SELECT count(*) FROM public."{dst}"'))[0][0]
        assert int(count) == N + 3
    finally:
        (live.drop_my if dest == "my" else live.drop_pg)(dst)
