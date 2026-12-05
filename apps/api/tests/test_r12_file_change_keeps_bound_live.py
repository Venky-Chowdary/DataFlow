"""Round 12 finding 5 — a grown file never re-appends what an incremental append delivered.

CSV -> database, ``incremental_append``, with COPY declined (the row path).
Run the file, run it again unchanged (a no-op: the file's digest is recorded),
then run it with one more row. The changed digest was read as "a corrected
file": the stored watermark was dropped and the whole file appended again,
[a, a, c, c, n] under a green run. A changed file under a write that inserts
is the route's normal next run: it stays bounded by the stored watermark. A
keyed write that merges still re-reads the whole file (a correction may keep
its old cursor value) — that control is kept here too.
"""

from __future__ import annotations

import uuid

import pytest

from tests import w2dat_live as live

pytestmark = pytest.mark.timeout(600)

L = ["k,ts,x", "a,2026-11-01 10:01:00,1", "c,2026-11-01 10:02:00,2"]
L2 = L + ["n,2026-11-01 10:03:00,4"]


def _go(dst, lines, *, dest, mode="incremental_append", policy=""):
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest

    ep = live.ep_my(dst) if dest == "my" else live.ep_pg(dst)
    req = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"), source_content="\n".join(lines).encode(),
        source_filename="grow12.csv", destination=ep, sync_mode=mode,
        validation_mode="strict", skip_preflight=True,
        mappings=[{"source": c, "target": c, "approved": True, "confidence": 0.99} for c in ("k", "ts", "x")],
        stream_contracts=[{"name": "grow12", "primary_key": ["k"], "cursor_field": "ts",
                           "cursor_semantics": "modification_timestamp", "sync_mode": mode, "selected": True}],
        **({"duplicate_policy": policy} if policy else {}),
    )
    return UniversalTransferEngine().execute_tracked(req, "r12g" + uuid.uuid4().hex[:12])


def _rows(dst, dest):
    if dest == "my":
        return sorted(tuple(r) for r in live.my(f"SELECT k, x FROM `{dst}`"))
    return sorted(tuple(r) for r in live.pg(f'SELECT k, x FROM public."{dst}"'))


@pytest.fixture(params=["pg", "my"])
def route(request, tmp_path, monkeypatch):
    from tests.r4_route_harness import isolate

    live.need_pg()
    if request.param == "my":
        live.need_mysql()
    isolate(tmp_path, monkeypatch)
    name = f"r12g_{live.uid()}"
    yield request.param, name
    (live.drop_my if request.param == "my" else live.drop_pg)(name)


@pytest.mark.parametrize("fast", ["0", "1"], ids=["rows", "copy"])
@pytest.mark.parametrize("seq", ["L,L,L2", "L,L,L,L2", "L,L2"])
def test_a_grown_file_after_a_no_op_appends_only_the_new_row(route, monkeypatch, seq, fast):
    dest, dst = route
    monkeypatch.setenv("DATAFLOW_CSV_LOCAL_COPY", fast)
    runs = [_go(dst, L if name == "L" else L2, dest=dest) for name in seq.split(",")]
    for r in runs:
        assert r.success, r.error
    assert _rows(dst, dest) == [("a", 1), ("c", 2), ("n", 4)]
    last = runs[-1].destination_summary or {}
    assert last.get("incremental_watermark"), last
    assert last.get("file_change_reread") is not True


def test_a_keyed_merge_still_rereads_a_changed_file(route, monkeypatch):
    """Control: incremental_deduped merges on the key, so the whole changed file is re-read."""
    dest, dst = route
    monkeypatch.setenv("DATAFLOW_CSV_LOCAL_COPY", "0")
    mode = "incremental_deduped"
    for lines in (L, L):
        assert _go(dst, lines, dest=dest, mode=mode).success
    # A correction that keeps its old cursor value: only a whole re-read sees it.
    fixed = ["k,ts,x", "a,2026-11-01 10:01:00,10", "c,2026-11-01 10:02:00,2"]
    r = _go(dst, fixed, dest=dest, mode=mode)
    assert r.success, r.error
    assert _rows(dst, dest) == [("a", 10), ("c", 2)]
