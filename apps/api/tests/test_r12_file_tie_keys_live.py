"""Round 12 findings 1-3 — a file route judges the rows at its mark's cursor value by exact key tuples.

CSV -> PostgreSQL / MySQL, ``incremental_append``, through COPY and through
the row path. Round 11 asked the destination about the rows at the stored
mark's cursor value by the first key column alone:

1. a composite peer ``(c, 2)`` next to a landed ``(c, 1)`` was held and never
   written, green;
2. an edit that moved ``b`` onto the mark's cursor value was held as the ``b``
   delivered before (the key existed), never appended, green;
3. a NULL key there stopped the run, and every run after it.

The watermark record now keeps the exact key tuples delivered at its cursor
value; a bookmark written before it (no record) asks the destination by the
whole key at the mark's cursor instant, a NULL key included.
"""

from __future__ import annotations

import uuid

import pytest

from tests import w2dat_live as live

pytestmark = pytest.mark.timeout(900)

V = "2026-11-01 10:02:00"


def _go(dst, lines, *, dest, cols, pk):
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest

    req = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"), source_content="\n".join(lines).encode(),
        source_filename="tie12.csv", destination=live.ep_my(dst) if dest == "my" else live.ep_pg(dst),
        sync_mode="incremental_append", validation_mode="strict", skip_preflight=True,
        mappings=[{"source": c, "target": c, "approved": True, "confidence": 0.99} for c in cols],
        stream_contracts=[{"name": "tie12", "primary_key": list(pk), "cursor_field": "ts",
                           "cursor_semantics": "modification_timestamp", "sync_mode": "incremental_append",
                           "selected": True}],
    )
    return UniversalTransferEngine().execute_tracked(req, "r12t" + uuid.uuid4().hex[:12])


def _rows(dst, dest, cols):
    sel = ", ".join(cols)
    got = live.my(f"SELECT {sel} FROM `{dst}`") if dest == "my" else live.pg(f'SELECT {sel} FROM public."{dst}"')
    return sorted((tuple(None if v is None else str(v) for v in r) for r in got), key=str)


@pytest.fixture(params=["pg", "my"])
def route(request, tmp_path, monkeypatch):
    from tests.r4_route_harness import isolate

    live.need_pg()
    if request.param == "my":
        live.need_mysql()
    isolate(tmp_path, monkeypatch)
    name = f"r12t_{live.uid()}"
    yield request.param, name
    (live.drop_my if request.param == "my" else live.drop_pg)(name)


def _older_bookmark(dst):
    """Rewrite the stored mark as a run before round 12 left it: no exact tie keys."""
    from services.sync_cursor import clear_watermark, get_watermark_record, list_cursor_records, set_watermark

    key = next(k for k, _ in list_cursor_records() if f":{dst}:" in k)
    stored, meta = get_watermark_record(key)
    assert meta.pop("tie_keys", None) is not None
    clear_watermark(key)
    set_watermark(key, stored, metadata=meta)


CASES = {
    # name: (columns, key, first file, second file, expected rows after the second run)
    "composite_peer": (
        ("k", "k2", "ts", "x"), ("k", "k2"),
        ["k,k2,ts,x", "a,1,2026-11-01 10:01:00,1", f"c,1,{V},2"],
        ["k,k2,ts,x", "a,1,2026-11-01 10:01:00,1", f"c,1,{V},2", f"c,2,{V},3", "n,1,2026-11-01 10:03:00,4"],
        [("a", "1", "1"), ("c", "1", "2"), ("c", "2", "3"), ("n", "1", "4")],
    ),
    "edit_moved_onto_the_marks_value": (
        ("k", "ts", "x"), ("k",),
        ["k,ts,x", "a,2026-11-01 10:01:00,1", "b,2026-11-01 10:01:00,2", f"c,{V},3"],
        ["k,ts,x", "a,2026-11-01 10:01:00,1", f"b,{V},99", f"c,{V},3"],
        # incremental_append keeps both versions of b: the edit is a new row version.
        [("a", "1"), ("b", "2"), ("b", "99"), ("c", "3")],
    ),
    "null_key": (
        ("k", "ts", "x"), ("k",),
        ["k,ts,x", "a,2026-11-01 10:01:00,1", f"c,{V},2"],
        ["k,ts,x", "a,2026-11-01 10:01:00,1", f"c,{V},2", f",{V},3"],
        [("a", "1"), ("c", "2"), (None, "3")],
    ),
}


def _shown(cols, expected):
    picked = [i for i, c in enumerate(cols) if c != "ts"]
    return sorted((tuple(row) for row in expected), key=str), [cols[i] for i in picked]


@pytest.mark.parametrize("fast", ["1", "0"], ids=["copy", "rows"])
@pytest.mark.parametrize("bookmark", ["kept_keys", "older"])
@pytest.mark.parametrize("case", sorted(CASES))
def test_a_row_at_the_marks_cursor_value_is_written_once(route, monkeypatch, case, bookmark, fast):
    dest, dst = route
    monkeypatch.setenv("DATAFLOW_CSV_LOCAL_COPY", fast)
    cols, pk, first, second, expected = CASES[case]
    want, shown = _shown(cols, expected)
    r1 = _go(dst, first, dest=dest, cols=cols, pk=pk)
    assert r1.success, r1.error
    if bookmark == "older":
        _older_bookmark(dst)
    r2 = _go(dst, second, dest=dest, cols=cols, pk=pk)
    assert r2.success, r2.error
    assert _rows(dst, dest, shown) == want
    tie = (r2.destination_summary or {}).get("watermark_tie") or {}
    assert tie.get("by") == ("destination" if bookmark == "older" else "bookmark_keys"), tie
    assert tie.get("written") == 1, tie
    assert f"{tie.get('held')} row(s) at the stored watermark's own cursor value" in str(
        (r2.reconciliation or {}).get("message"))
    # The run after it delivers nothing twice, and a later row still lands.
    r3 = _go(dst, second + [",".join("n2" if c == "k" else "1" if c == "k2" else "2026-11-01 10:04:00"
                                       if c == "ts" else "5" for c in cols)], dest=dest, cols=cols, pk=pk)
    assert r3.success, r3.error
    assert len(_rows(dst, dest, shown)) == len(want) + 1
    assert ((r3.destination_summary or {}).get("watermark_tie") or {}).get("by") in (None, "bookmark_keys")


def test_above_the_cap_the_destination_is_asked(route, monkeypatch):
    import services.watermark_tie_keys as wtk

    dest, dst = route
    monkeypatch.setattr(wtk, "CAP", 2)
    cols, pk = ("k", "ts", "x"), ("k",)
    first = ["k,ts,x", f"a,{V},1", f"b,{V},2", f"c,{V},3"]
    assert _go(dst, first, dest=dest, cols=cols, pk=pk).success
    r2 = _go(dst, first + [f"d,{V},4"], dest=dest, cols=cols, pk=pk)
    assert r2.success, r2.error
    assert ((r2.destination_summary or {}).get("watermark_tie") or {}).get("by") == "destination"
    r3 = _go(dst, first + [f"d,{V},4"], dest=dest, cols=cols, pk=pk)
    assert r3.success, r3.error
    assert _rows(dst, dest, ["k", "x"]) == [("a", "1"), ("b", "2"), ("c", "3"), ("d", "4")]


def test_a_destination_read_that_fails_stops_the_run(route, monkeypatch):
    import src.transfer.stream_boundary_read as sbr

    dest, dst = route
    cols, pk = ("k", "ts", "x"), ("k",)
    r1 = _go(dst, ["k,ts,x", f"c,{V},1"], dest=dest, cols=cols, pk=pk)
    assert r1.success, r1.error
    _older_bookmark(dst)

    def down(*a, **k):
        raise ConnectionError("down")

    monkeypatch.setattr(sbr, "read_candidates", down)
    r2 = _go(dst, ["k,ts,x", f"c,{V},1", f",{V},2"], dest=dest, cols=cols, pk=pk)
    assert r2.success is False and "could not be asked of the destination" in str(r2.error), r2.error
    monkeypatch.undo()
