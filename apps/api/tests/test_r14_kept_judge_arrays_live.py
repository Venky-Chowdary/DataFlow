"""Round 14 item 5 — an array filter cell is judged as the column's own array.

The source judge passed a written list as Python's text of it (``"[1, 2]"``),
which PostgreSQL's ``int[]`` input refuses: every judgement of an array filter
column came back "cannot tell", so a legitimate drift was unproven and a leak
was never shown. A list (or a destination's JSON text of one) is now passed as
the array literal the column reads (``{"1","2"}``).

The filter is ``tags IS NOT NULL AND id > 1``: the judge must cast the array
cell for every row it is asked about. (``contains`` on an array is not a
source WHERE PostgreSQL accepts, and the writer's ``eq`` does not compare a
list to an array literal; both are outside this item.)
"""

from __future__ import annotations

import uuid

import pytest

from tests import w2dat_live as live
from tests.helpers.r10_live_pair import pair, q, x  # noqa: F401

pytestmark = pytest.mark.timeout(900)

#: element type -> (the four source cells, row 1's cell after the write)
SHAPES = {
    "int[]": (("{1,2}", "{3}", "{1,2}", "{5}"), "{7}"),
    "text[]": (('{a,"b c"}', "{c}", '{a,"b c"}', '{"x\\"y"}'), "{z}"),
}
FILTER = {"and": [{"column": "tags", "op": "is_not_null"}, {"column": "id", "op": "gt", "value": 1}]}


def _run(s, d, src, dst):
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import TransferRequest
    from tests.helpers.r10_live_pair import ep

    maps = [{"source": c, "target": c, "approved": True, "confidence": 0.99} for c in ("id", "tags", "upd")]
    sc = {"name": src, "primary_key": ["id"], "sync_mode": "full_refresh_overwrite", "selected": True}
    r = TransferRequest(source=ep(s, src), destination=ep(d, dst), mappings=maps, sync_mode="full_refresh_overwrite",
                        validation_mode="strict", source_filter=FILTER, stream_contracts=[sc])
    return UniversalTransferEngine().execute_tracked(r, "r14a" + uuid.uuid4().hex[:12])


def _writer_keeps_row_1(monkeypatch):
    import services.row_filter as rf

    real = rf._matches

    def leaky(record, spec, **k):
        if str(record.get("id")) == "1":
            return True
        return real(record, spec, **k)

    monkeypatch.setattr(rf, "_matches", leaky)


def _changes_after_the_write(monkeypatch, src, row_id, cell):
    import src.transfer.reconcile_step as rs

    real = rs._read_verify_rows
    moved: list[bool] = []

    def after_the_write(*a, **k):
        if not moved:
            live.pg(f'UPDATE public."{src}" SET tags = %s WHERE id = %s', (cell, row_id))
            moved.append(True)
        return real(*a, **k)

    monkeypatch.setattr(rs, "_read_verify_rows", after_the_write)
    return moved


@pytest.mark.parametrize("case", ["drift", "leak"])
@pytest.mark.parametrize("typ", sorted(SHAPES))
@pytest.mark.parametrize("d", ["pg", "my"])
def test_an_array_filter_cell_is_judged(pair, monkeypatch, d, typ, case):  # noqa: F811
    s, u = "pg", live.uid()
    src, dst = f"r14as_{u}", f"r14ad_{u}"
    pair["drop"] += [(s, src), (d, dst)]
    cells, row1 = SHAPES[typ]
    live.pg(f'CREATE TABLE public."{src}" (id int PRIMARY KEY, tags {typ}, upd timestamp)')
    for i, v in enumerate(cells, 1):
        live.pg(f'INSERT INTO public."{src}" VALUES (%s,%s,%s)', (i, v, "2026-11-01 10:00:00"))
    if case == "leak":
        _writer_keeps_row_1(monkeypatch)
    # drift: row 3's array becomes NULL (it leaves the filter); leak: row 1's array changes (id 1 stays out)
    moved = _changes_after_the_write(monkeypatch, src, 1 if case == "leak" else 3, row1 if case == "leak" else None)
    res = _run(s, d, src, dst)
    rec = res.reconciliation or {}
    try:
        ids = [int(r[0]) for r in x(d, f"SELECT id FROM {q(d, dst)} ORDER BY id")]
    except Exception:  # noqa: BLE001 - a failed load may drop its table
        ids = []
    shown = (f"ok={res.success} v={rec.get('verification_verdict')} ids={ids} unproven={rec.get('unproven')} "
             f"drift={rec.get('filtered_reread_drift')} err={str(res.error)[:300]}")
    assert moved, shown
    if case == "drift":  # row 3 legitimately left the filter after it was written
        assert res.success and rec.get("verification_verdict") == "verified", shown
        assert ids == [2, 3, 4], shown
        drift = rec.get("filtered_reread_drift") or {}
        assert drift.get("left_filter") == 1 and drift.get("left_filter_judged_by") == "source_sql", shown
    else:  # id 1 never passed ``id > 1``: the writer leaked it
        assert res.success is False and rec.get("unproven") is not True, shown
        assert "Source filter not honoured" in str(res.error or rec.get("message")), shown
