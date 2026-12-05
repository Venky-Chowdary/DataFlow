"""Round 12 finding 4 — the batch path judges the rows at its mark's cursor value by exact key tuples.

PostgreSQL -> file export, ``incremental_append``: the batch path reads the
source whole and bounds it after the read (``services.batch_incremental``).
A row at the stored mark's cursor value was judged by the mark's one-column,
stripped tie part with no check at all: a new ``'b'`` below a stored ``'c'``,
a new ``'c'`` against a landed ``' c'`` and a composite peer ``(c, 2)`` were
each dropped and run 2 delivered nothing, green. The watermark record now
keeps the exact key tuples; there is no destination to ask, so a bookmark
written before it delivers what it cannot place again (named on the run), and
so does a population above the cap that changed (round 13: it was refused,
which stopped the stream for good).
"""

from __future__ import annotations

import uuid

import pytest

from tests import w2dat_live as live

pytestmark = pytest.mark.timeout(600)

V = "2026-11-01 10:02:00"


def _go(src, out, pk):
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest

    cols = ["k", "k2", "ts", "x"] if len(pk) == 2 else ["k", "ts", "x"]
    req = TransferRequest(
        source=live.ep_pg(src), destination=EndpointConfig(kind="file_export", format="csv", output_path=out),
        sync_mode="incremental_append", validation_mode="strict", skip_preflight=True,
        mappings=[{"source": c, "target": c, "approved": True, "confidence": 0.99} for c in cols],
        stream_contracts=[{"name": src, "primary_key": list(pk), "cursor_field": "ts",
                           "cursor_semantics": "modification_timestamp", "sync_mode": "incremental_append",
                           "selected": True}],
    )
    return UniversalTransferEngine().execute_tracked(req, "r12b" + uuid.uuid4().hex[:12])


@pytest.fixture()
def src(tmp_path, monkeypatch):
    import services.batch_incremental as bi
    from tests.r4_route_harness import isolate

    live.need_pg()
    isolate(tmp_path, monkeypatch)
    name = f"r12bs_{live.uid()}"
    delivered: list = []
    real = bi.BatchIncrementalBound.bound

    def spy(self, records, *a, **k):
        out = real(self, records, *a, **k)
        delivered.append(sorted((tuple(_cell(r.get(c)) for c in ("k", "k2", "x") if c in r) for r in out), key=str))
        return out

    monkeypatch.setattr(bi.BatchIncrementalBound, "bound", spy)
    yield name, delivered
    live.drop_pg(name)


def _cell(v):
    from services.value_serializer import is_reader_null_cell

    return None if v is None or is_reader_null_cell(v) else str(v)


def _table(name, pk):
    if len(pk) == 2:
        live.pg(f'CREATE TABLE public."{name}" (k varchar(10), k2 int, ts timestamp NOT NULL, x int)')
    else:
        live.pg(f'CREATE TABLE public."{name}" (k varchar(10), ts timestamp NOT NULL, x int)')


def _insert(name, *rows):
    for r in rows:
        live.pg(f'INSERT INTO public."{name}" VALUES ({",".join(["%s"] * len(r))})', r)


CASES = {
    "lower_key": (("k",), [("a", "2026-11-01 10:01:00", 1), ("c", V, 2)], [("b", V, 3)], [("b", 3)]),
    "plain_after_lead": (("k",), [("a", "2026-11-01 10:01:00", 1), (" c", V, 2)], [("c", V, 3)], [("c", 3)]),
    "composite_peer": (("k", "k2"), [("a", 1, "2026-11-01 10:01:00", 1), ("c", 1, V, 2)], [("c", 2, V, 3)],
                       [("c", 2, 3)]),
    "null_key": (("k",), [("a", "2026-11-01 10:01:00", 1), ("c", V, 2)], [(None, V, 3)], [(None, 3)]),
    "higher_key": (("k",), [("a", "2026-11-01 10:01:00", 1), ("c", V, 2)], [("z", V, 3)], [("z", 3)]),
}


@pytest.mark.parametrize("case", sorted(CASES))
def test_a_new_row_at_the_marks_cursor_value_is_exported_once(src, case):
    name, delivered = src
    pk, first, late, want = CASES[case]
    _table(name, pk)
    _insert(name, *first)
    out = f"{name}.csv"
    r1 = _go(name, out, pk)
    assert r1.success, r1.error
    _insert(name, *late)
    r2 = _go(name, out, pk)
    assert r2.success, r2.error
    assert delivered[-1] == sorted((tuple(_cell(v) for v in w) for w in want), key=str), delivered
    tie = (r2.reconciliation or {}).get("watermark_tie") or {}
    assert tie.get("by") == "bookmark_keys" and tie.get("written") == 1, r2.reconciliation
    r3 = _go(name, out, pk)
    assert r3.success, r3.error
    assert delivered[-1] == [], delivered  # nothing twice


def test_an_edit_moved_onto_the_marks_cursor_value_is_exported(src):
    name, delivered = src
    _table(name, ("k",))
    _insert(name, ("a", "2026-11-01 10:01:00", 1), ("b", "2026-11-01 10:01:00", 2), ("c", V, 3))
    out = f"{name}.csv"
    assert _go(name, out, ("k",)).success
    live.pg(f'UPDATE public."{name}" SET ts = %s, x = 99 WHERE k = %s', (V, "b"))
    r2 = _go(name, out, ("k",))
    assert r2.success, r2.error
    assert delivered[-1] == [("b", "99")], delivered


def _older_bookmark(result_or_key):
    from services.sync_cursor import clear_watermark, get_watermark_record, list_cursor_records, set_watermark

    key = next(k for k, meta in list_cursor_records() if meta.get("tie_keys"))
    stored, meta = get_watermark_record(key)
    meta.pop("tie_keys")
    clear_watermark(key)
    set_watermark(key, stored, metadata=meta)


def test_an_older_bookmark_delivers_what_it_cannot_place_again_and_says_so(src):
    name, delivered = src
    _table(name, ("k",))
    _insert(name, ("a", "2026-11-01 10:01:00", 1), ("c", V, 2))
    out = f"{name}.csv"
    assert _go(name, out, ("k",)).success
    _older_bookmark(None)
    # The lone row that set the mark is placed: nothing is exported again.
    r2 = _go(name, out, ("k",))
    assert r2.success and delivered[-1] == [], (r2.error, delivered)
    _insert(name, ("b", V, 3))
    r3 = _go(name, out, ("k",))
    assert r3.success, r3.error
    # 'b' cannot be told from a row the older run exported: both go out again, named.
    assert delivered[-1] == [("b", "3"), ("c", "2")], delivered
    rec = r3.reconciliation or {}
    assert (rec.get("watermark_tie") or {}).get("redelivered") == 2
    assert "were delivered again" in str(rec.get("message"))
    # From then on the mark keeps the keys.
    r4 = _go(name, out, ("k",))
    assert r4.success and delivered[-1] == [], (r4.error, delivered)


def test_above_the_cap_a_changed_population_is_delivered_again_and_named(src, monkeypatch):
    import services.watermark_tie_keys as wtk

    name, delivered = src
    monkeypatch.setattr(wtk, "CAP", 2)
    _table(name, ("k",))
    _insert(name, ("a", V, 1), ("b", V, 2), ("c", V, 3))
    out = f"{name}.csv"
    assert _go(name, out, ("k",)).success
    r2 = _go(name, out, ("k",))
    assert r2.success and delivered[-1] == [], (r2.error, delivered)
    _insert(name, ("d", V, 4))
    r3 = _go(name, out, ("k",))
    # Round 13: at least once, named on the run — never a stop.
    assert r3.success, r3.error
    assert delivered[-1] == [("a", "1"), ("b", "2"), ("c", "3"), ("d", "4")], delivered
    tie = (r3.reconciliation or {}).get("watermark_tie") or {}
    assert tie.get("redelivered") == 4 and tie.get("reason") == "over_cap", r3.reconciliation
    assert "more rows share that cursor value than the watermark keeps by key" in str((r3.reconciliation or {}).get("message"))
    r4 = _go(name, out, ("k",))
    assert r4.success and delivered[-1] == [], (r4.error, delivered)
