"""Round 11 item 2 — a file route never skips a row at its watermark's own cursor value.

The file route bounds an incremental read by ``(cursor, key)``. A row at the
stored mark's cursor value was judged by its key alone, and the stored key
is spelled stripped: a new ``'c '`` against a stored ``'c'`` (and a new
``'c'`` against a landed ``' c'``) compared equal, was held as already landed,
was never written — and the run ended green, "partial" on a count that never
saw the row. A new key below the stored one at the same cursor value
(``'b'`` against ``'c'``) was lost the same way. The held peers are now asked
of the destination by their exact key: only the ones it holds stay held.

Bookmarks keep their format, so a mark an older run stored resumes the same:
``test_a_mark_stored_by_an_older_run_resumes_without_skipping``.
"""

from __future__ import annotations

import uuid

import pytest

from tests import w2dat_live as live

pytestmark = pytest.mark.timeout(600)

HEAD = "k,ts,x"
A = "a,2026-11-01 10:01:00,1"
TIE = "2026-11-01 10:02:00"


def _go(dst, lines, *, fast=True, monkeypatch=None):
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import EndpointConfig, TransferRequest

    if monkeypatch is not None:
        monkeypatch.setenv("DATAFLOW_CSV_LOCAL_COPY", "1" if fast else "0")
    req = TransferRequest(
        source=EndpointConfig(kind="file", format="csv"), source_content="\n".join(lines).encode(),
        source_filename="padk.csv", destination=live.ep_pg(dst), sync_mode="incremental_append",
        validation_mode="strict", skip_preflight=True,
        mappings=[{"source": c, "target": c, "approved": True, "confidence": 0.99} for c in ("k", "ts", "x")],
        stream_contracts=[{"name": "padk", "primary_key": ["k"], "cursor_field": "ts",
                           "cursor_semantics": "modification_timestamp", "sync_mode": "incremental_append",
                           "selected": True}],
    )
    return UniversalTransferEngine().execute_tracked(req, "r11f" + uuid.uuid4().hex[:12])


def _rows(dst):
    return [tuple(r) for r in live.pg(f'SELECT k, x FROM public."{dst}" ORDER BY x')]


@pytest.fixture()
def dst(tmp_path, monkeypatch):
    from tests.r4_route_harness import isolate

    live.need_pg()
    isolate(tmp_path, monkeypatch)
    name = f"r11fd_{live.uid()}"
    yield name
    live.drop_pg(name)


VARIANTS = {
    "pad_after_plain": ('"c"', '"c "'),
    "plain_after_pad": ('"c "', '"c"'),
    "plain_after_lead": ('" c"', '"c"'),
    "lead_after_plain": ('"c"', '" c"'),
    "lower_key": ("c", "b"),
    "higher_key": ("c", "z"),
}


@pytest.mark.parametrize("fast", [True, False], ids=["copy", "rows"])
@pytest.mark.parametrize("variant", sorted(VARIANTS))
def test_a_new_row_at_the_watermarks_cursor_value_is_written(dst, monkeypatch, variant, fast):
    first, second = VARIANTS[variant]
    r1 = _go(dst, [HEAD, A, f"{first},{TIE},2"], fast=fast, monkeypatch=monkeypatch)
    assert r1.success, r1.error
    r2 = _go(dst, [HEAD, A, f"{first},{TIE},2", f"{second},{TIE},3", "n,2026-11-01 10:03:00,4"],
             fast=fast, monkeypatch=monkeypatch)
    assert r2.success, r2.error
    assert ((r2.destination_summary or {}).get("copy_fast_path") == "used") is fast  # both write paths
    strip = {'"c"': "c", '"c "': "c ", '" c"': " c"}
    assert _rows(dst) == [("a", 1), (strip.get(first, first), 2), (strip.get(second, second), 3), ("n", 4)]
    tie = (r2.destination_summary or {}).get("watermark_tie") or {}
    # Round 12: every row at the mark's cursor value is judged by the exact keys the mark keeps.
    assert tie.get("landed") == 1 and tie.get("written") == 1 and tie.get("by") == "bookmark_keys", tie
    # A third run of the same file writes nothing again (no row is re-read twice).
    r3 = _go(dst, [HEAD, A, f"{first},{TIE},2", f"{second},{TIE},3", "n,2026-11-01 10:03:00,4"],
             fast=fast, monkeypatch=monkeypatch)
    assert r3.success, r3.error
    assert len(_rows(dst)) == 4


@pytest.mark.parametrize("landed", ["c", " c", "c "], ids=["plain", "lead", "pad"])
def test_a_mark_stored_by_an_older_run_resumes_without_skipping(dst, monkeypatch, landed):
    """Every mark is stored stripped (the format is kept); one an older run wrote resumes the same."""
    from services.keyset_pagination import KEYSET_SEP
    from services.sync_cursor import get_watermark_record, set_watermark

    r1 = _go(dst, [HEAD, A, f'"{landed}",{TIE},2'], monkeypatch=monkeypatch)
    assert r1.success, r1.error
    key = (r1.destination_summary or {}).get("cursor_key")
    stored, meta = get_watermark_record(key)
    assert stored is not None and stored.endswith(f"{KEYSET_SEP}c"), repr(stored)  # stripped, as ever
    _as_older_bookmark(key, f"{TIE}{KEYSET_SEP}c")  # exactly what an older run stored
    twins = [t for t in ("c", " c", "c ") if t != landed]
    lines = [HEAD, A, f'"{landed}",{TIE},2'] + [f'"{t}",{TIE},{3 + i}' for i, t in enumerate(twins)]
    r2 = _go(dst, lines, monkeypatch=monkeypatch)
    assert r2.success, r2.error
    assert sorted(k for k, _ in _rows(dst)) == sorted(["a", landed, *twins])
    assert ((r2.destination_summary or {}).get("watermark_tie") or {}).get("by") == "destination"


def _as_older_bookmark(key, mark=None):
    """Rewrite the stored mark as a run before round 12 left it: no exact tie keys."""
    from services.sync_cursor import clear_watermark, get_watermark_record, set_watermark

    stored, meta = get_watermark_record(key)
    meta.pop("tie_keys", None)
    clear_watermark(key)
    set_watermark(key, mark or stored, metadata=meta)


def test_a_destination_that_cannot_be_asked_stops_the_run(dst, monkeypatch):
    import src.transfer.stream_boundary_read as sbr

    r1 = _go(dst, [HEAD, A, f"c,{TIE},2"], monkeypatch=monkeypatch)
    assert r1.success, r1.error
    _as_older_bookmark((r1.destination_summary or {}).get("cursor_key"))

    def down(*a, **k):
        raise ConnectionError("down")

    monkeypatch.setattr(sbr, "read_candidates", down)
    r2 = _go(dst, [HEAD, A, f"c,{TIE},2", f"b,{TIE},3"], monkeypatch=monkeypatch)
    assert r2.success is False and "could not be asked of the destination" in str(r2.error), r2.error
    assert _rows(dst) == [("a", 1), ("c", 2)]


@pytest.mark.parametrize("fast", [True, False], ids=["copy", "rows"])
@pytest.mark.parametrize("variant", ["lower_key", "plain_after_lead"])
def test_a_second_parse_of_the_file_keeps_the_rows_the_run_wrote_at_the_tie(dst, monkeypatch, variant, fast):
    """The digest re-parse and the reconcile sample replay the run's answer, not a fresh one."""
    monkeypatch.setenv("DATAFLOW_RECONCILE_SOURCE_REREAD", "1")
    first, second = VARIANTS[variant]
    r1 = _go(dst, [HEAD, A, f"{first},{TIE},2"], fast=fast, monkeypatch=monkeypatch)
    assert r1.success, r1.error
    r2 = _go(dst, [HEAD, A, f"{first},{TIE},2", f"{second},{TIE},3", "n,2026-11-01 10:03:00,4"],
             fast=fast, monkeypatch=monkeypatch)
    assert r2.success, r2.error
    assert [x for _, x in _rows(dst)] == [1, 2, 3, 4]
