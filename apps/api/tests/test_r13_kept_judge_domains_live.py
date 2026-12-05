"""Round 13 item 1 — the source judges only the filter cells, and a judge that cannot answer is unproven.

Round 12 judged a written copy with ``json_populate_record(NULL::<table>,
...)``: every column the filter does not name was built as NULL, so a NOT
NULL (or NULL-refusing CHECK) domain anywhere in the source table raised,
every judgement came back "cannot tell", and a legitimate "left the filter
after the write" failed the run as a writer leak — on upsert the first load
was undone. The judge now casts the filter cells alone to their columns'
declared types (a domain to its base type).

A judge that raises is "the source could not judge the written copy":
unproven, never a writer-leak failure. A leak shown with unchanged filter
cells still fails, whatever the judge does.
"""

from __future__ import annotations

import uuid

import pytest

from tests import w2dat_live as live
from tests.helpers.r10_live_pair import pair, q, x  # noqa: F401

pytestmark = pytest.mark.timeout(900)

BOUND = "2026-01-02 00:00:00"
ROWS = ((1, "2026-01-01 12:00:00"), (2, "2026-01-02 03:00:00"), (3, "2026-01-02 05:00:00"), (4, "2026-01-03 00:00:00"))


def _run(s, d, src, dst, mode):
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import TransferRequest
    from tests.helpers.r10_live_pair import ep

    maps = [{"source": c, "target": c, "approved": True, "confidence": 0.99} for c in ("id", "name", "ts", "upd", "w")]
    sc = {"name": src, "primary_key": ["id"], "sync_mode": mode, "selected": True}
    r = TransferRequest(source=ep(s, src), destination=ep(d, dst), mappings=maps, sync_mode=mode,
                        validation_mode="strict", source_filter={"column": "ts", "op": "gt", "value": BOUND},
                        stream_contracts=[sc])
    return UniversalTransferEngine().execute_tracked(r, "r13k" + uuid.uuid4().hex[:12])


# (domain DDL with {name} placeholder or None, the w column's type, the ts column's type)
SHAPES = {
    "not_null_domain_column": ("CREATE DOMAIN {dom} AS int NOT NULL", "{dom}", "timestamp"),
    "check_domain_column": ("CREATE DOMAIN {dom} AS int CHECK (VALUE IS NOT NULL AND VALUE > 0)", "{dom}", "timestamp"),
    "domain_typed_filter_column": (
        "CREATE DOMAIN {dom} AS timestamp(0) NOT NULL CHECK (VALUE > '2000-01-01')", "int NOT NULL", "{dom}",
    ),
}


def _source(s, src, dom, shape):
    ddl, wt, tt = SHAPES[shape]
    live.pg(ddl.format(dom=dom))
    x(s, f"CREATE TABLE {q(s, src)} (id int PRIMARY KEY, name varchar(40), ts {tt.format(dom=dom)}, "
         f"upd timestamp NOT NULL, w {wt.format(dom=dom)})")
    for i, t in ROWS:
        x(s, f"INSERT INTO {q(s, src)} VALUES (%s,%s,%s,%s,%s)", (i, f"n{i}", t, f"2026-11-01 10:0{i}:00", i))


def _moves_after_the_write(monkeypatch, s, src, ts="2026-01-01 23:00:00"):
    import src.transfer.reconcile_step as rs

    real = rs._read_verify_rows
    moved = []

    def after_the_write(*a, **k):
        if not moved:  # row 3 legitimately leaves the filter after it was written
            x(s, f"UPDATE {q(s, src)} SET ts = %s WHERE id = 3", (ts,))
            moved.append(True)
        return real(*a, **k)

    monkeypatch.setattr(rs, "_read_verify_rows", after_the_write)
    return moved


def _ids(d, dst):
    try:
        return [int(r[0]) for r in x(d, f"SELECT id FROM {q(d, dst)} ORDER BY id")]
    except Exception:  # noqa: BLE001 - a failed first load drops its table
        return []


@pytest.mark.parametrize("shape", sorted(SHAPES))
@pytest.mark.parametrize("mode", ["full_refresh_overwrite", "upsert"])
@pytest.mark.parametrize("d", ["pg", "my"])
def test_drift_on_a_source_with_domains_is_explained(pair, monkeypatch, shape, mode, d):  # noqa: F811
    s, u = "pg", live.uid()
    src, dst, dom = f"r13ks_{u}", f"r13kd_{u}", f"r13kdom_{u}"
    pair["drop"] += [(s, src), (d, dst)]
    try:
        _source(s, src, dom, shape)
        moved = _moves_after_the_write(monkeypatch, s, src)
        res = _run(s, d, src, dst, mode)
        rec = res.reconciliation or {}
        ids = _ids(d, dst)
        shown = f"ok={res.success} v={rec.get('verification_verdict')} ids={ids} drift={rec.get('filtered_reread_drift')} err={str(res.error)[:300]}"
        assert moved, shown
        assert res.success, shown
        assert rec.get("verification_verdict") == "verified", shown
        assert ids == [2, 3, 4], shown
        drift = rec.get("filtered_reread_drift") or {}
        assert drift.get("left_filter") == 1 and drift.get("left_filter_judged_by") == "source_sql", shown
    finally:
        x(s, f"DROP TABLE IF EXISTS {q(s, src)}")
        live.pg(f"DROP DOMAIN IF EXISTS {dom}")


def _raising_judge(monkeypatch):
    import src.transfer.filter_kept_sql as fk

    def boom(row):
        raise RuntimeError("the source could not be asked")

    monkeypatch.setattr(fk, "_source_sql_judge", lambda *a, **k: fk.KeptWhenWritten(boom, "source_sql"))


@pytest.mark.parametrize("mode", ["full_refresh_overwrite", "upsert"])
@pytest.mark.parametrize("d", ["pg", "my"])
def test_a_judge_that_raises_is_unproven_never_a_leak(pair, monkeypatch, mode, d):  # noqa: F811
    s, u = "pg", live.uid()
    src, dst, dom = f"r13ks_{u}", f"r13kd_{u}", f"r13kdom_{u}"
    pair["drop"] += [(s, src), (d, dst)]
    try:
        _source(s, src, dom, "not_null_domain_column")
        _raising_judge(monkeypatch)
        moved = _moves_after_the_write(monkeypatch, s, src)
        res = _run(s, d, src, dst, mode)
        rec = res.reconciliation or {}
        shown = f"ok={res.success} v={rec.get('verification_verdict')} rec_unproven={rec.get('unproven')} err={str(res.error)[:300]}"
        assert moved, shown
        assert rec.get("verification_verdict") != "failed", shown
        assert rec.get("unproven") is True and rec.get("filter_kept_judge_failed") == 1, shown
        assert "the source could not judge the written copy" in str(rec.get("message")), shown
        assert "Source filter not honoured" not in str(res.error or ""), shown
    finally:
        x(s, f"DROP TABLE IF EXISTS {q(s, src)}")
        live.pg(f"DROP DOMAIN IF EXISTS {dom}")


def test_a_leak_with_unchanged_cells_fails_whatever_the_judge_does(pair, monkeypatch):  # noqa: F811
    """The judge is only asked about a row whose filter cell changed; an unchanged leak is shown and fails."""
    import services.row_filter_typed as typed

    s = d = "pg"
    u = live.uid()
    src, dst, dom = f"r13ks_{u}", f"r13kd_{u}", f"r13kdom_{u}"
    pair["drop"] += [(s, src), (d, dst)]
    try:
        _source(s, src, dom, "not_null_domain_column")
        x(s, f"UPDATE {q(s, src)} SET ts = %s WHERE id = 2", (BOUND,))  # at the bound: `ts > bound` drops it
        monkeypatch.setattr(typed, "typed_compare", lambda *a, **k: None)  # the writer misjudges the boundary
        _raising_judge(monkeypatch)
        res = _run(s, d, src, dst, "full_refresh_overwrite")
        rec = res.reconciliation or {}
        ids = _ids(d, dst)
        shown = f"ok={res.success} v={rec.get('verification_verdict')} ids={ids} err={str(res.error)[:300]}"
        assert not ids or 2 in ids, shown  # the leak is what is under test
        assert res.success is False and rec.get("unproven") is not True, shown
        assert "Source filter not honoured" in str(res.error or rec.get("message")), shown
    finally:
        x(s, f"DROP TABLE IF EXISTS {q(s, src)}")
        live.pg(f"DROP DOMAIN IF EXISTS {dom}")


def test_redshift_is_judged_by_the_writer_and_says_so():
    from src.transfer.filter_kept_sql import kept_when_written

    summary = {"source_filter": {"column": "ts", "op": "gt", "value": BOUND}}
    kept = kept_when_written(summary, [("ts", "ts")], "redshift", ("redshift", {"host": "x", "database": "d"}, "t"))
    assert kept is not None and kept.by == "writer_evaluator"


def test_a_raising_judge_is_counted_not_answered():
    from src.transfer.filter_kept_sql import KeptWhenWritten

    def boom(row):
        raise LookupError("filter column not in the source catalog")

    kept = KeptWhenWritten(boom, "source_sql")
    assert kept({"ts": "x"}) is None and kept({"ts": "y"}) is None
    assert kept.raised == 2 and kept.error == "LookupError"
    assert KeptWhenWritten(lambda r: False, "source_sql")({"ts": "x"}) is False
