"""Round 12 finding 6 — a writer leak cannot vouch for itself.

A landed row the source's own WHERE does not keep is explained as "left the
filter after the write" only when its filter cell changed at the source and
its written copy passed the filter. That last check ran the writer's own
Python evaluator: a writer that misjudged the filter, on a row whose filter
cell then also changed at the source, was excused by the very evaluator that
leaked it. The written copy is now judged by the source database (PostgreSQL:
the copy's cells typed as the source table declares them, the same compiled
predicate).

The leak is forced as in round 11: the typed comparison is switched off, so
the boundary row ``ts = bound`` passes ``ts > bound`` and is written. After
the write, before the proof reads the source, its ``ts`` moves earlier (still
not kept): the filter cell "changed", and the writer's evaluator says the
written copy passed.
"""

from __future__ import annotations

import uuid

import pytest

from tests import w2dat_live as live
from tests.helpers.r10_live_pair import pair, q, x  # noqa: F401

pytestmark = pytest.mark.timeout(900)

MODES = ["upsert", "full_refresh_overwrite", "incremental_append"]
BOUND = "2026-01-02 00:00:00"


def _run(s, d, src, dst, mode):
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import TransferRequest
    from tests.helpers.r10_live_pair import ep

    maps = [{"source": c, "target": c, "approved": True, "confidence": 0.99} for c in ("id", "name", "ts", "upd")]
    sc = {"name": src, "primary_key": ["id"], "sync_mode": mode, "selected": True}
    if mode == "incremental_append":
        sc.update(cursor_field="upd", cursor_semantics="modification_timestamp")
    r = TransferRequest(source=ep(s, src), destination=ep(d, dst), mappings=maps, sync_mode=mode,
                        validation_mode="strict", source_filter={"column": "ts", "op": "gt", "value": BOUND},
                        stream_contracts=[sc])
    return UniversalTransferEngine().execute_tracked(r, "r12k" + uuid.uuid4().hex[:12])


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("pair_name", ["pg-pg", "pg-my"])
def test_a_leaked_row_whose_cell_changed_after_the_write_is_not_explained(pair, monkeypatch, pair_name, mode):  # noqa: F811
    import services.row_filter_typed as typed
    import src.transfer.reconcile_step as rs

    s, d = pair_name.split("-")
    u = live.uid()
    src, dst = f"r12ks_{u}", f"r12kd_{u}"
    pair["drop"] += [(s, src), (d, dst)]
    x(s, f"CREATE TABLE {q(s, src)} (id int PRIMARY KEY, name varchar(40), ts timestamp, upd timestamp NOT NULL)")
    for i, t in ((1, "2026-01-01 12:00:00"), (2, BOUND), (3, "2026-01-02 05:00:00"), (4, "2026-01-03 00:00:00")):
        x(s, f"INSERT INTO {q(s, src)} VALUES (%s,%s,%s,%s)", (i, f"n{i}", t, f"2026-11-01 10:0{i}:00"))
    monkeypatch.setattr(typed, "typed_compare", lambda *a, **k: None)
    real = rs._read_verify_rows
    moved = []

    def after_the_write(*a, **k):
        if not moved:  # the source moves once, after the write and before the proof reads it
            x(s, f"UPDATE {q(s, src)} SET ts = %s WHERE id = 2", ("2026-01-01 23:00:00",))
            moved.append(True)
        return real(*a, **k)

    monkeypatch.setattr(rs, "_read_verify_rows", after_the_write)
    res = _run(s, d, src, dst, mode)
    rec = res.reconciliation or {}
    try:
        ids = [int(r[0]) for r in x(d, f"SELECT id FROM {q(d, dst)} ORDER BY id")]
    except Exception:  # noqa: BLE001 - a failed first load drops its table
        ids = []
    shown = f"success={res.success} verdict={rec.get('verification_verdict')} ids={ids} drift={rec.get('filtered_reread_drift')} err={str(res.error)[:300]}"
    assert moved, shown
    assert not ids or 2 in ids, shown  # the leak is what is under test
    assert res.success is False, shown
    assert rec.get("verification_verdict") != "verified", shown
    assert not (rec.get("filtered_reread_drift") or {}).get("left_filter"), shown


def test_a_source_with_no_where_names_who_judged(monkeypatch):
    """Where the source takes no WHERE the writer's evaluator still judges, and the verdict says so."""
    from src.transfer.filter_kept_sql import KeptWhenWritten
    from src.transfer.reconcile_step import _note_kept_judge

    report = {"message": "Verified.", "filtered_reread_drift": {"left_filter": 2}}
    _note_kept_judge(report, KeptWhenWritten(lambda r: True, "writer_evaluator"))
    assert report["filtered_reread_drift"]["left_filter_judged_by"] == "writer_evaluator"
    assert "judged by the writer's own filter evaluator" in report["message"]
    report = {"message": "Verified.", "filtered_reread_drift": {"left_filter": 2}}
    _note_kept_judge(report, KeptWhenWritten(lambda r: True, "source_sql"))
    assert report["message"] == "Verified." and report["filtered_reread_drift"]["left_filter_judged_by"] == "source_sql"


def test_the_source_judges_a_written_copy_by_its_declared_types(monkeypatch, tmp_path):
    """``ts > bound`` is false to PostgreSQL for the bound itself, whatever spelling the copy has."""
    import services.row_filter_typed as typed
    from src.transfer.filter_kept_sql import kept_when_written
    from tests.r4_route_harness import isolate

    live.need_pg()
    isolate(tmp_path, monkeypatch)
    t = f"r12kj_{live.uid()}"
    live.pg(f'CREATE TABLE public."{t}" (id int PRIMARY KEY, ts timestamp)')
    try:
        monkeypatch.setattr(typed, "typed_compare", lambda *a, **k: None)
        summary = {"source_filter": {"column": "ts", "op": "gt", "value": BOUND}}
        from src.transfer.adapters import resolve_connector_config

        cfg = resolve_connector_config(live.ep_pg(t))
        kept = kept_when_written(summary, [("ts", "ts")], "postgresql", ("postgresql", cfg, t))
        py = kept_when_written(summary, [("ts", "ts")], "postgresql")
        try:
            assert kept.by == "source_sql" and py.by == "writer_evaluator"
            assert py({"ts": "2026-01-02T00:00:00"}) is True  # the misjudgement under test
            assert kept({"ts": "2026-01-02T00:00:00"}) is False and kept({"ts": "2026-01-03 00:00:00"}) is True
            assert kept({"ts": None}) is False
        finally:
            kept.close()
    finally:
        live.drop_pg(t)
