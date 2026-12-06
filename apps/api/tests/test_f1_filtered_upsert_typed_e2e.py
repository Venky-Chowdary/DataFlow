"""F1 end to end — a filtered upsert writes the rows SQL's WHERE keeps, and says so.

Live PostgreSQL -> PostgreSQL through ``execute_tracked``. Before F1, ``ts gt
'2026-01-02 00:00:00'`` also wrote the row whose ``ts`` equals the bound (its
ISO text ``2026-01-02T00:00:00`` sorts after the literal) and ``ts lte <bound>``
wrote nothing; every run said "verified". The verification ladder's source
re-read now runs the filter in the source's own WHERE, so a writer that keeps
a row SQL does not is caught by the proof, not repeated by it.
"""

from __future__ import annotations

import uuid
from typing import Any

import pytest

from tests import w2dat_live as live

pytestmark = pytest.mark.timeout(600)

ALL = ["id", "name", "qty", "ts", "tstz", "flag", "amount"]


@pytest.fixture()
def route(tmp_path, monkeypatch):
    from tests.r4_route_harness import isolate

    live.need_pg()
    isolate(tmp_path, monkeypatch)
    u = live.uid()
    src, dst = f"f1e_s_{u}", f"f1e_d_{u}"
    live.pg(f'CREATE TABLE public."{src}" (id int PRIMARY KEY, name varchar(40), qty int, '
            "ts timestamp, tstz timestamptz, flag boolean, amount numeric(12,2))")
    for i in range(1, 11):
        live.pg(f'INSERT INTO public."{src}" VALUES (%s,%s,%s,%s,%s,%s,%s)',
                (i, f"Name{i}", None if i == 4 else i * 10, f"2026-01-01 10:{i:02d}:00.123456",
                 f"2026-01-01 10:{i:02d}:00+00", i % 2 == 0, f"{i}.50"))
    yield src, dst
    live.drop_pg(src, dst)


def _run(src: str, dst: str, source_filter: dict, cols: list[str]) -> Any:
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import TransferRequest

    mappings = []
    for c in ALL:
        m = {"source": c, "target": c, "approved": True, "confidence": 0.99}
        if c not in cols:
            m.update(transform="omit", transform_override=True)
        mappings.append(m)
    req = TransferRequest(
        source=live.ep_pg(src), destination=live.ep_pg(dst), mappings=mappings,
        sync_mode="upsert", validation_mode="strict", source_filter=source_filter,
        stream_contracts=[{"name": src, "primary_key": ["id"], "sync_mode": "upsert", "selected": True}],
    )
    return UniversalTransferEngine().execute_tracked(req, "f1e" + uuid.uuid4().hex[:16])


def _sql_keep(src: str, spec: dict[str, Any]) -> list[int]:
    from services.cdc_snapshot_filter import compile_snapshot_filter_sql, normalize_snapshot_filter

    where, params = compile_snapshot_filter_sql(normalize_snapshot_filter(spec), dialect="postgresql")
    return [r[0] for r in live.pg(f'SELECT id FROM public."{src}" WHERE {where} ORDER BY id', tuple(params))]


def _ids(dst: str) -> list[int]:
    return [r[0] for r in live.pg(f'SELECT id FROM public."{dst}" ORDER BY id')]


CASES = {
    "ts_gt": ({"column": "ts", "op": "gt", "value": "2026-01-01 10:05:00.123456"}, ALL),
    "ts_lte": ({"column": "ts", "op": "lte", "value": "2026-01-01 10:05:00.123456"}, ALL),
    "tstz_gte": ({"column": "tstz", "op": "gte", "value": "2026-01-01 10:05:00+00"}, ALL),
    "flag_eq": ({"column": "flag", "op": "eq", "value": True}, ALL),
    "amount_gt": ({"column": "amount", "op": "gt", "value": "5.5"}, ALL),
    "qty_not_written": ({"column": "qty", "op": "is_not_null"}, ["id", "name", "ts"]),
    "qty_upper_case": ({"column": "QTY", "op": "is_not_null"}, ALL),
}


@pytest.mark.parametrize("case", sorted(CASES))
def test_filtered_upsert_writes_what_sql_keeps_and_reruns_green(route, case):
    src, dst = route
    spec, cols = CASES[case]
    want = _sql_keep(src, {**spec, "column": spec["column"].lower()})
    for n in (1, 2):
        result = _run(src, dst, spec, cols)
        assert result.success, f"run {n}: {result.error}"
        assert (result.reconciliation or {}).get("verification_verdict") == "verified", result.reconciliation
        assert _ids(dst) == want, (n, _ids(dst), want)


def test_the_boundary_row_does_not_leak_past_a_timestamp_filter(tmp_path, monkeypatch):
    """SQL: ts > '2026-01-02 00:00:00' keeps ids 3 and 4, never id 2 (ts equals the bound)."""
    from tests.r4_route_harness import isolate

    live.need_pg()
    isolate(tmp_path, monkeypatch)
    u = live.uid()
    src, dst = f"f1b_s_{u}", f"f1b_d_{u}"
    try:
        _boundary_table(src)
        spec = {"column": "ts", "op": "gt", "value": "2026-01-02 00:00:00"}
        for n in (1, 2):
            r = _run_plain(src, dst, spec)
            assert r.success, (n, r.error)
            assert _ids(dst) == [3, 4] == _sql_keep(src, spec)
    finally:
        live.drop_pg(src, dst)


def test_a_writer_that_keeps_a_row_sql_does_not_is_caught_by_the_pushed_down_reread(tmp_path, monkeypatch):
    """Verification independence: the ladder asks the source's WHERE, not the writer's evaluator.

    The writer's typed comparison is switched off (the pre-F1 text compare), so
    it writes the boundary row id 2. The ladder re-read filters in SQL, finds a
    destination row the filtered source does not hold, and the run fails.
    """
    import services.row_filter_typed as typed
    from tests.r4_route_harness import isolate

    live.need_pg()
    isolate(tmp_path, monkeypatch)
    u = live.uid()
    src, dst = f"f1i_s_{u}", f"f1i_d_{u}"
    try:
        _boundary_table(src)
        monkeypatch.setattr(typed, "typed_compare", lambda *a, **k: None)
        r = _run_plain(src, dst, {"column": "ts", "op": "gt", "value": "2026-01-02 00:00:00"})
        assert not r.success, "a row the source's WHERE does not keep was verified"
        assert "Source filter not honoured" in str(r.error), r.error
        assert "id = 2" in str(r.error), r.error
        # The run created the table, so the failed write is gone, not kept green.
        assert not live.pg("SELECT to_regclass(%s)", (f'public."{dst}"',))[0][0]
    finally:
        live.drop_pg(src, dst)


def _boundary_table(src: str) -> None:
    live.pg(f'CREATE TABLE public."{src}" (id int PRIMARY KEY, name varchar(40), ts timestamp)')
    for i, t in ((1, "2026-01-01 12:00:00"), (2, "2026-01-02 00:00:00"), (3, "2026-01-02 05:00:00"),
                 (4, "2026-01-03 00:00:00")):
        live.pg(f'INSERT INTO public."{src}" VALUES (%s,%s,%s)', (i, f"n{i}", t))


def _run_plain(src: str, dst: str, spec: dict[str, Any]) -> Any:
    from src.transfer.engine import UniversalTransferEngine
    from src.transfer.models import TransferRequest

    req = TransferRequest(
        source=live.ep_pg(src), destination=live.ep_pg(dst),
        mappings=[{"source": c, "target": c, "approved": True, "confidence": 0.99} for c in ("id", "name", "ts")],
        sync_mode="upsert", validation_mode="strict", source_filter=spec,
        stream_contracts=[{"name": src, "primary_key": ["id"], "sync_mode": "upsert", "selected": True}],
    )
    return UniversalTransferEngine().execute_tracked(req, "f1b" + uuid.uuid4().hex[:16])


def test_a_literal_the_column_cannot_hold_fails_the_run_before_writing(route):
    src, dst = route
    r = _run(src, dst, {"column": "ts", "op": "gt", "value": "next tuesday"}, ALL)
    assert not r.success
    assert "is not a timestamp" in str(r.error), r.error
    assert not live.pg("SELECT to_regclass(%s)", (f'public."{dst}"',))[0][0]
