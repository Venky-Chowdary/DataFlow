"""5c on the incremental COPY route — plain keyed incremental_append, default schema policy.

PostgreSQL -> PostgreSQL, PostgreSQL -> MariaDB and MariaDB -> MariaDB take
the engine COPY fast path for a plain route. Its staged insert left out a
row at the stored mark on its key alone (``boundary_append_insert_sql``), so
an edit made at the watermark instant without moving the cursor was dropped
with a "partial" run and the old value kept. The staged tie group is now
compared with the destination's copies under the row path's rule before the
insert: an edit is refused (nothing committed), an unchanged peer lands once
and the run stays green on COPY, a column added since the mark (NULL on the
stored copy) is not an edit, and a mark written before the column record
names the ambiguous peer "unverified" instead of verifying it.
"""

from __future__ import annotations

import uuid
from typing import Any

import pytest

from tests import w2dat_live as live
from tests.helpers.d359_ia_chain_scenario import request, ts

pytestmark = pytest.mark.timeout(900)

COLS = ["k", "name", "note", "updated_at", "v"]
PAIRS = {"pg_pg": ("pg", "pg"), "pg_my": ("pg", "my"), "my_my": ("my", "my")}


def _q(side: str, t: str) -> str:
    return f'public."{t}"' if side == "pg" else f"`{t}`"


def _x(side: str, sql: str, p: Any = None) -> list[tuple]:
    return (live.pg if side == "pg" else live.my)(sql, p)


def _ep(side: str, t: str) -> Any:
    return live.ep_pg(t) if side == "pg" else live.ep_my(t)


def _req(s: str, d: str, src: str, dst: str, cols: list[str] = COLS) -> Any:
    r = request(_ep(s, src), _ep(d, dst), src, mappings_cols=cols)
    r.stream_contracts[0]["primary_key"] = ["k"]
    r.schema_policy = "manual_review"  # the default: the route takes COPY
    r.shape_recipe = None
    r.approved_shape_recipe_hash = None
    for m in r.mappings:
        m.pop("transform", None)
        m.pop("transform_override", None)
    return r


@pytest.fixture()
def route(tmp_path, monkeypatch, request):
    """``(s, d, src, dst, copy_outcomes)``: the seeded source and a spy on the COPY attempt."""
    import src.transfer.stream as stream_mod
    from tests.r4_route_harness import isolate

    live.need_pg()
    live.need_mysql()
    isolate(tmp_path, monkeypatch)
    s, d = PAIRS[request.param]
    u = live.uid()
    src, dst = f"f9s_{u}", f"f9d_{u}"
    outcomes: list[str] = []
    real = stream_mod._try_copy_fast_path

    def spy(*a: Any, **k: Any) -> Any:
        try:
            out = real(*a, **k)
        except Exception as exc:
            outcomes.append(type(exc).__name__)
            raise
        outcomes.append("declined" if out is None else "used")
        return out

    monkeypatch.setattr(stream_mod, "_try_copy_fast_path", spy)
    cddl = "timestamp" if s == "pg" else "datetime"
    _x(s, f"CREATE TABLE {_q(s, src)} (k int PRIMARY KEY, name varchar(40), note varchar(40), "
          f"updated_at {cddl} NOT NULL, v int)")
    for i in (1, 2, 3):
        _x(s, f"INSERT INTO {_q(s, src)} VALUES (%s,%s,%s,%s,%s)", (i, f"N{i}", f"n{i}", ts(i), None if i == 3 else i))
    yield s, d, src, dst, outcomes
    (live.drop_pg if s == "pg" else live.drop_my)(src)
    (live.drop_pg if d == "pg" else live.drop_my)(dst)


def _run(req: Any) -> Any:
    from src.transfer.engine import UniversalTransferEngine

    return UniversalTransferEngine().execute_tracked(req, "f9" + uuid.uuid4().hex[:16])


def _first(route: Any, cols: list[str] = COLS) -> None:
    s, d, src, dst, outcomes = route
    first = _run(_req(s, d, src, dst, cols))
    assert first.success, first.error
    assert outcomes == ["used"], outcomes
    outcomes.clear()


def _arrive_k5(s: str, src: str) -> None:
    _x(s, f"INSERT INTO {_q(s, src)} (k, name, note, updated_at, v) VALUES (%s,%s,%s,%s,%s)",
       (5, "N5", "n5", ts(5), 5))


def _k3(d: str, dst: str) -> list[tuple]:
    return [tuple(r) for r in _x(d, f"SELECT k, name, v FROM {_q(d, dst)} WHERE k = 3")]


ALL = pytest.mark.parametrize("route", sorted(PAIRS), indirect=True)

EDITS = {
    "name": "UPDATE {t} SET name = 'CHANGED' WHERE k = 3",
    "v_null_to_value": "UPDATE {t} SET v = 7 WHERE k = 3",
    "name_case_only": "UPDATE {t} SET name = 'n3' WHERE k = 3",
    "name_trailing_space": "UPDATE {t} SET name = 'N3 ' WHERE k = 3",
}


@ALL
@pytest.mark.parametrize("edit", sorted(EDITS))
def test_an_edit_at_the_watermark_instant_is_refused_on_the_copy_route(route, edit):
    s, d, src, dst, outcomes = route
    _first(route)
    _x(s, EDITS[edit].replace("{t}", _q(s, src)))
    _arrive_k5(s, src)
    second = _run(_req(s, d, src, dst))
    assert outcomes == ["BoundaryRowChanged"], f"COPY {outcomes}; k3 {_k3(d, dst)}"
    assert not second.success, f"the edit to k=3 was dropped: {(second.reconciliation or {}).get('verification_verdict')}"
    assert "Boundary row k=3 changed at the watermark instant" in str(second.error), second.error
    assert _k3(d, dst) == [(3, "N3", None)]
    assert _x(d, f"SELECT count(*) FROM {_q(d, dst)} WHERE k = 5")[0][0] == 0  # nothing committed


@ALL
def test_an_unchanged_tie_peer_lands_once_and_the_run_stays_green_on_copy(route):
    s, d, src, dst, outcomes = route
    _first(route)
    _arrive_k5(s, src)
    second = _run(_req(s, d, src, dst))
    rec = second.reconciliation or {}
    summary = second.destination_summary or {}
    assert second.success, second.error
    assert outcomes == ["used"] and summary.get("copy_fast_path") == "used", outcomes
    # An append into existing rows is "partial" on either path (no whole-table digest); never failed, never unverified.
    assert rec.get("verification_verdict") != "failed", rec.get("verification_verdict")
    assert (rec.get("boundary_check") or {}).get("status") is None, rec.get("boundary_check")
    assert not rec.get("boundary_duplicates"), rec.get("boundary_duplicates")
    tie = summary.get("incremental_boundary_tie") or {}
    assert tie.get("write_path") == "copy" and tie.get("mode") == "keyed", tie
    assert [k.get("k") for k in tie.get("keys") or []] == ["3"], tie
    assert {"name", "note", "v"} <= set(tie.get("match_columns") or []), tie
    counts = _x(d, f"SELECT k, count(*) FROM {_q(d, dst)} GROUP BY k ORDER BY k")
    assert [tuple(r) for r in counts] == [(1, 1), (2, 1), (3, 1), (5, 1)]


@ALL
def test_add_column_default_at_the_mark_stays_green_on_copy(route):
    """A column the destination gained after the mark's rows: NULL on the stored copy is not an edit.

    The column is added by the engine (``propagate_columns``, the row path) with
    a peer at the mark, so the mark stays; the next run is a plain COPY run
    whose tie group holds k=3 (``tier`` NULL on its stored copy), k=4 and k=6.
    """
    s, d, src, dst, outcomes = route
    _first(route)
    _x(s, f"ALTER TABLE {_q(s, src)} ADD COLUMN tier int DEFAULT 1")
    _x(s, f"INSERT INTO {_q(s, src)} (k, name, note, updated_at, v, tier) VALUES (%s,%s,%s,%s,%s,%s)",
       (4, "N4", "n4", ts(3), 4, 4))
    evolve = _req(s, d, src, dst, [*COLS, "tier"])
    evolve.schema_policy = "propagate_columns"
    second = _run(evolve)
    assert second.success, second.error
    outcomes.clear()
    _x(s, f"INSERT INTO {_q(s, src)} (k, name, note, updated_at, v, tier) VALUES (%s,%s,%s,%s,%s,%s)",
       (6, "N6", "n6", ts(3), 6, 6))
    third = _run(_req(s, d, src, dst, [*COLS, "tier"]))
    rec = third.reconciliation or {}
    assert third.success, third.error
    assert outcomes == ["used"], outcomes
    assert rec.get("verification_verdict") != "failed", (rec.get("verification_verdict"), rec.get("message"))
    assert (rec.get("boundary_check") or {}).get("status") is None, rec.get("boundary_check")
    tie = (third.destination_summary or {}).get("incremental_boundary_tie") or {}
    assert tie.get("write_path") == "copy", tie
    assert tie.get("gained_columns") == ["tier"] and tie.get("boundary_columns_recorded") is True, tie
    counts = _x(d, f"SELECT k, count(*) FROM {_q(d, dst)} GROUP BY k ORDER BY k")
    assert [tuple(r) for r in counts] == [(1, 1), (2, 1), (3, 1), (4, 1), (6, 1)]


@ALL
def test_a_legacy_mark_names_a_null_to_value_peer_partial_on_copy(route, monkeypatch):
    import src.transfer.stream_boundary_keyed as kb

    s, d, src, dst, outcomes = route
    real = kb.boundary_columns_record
    monkeypatch.setattr(kb, "boundary_columns_record", lambda cfg, final: {})  # written before the record
    _first(route)
    monkeypatch.setattr(kb, "boundary_columns_record", real)
    _x(s, f"UPDATE {_q(s, src)} SET v = 7 WHERE k = 3")
    _arrive_k5(s, src)
    second = _run(_req(s, d, src, dst))
    rec = second.reconciliation or {}
    assert second.success, f"a NULL on a legacy mark is ambiguous, not refused: {second.error}"
    assert outcomes == ["used"], outcomes
    assert rec.get("verification_verdict") == "partial", rec.get("verification_verdict")
    check = rec.get("boundary_check") or {}
    assert check.get("status") == "unverified", check
    assert [k.get("k") for k in check.get("keys") or []] == ["3"], check


@ALL
@pytest.mark.parametrize("edit", sorted(EDITS))
def test_the_row_path_refuses_the_same_edits(route, edit):
    """Parity: the same edits on the row path (``propagate_columns`` declines COPY) are refused too."""
    s, d, src, dst, outcomes = route

    def row_req() -> Any:
        r = _req(s, d, src, dst)
        r.schema_policy = "propagate_columns"
        return r

    assert _run(row_req()).success
    _x(s, EDITS[edit].replace("{t}", _q(s, src)))
    _arrive_k5(s, src)
    second = _run(row_req())
    assert "used" not in outcomes, outcomes
    assert not second.success
    assert "Boundary row k=3 changed at the watermark instant" in str(second.error), second.error
