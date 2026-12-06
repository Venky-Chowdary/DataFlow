"""5c round 4 — the tie group on overlap-reread engines, and marks without a column record.

HIGH-C: MySQL, MariaDB, SQL Server and Oracle sources read through the
commit-safe overlap window (``overlap_reread``). Its re-read dedupe
recognised the tie group at the stored mark by (cursor, key) alone, so an
edit made at the watermark instant without moving the cursor was dropped
every run: green, with the old value at the destination. The tie group now
goes through the same check as every other engine (``_keyed_landed``: a
stored copy lands the peer only when it also holds its values).

MED-D: a route whose watermark was written before ``boundary_columns``
existed counts every column as gained, so a NULL -> value edit at the instant
matched the stored NULL and was dropped (recipe routes: "verified"). Such a
peer is now named — the proof is "unverifiable" and the run's verdict
"partial", with the keys — never dropped silently, and never refused.

LOW: a batch undo puts the pre-run mark back with its column record.
"""

from __future__ import annotations

import uuid
from typing import Any

import pytest

from tests import w2dat_live as live
from tests.helpers.d359_ia_chain_scenario import request, ts

pytestmark = pytest.mark.timeout(900)

COLS = ["k", "name", "note", "updated_at", "v"]


def _q(side: str, t: str) -> str:
    return f'public."{t}"' if side == "pg" else f"`{t}`"


def _x(side: str, sql: str, p: Any = None) -> list[tuple]:
    return (live.pg if side == "pg" else live.my)(sql, p)


def _ep(side: str, t: str) -> Any:
    return live.ep_pg(t) if side == "pg" else live.ep_my(t)


def _drop(side: str, t: str) -> None:
    (live.drop_pg if side == "pg" else live.drop_my)(t)


def _req(s: str, d: str, src: str, dst: str, *, recipe: bool) -> Any:
    r = request(_ep(s, src), _ep(d, dst), src, mappings_cols=COLS)
    r.stream_contracts[0]["primary_key"] = ["k"]
    if not recipe:
        r.shape_recipe = None
        r.approved_shape_recipe_hash = None
        for m in r.mappings:
            m.pop("transform", None)
            m.pop("transform_override", None)
    return r


def _run(req: Any) -> Any:
    from src.transfer.engine import UniversalTransferEngine

    return UniversalTransferEngine().execute_tracked(req, "f8" + uuid.uuid4().hex[:16])


@pytest.fixture()
def tables(tmp_path, monkeypatch):
    from tests.r4_route_harness import isolate

    live.need_pg()
    live.need_mysql()
    isolate(tmp_path, monkeypatch)
    made: list[tuple[str, str]] = []

    def make(side: str, prefix: str) -> str:
        name = f"{prefix}_{live.uid()}"
        made.append((side, name))
        return name

    yield make
    for side, name in made:
        _drop(side, name)


def _seed(s: str, src: str, cddl: str, cur: Any) -> None:
    _x(s, f"CREATE TABLE {_q(s, src)} (k int PRIMARY KEY, name varchar(40), note varchar(40), "
          f"updated_at {cddl} NOT NULL, v int)")
    for i in (1, 2, 3):
        _x(s, f"INSERT INTO {_q(s, src)} VALUES (%s,%s,%s,%s,%s)",
           (i, f" N{i} ", f"n{i}", cur(i), None if i == 3 else i))


def _k3(d: str, dst: str) -> list[tuple]:
    return [tuple(r) for r in _x(d, f"SELECT k, v FROM {_q(d, dst)} WHERE k = 3")]


EDITS = {
    "name": "UPDATE {t} SET name = ' CHANGED ' WHERE k = 3",
    "v_null_to_value": "UPDATE {t} SET v = 7 WHERE k = 3",
}


# --- HIGH-C: a MariaDB source (overlap_reread) --------------------------------------------


@pytest.mark.parametrize("edit", sorted(EDITS))
@pytest.mark.parametrize("recipe", [True, False], ids=["recipe", "plain"])
@pytest.mark.parametrize("dst_side", ["pg", "my"])
def test_mariadb_source_edit_at_the_watermark_instant_is_never_dropped_green(tables, edit, recipe, dst_side):
    src, dst = tables("my", "f8ys"), tables(dst_side, "f8yd")
    _seed("my", src, "datetime", ts)
    first = _run(_req("my", dst_side, src, dst, recipe=recipe))
    assert first.success, first.error
    assert (first.destination_summary or {}).get("commit_safe_window", {}).get("strategy") == "overlap_reread"
    _x("my", EDITS[edit].replace("{t}", _q("my", src)))
    _x("my", f"INSERT INTO {_q('my', src)} VALUES (%s,%s,%s,%s,%s)", (5, " N5 ", "n5", ts(5), 5))
    second = _run(_req("my", dst_side, src, dst, recipe=recipe))
    rec = second.reconciliation or {}
    assert not second.success, (
        f"the edit to k=3 was dropped green: verdict {rec.get('verification_verdict')} k3 {_k3(dst_side, dst)}"
    )
    assert "Boundary row k=3 changed at the watermark instant" in str(second.error), second.error
    assert _k3(dst_side, dst) == [(3, None)]  # nothing written past the refusal


@pytest.mark.parametrize("recipe", [True, False], ids=["recipe", "plain"])
@pytest.mark.parametrize("dst_side", ["pg", "my"])
def test_mariadb_source_unchanged_tie_peer_lands_once_and_verifies(tables, recipe, dst_side):
    """The guard: an unchanged peer at the mark is still left out, once, green."""
    src, dst = tables("my", "f8zs"), tables(dst_side, "f8zd")
    _seed("my", src, "datetime", ts)
    assert _run(_req("my", dst_side, src, dst, recipe=recipe)).success
    _x("my", f"INSERT INTO {_q('my', src)} VALUES (%s,%s,%s,%s,%s)", (5, " N5 ", "n5", ts(5), 5))
    second = _run(_req("my", dst_side, src, dst, recipe=recipe))
    rec = second.reconciliation or {}
    assert second.success, second.error
    assert rec.get("verification_verdict") != "failed", rec
    assert not rec.get("boundary_duplicates"), rec.get("boundary_duplicates")
    tie = (second.destination_summary or {}).get("incremental_boundary_tie") or {}
    assert tie.get("mode") == "keyed" and "v" in (tie.get("match_columns") or []), tie
    counts = _x(dst_side, f"SELECT k, count(*) FROM {_q(dst_side, dst)} GROUP BY k ORDER BY k")
    assert [tuple(r) for r in counts] == [(1, 1), (2, 1), (3, 1), (5, 1)]
    if recipe:
        proof = rec.get("transform_applied") or {}
        assert proof.get("status") == "verified", proof


# --- MED-D: a mark written before the column record ---------------------------------------

CURSORS = {
    "pg_timestamp": ("pg", "timestamp", lambda i: f"2026-11-01 10:{i:02d}:00"),
    "pg_timestamptz": ("pg", "timestamptz", lambda i: f"2026-11-01 10:{i:02d}:00+05:30"),
    "pg_date": ("pg", "date", lambda i: f"2026-11-{i:02d}"),
    "pg_bigint": ("pg", "bigint", lambda i: i * 10),
    "pg_numeric": ("pg", "numeric(12,3)", lambda i: f"{i}.500"),
    "pg_varchar": ("pg", "varchar(30)", lambda i: f"v{i:04d}"),
    "my_datetime": ("my", "datetime", lambda i: f"2026-11-01 10:{i:02d}:00"),
}


def _legacy_first_run(monkeypatch, req: Any) -> Any:
    """A first run that writes its mark the way it was written before the record."""
    import src.transfer.stream_boundary_keyed as kb

    orig = kb.boundary_columns_record
    monkeypatch.setattr(kb, "boundary_columns_record", lambda cfg, final: {})
    try:
        return _run(req)
    finally:
        monkeypatch.setattr(kb, "boundary_columns_record", orig)


@pytest.mark.parametrize("recipe", [True, False], ids=["recipe", "plain"])
@pytest.mark.parametrize("cursor", sorted(CURSORS))
def test_legacy_mark_null_to_value_edit_is_named_not_verified(tables, monkeypatch, cursor, recipe):
    s, cddl, cur = CURSORS[cursor]
    src, dst = tables(s, "f8ls"), tables("pg", "f8ld")
    _seed(s, src, cddl, cur)
    first = _legacy_first_run(monkeypatch, _req(s, "pg", src, dst, recipe=recipe))
    assert first.success, first.error
    _x(s, f"UPDATE {_q(s, src)} SET v = 7 WHERE k = 3")
    _x(s, f"INSERT INTO {_q(s, src)} VALUES (%s,%s,%s,%s,%s)", (5, " N5 ", "n5", cur(5), 5))
    second = _run(_req(s, "pg", src, dst, recipe=recipe))
    rec = second.reconciliation or {}
    assert second.success, f"a NULL on a legacy mark is ambiguous, not refused: {second.error}"
    assert rec.get("verification_verdict") not in ("verified", None), rec.get("verification_verdict")
    assert rec.get("verification_verdict") == "partial", rec.get("verification_verdict")
    check = rec.get("boundary_check") or {}
    assert check.get("status") == "unverified", check
    assert [str(k.get("k")) for k in check.get("keys") or []] == ["3"], check
    assert "k=3" in str(rec.get("message")), rec.get("message")
    if recipe:
        proof = rec.get("transform_applied") or {}
        assert proof.get("status") == "unverifiable", proof
        assert proof.get("earlier_boundary_keys_unverified") == ["3"], proof


@pytest.mark.parametrize("recipe", [True, False], ids=["recipe", "plain"])
def test_legacy_mark_unchanged_null_peer_still_verifies(tables, monkeypatch, recipe):
    """The guard: the stored NULL is still NULL at the source — nothing to name."""
    s, cddl, cur = CURSORS["pg_timestamp"]
    src, dst = tables(s, "f8gs"), tables("pg", "f8gd")
    _seed(s, src, cddl, cur)
    assert _legacy_first_run(monkeypatch, _req(s, "pg", src, dst, recipe=recipe)).success
    _x(s, f"INSERT INTO {_q(s, src)} VALUES (%s,%s,%s,%s,%s)", (5, " N5 ", "n5", cur(5), 5))
    second = _run(_req(s, "pg", src, dst, recipe=recipe))
    rec = second.reconciliation or {}
    assert second.success, second.error
    assert (rec.get("boundary_check") or {}).get("status") != "unverified", rec.get("boundary_check")
    if recipe:
        assert (rec.get("transform_applied") or {}).get("status") == "verified", rec.get("transform_applied")


def test_recorded_mark_null_to_value_edit_is_still_refused(tables):
    """With the record, v was a column the seed copy held: its NULL is a value, the edit is caught."""
    s, cddl, cur = CURSORS["pg_timestamp"]
    src, dst = tables(s, "f8rs"), tables("pg", "f8rd")
    _seed(s, src, cddl, cur)
    assert _run(_req(s, "pg", src, dst, recipe=False)).success
    _x(s, f"UPDATE {_q(s, src)} SET v = 7 WHERE k = 3")
    second = _run(_req(s, "pg", src, dst, recipe=False))
    assert not second.success
    assert "Boundary row k=3 changed at the watermark instant" in str(second.error), second.error


# --- LOW: batch undo keeps the pre-run mark's column record --------------------------------


def test_batch_undo_restores_the_pre_run_column_record():
    from types import SimpleNamespace

    from services.batch_undo import restore_route_watermark_after_undo
    from services.sync_cursor import get_watermark, get_watermark_record, set_watermark
    from src.transfer.stream_commit_window import _restore_point

    ck = f"f8-undo-{uuid.uuid4().hex[:12]}"
    pre = {"watermark": "10", "columns": ["k", "name"]}
    set_watermark(ck, "10", metadata={"boundary_columns": pre})
    cfg = SimpleNamespace(commit_window=None, route_boundary_columns=dict(pre))
    point = _restore_point(cfg, ck, "10")
    set_watermark(ck, "40", metadata={"boundary_columns": {"watermark": "40", "columns": ["k", "name", "tier"]}})
    note = restore_route_watermark_after_undo({"partial_batch_undo": "restored", "watermark_restore_point": point})
    assert get_watermark(ck) == "10", note
    assert get_watermark_record(ck)[1].get("boundary_columns") == pre, get_watermark_record(ck)
