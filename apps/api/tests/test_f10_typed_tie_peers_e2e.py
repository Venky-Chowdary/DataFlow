"""5c round 5 — the value compare at the watermark on real column types.

HIGH-E: the stored copy of a tie peer was read through SQLAlchemy, whose MySQL
DOUBLE is ``asdecimal=True`` with scale 10: 3.141592653589793 came back as
Decimal('3.1415926536'), the unchanged peer read as an edit, and every later
run of the route was refused ("Boundary row k=3 changed ..."). Float columns
are now read as the driver returns them; DECIMAL keeps its scale.

MED-F: the transform proof compared a left-out peer with its stored copy by
its own rule, which kept CHAR(n) padding ('abc   ' vs 'abc') while the write
side folds it: the run was marked failed after it had written. Both sides now
use one helper (``stream_boundary_keyed.boundary_cell``).

Every type also keeps refusing a real edit at the mark.
"""

from __future__ import annotations

import uuid
from typing import Any

import pytest

from tests import w2dat_live as live
from tests.helpers.d359_ia_chain_scenario import request

pytestmark = pytest.mark.timeout(900)

MARK = "2026-11-01 10:03:00"
CURS = ["2026-11-01 10:01:00", "2026-11-01 10:02:00", MARK, MARK, "2026-11-01 10:00:00", MARK]
COLS = ["k", "name", "note", "updated_at", "x"]

# (source side, source ddl, destination side, values k=1..6, edited value for k=4)
DOUBLES = [0.1, 1e-7, 3.141592653589793, 1e20, -0.5, 0.30000000000000004]
FLOATS = [0.1, 1.5, 3.3, 123.456, 1e-5, -2.2]
CHARS = ["ab", "x", "abc", "q", "", "zz"]
CASES: dict[str, tuple[str, str, str, list[Any], Any]] = {
    "double_my_to_my": ("my", "DOUBLE", "my", DOUBLES, 1.1e20),
    "double_my_to_pg": ("my", "DOUBLE", "pg", DOUBLES, 1.1e20),
    "double_pg_to_my": ("pg", "double precision", "my", DOUBLES, 1.1e20),
    "double_pg_to_pg": ("pg", "double precision", "pg", DOUBLES, 1.1e20),
    "float_my_to_my": ("my", "FLOAT", "my", FLOATS, 123.5),
    "float_my_to_pg": ("my", "FLOAT", "pg", FLOATS, 123.5),
    "real_pg_to_my": ("pg", "real", "my", FLOATS, 123.5),
    "real_pg_to_pg": ("pg", "real", "pg", FLOATS, 123.5),
    "char6_my_to_pg": ("my", "CHAR(6)", "pg", CHARS, "qq"),
    "char6_pg_to_my": ("pg", "char(6)", "my", CHARS, "qq"),
    "char6_pg_to_pg": ("pg", "char(6)", "pg", CHARS, "qq"),
}


def _q(side: str, t: str) -> str:
    return f'public."{t}"' if side == "pg" else f"`{t}`"


def _x(side: str, sql: str, p: Any = None) -> list[tuple]:
    return (live.pg if side == "pg" else live.my)(sql, p)


def _ep(side: str, t: str) -> Any:
    return live.ep_pg(t) if side == "pg" else live.ep_my(t)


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

    return UniversalTransferEngine().execute_tracked(req, "f10" + uuid.uuid4().hex[:16])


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
        (live.drop_pg if side == "pg" else live.drop_my)(name)


def _seed(s: str, src: str, ddl: str, vals: list[Any]) -> None:
    cur = "timestamp" if s == "pg" else "datetime"
    _x(s, f"CREATE TABLE {_q(s, src)} (k int PRIMARY KEY, name varchar(40), note varchar(40), "
          f"updated_at {cur} NOT NULL, x {ddl})")
    for i in range(6):
        _x(s, f"INSERT INTO {_q(s, src)} VALUES (%s,%s,%s,%s,%s)", (i + 1, f" N{i + 1} ", f"n{i + 1}", CURS[i], vals[i]))


def _second(tables: Any, case: str, *, recipe: bool, edit: bool) -> tuple[Any, list[tuple], str, str]:
    s, ddl, d, vals, new = CASES[case]
    src, dst = tables(s, "f10s"), tables(d, "f10d")
    _seed(s, src, ddl, vals)
    first = _run(_req(s, d, src, dst, recipe=recipe))
    assert first.success, first.error
    if edit:
        _x(s, f"UPDATE {_q(s, src)} SET x = %s WHERE k = 4", (new,))
    _x(s, f"INSERT INTO {_q(s, src)} VALUES (%s,%s,%s,%s,%s)", (7, " N7 ", "n7", "2026-11-01 10:05:00", vals[0]))
    second = _run(_req(s, d, src, dst, recipe=recipe))
    counts = [tuple(r) for r in _x(d, f"SELECT k, count(*) FROM {_q(d, dst)} GROUP BY k ORDER BY k")]
    return second, counts, src, dst


FLOAT_CASES = sorted(c for c in CASES if not c.startswith("char"))
CHAR_CASES = sorted(c for c in CASES if c.startswith("char"))


@pytest.mark.parametrize("recipe", [True, False], ids=["recipe", "plain"])
@pytest.mark.parametrize("case", FLOAT_CASES)
def test_an_unchanged_float_peer_at_the_mark_is_not_an_edit(tables, case, recipe):
    second, counts, _s, _d = _second(tables, case, recipe=recipe, edit=False)
    rec = second.reconciliation or {}
    assert second.success, second.error
    assert rec.get("verification_verdict") != "failed", rec.get("message")
    assert counts == [(i, 1) for i in (1, 2, 3, 4, 5, 6, 7)], counts
    if recipe:
        assert (rec.get("transform_applied") or {}).get("status") == "verified", rec.get("transform_applied")


@pytest.mark.parametrize("case", CHAR_CASES)
def test_unchanged_char_peers_verify_on_a_recipe_route(tables, case):
    second, counts, _s, _d = _second(tables, case, recipe=True, edit=False)
    rec = second.reconciliation or {}
    assert second.success, second.error
    assert counts == [(i, 1) for i in (1, 2, 3, 4, 5, 6, 7)], counts
    proof = rec.get("transform_applied") or {}
    assert proof.get("status") == "verified", proof
    assert rec.get("verification_verdict") != "failed", rec.get("message")


@pytest.mark.parametrize("case", sorted(CASES))
def test_an_edit_at_the_mark_is_still_refused_for_every_type(tables, case):
    second, counts, _s, _d = _second(tables, case, recipe=case.startswith("char"), edit=True)
    assert not second.success, f"{case}: the edit to k=4 was dropped"
    assert "Boundary row k=4 changed at the watermark instant" in str(second.error), second.error


# --- LOW: trust and batch undo -------------------------------------------------------------


@pytest.mark.parametrize("status", ["unverified", "unmeasured"])
def test_an_unproven_watermark_boundary_never_grades_ok(status):
    from services.job_trust import compute_job_trust

    trust = compute_job_trust({
        "status": "completed", "records_processed": 10, "rejected_rows": 0, "coerced_null_rows": 0,
        "reconciliation": {
            "passed": True, "verification_verdict": "partial", "checksum_scope": "whole_table_not_comparable",
            "boundary_check": {"status": status, "reason": "k=3 left out unverified"},
            "message": "Append row count matched (not a verdict).",
        },
    })
    assert trust["tone"] != "ok" and trust["score"] <= 79, trust
    note = next(f for f in trust["factors"] if f["id"] == "reconcile").get("note") or ""
    assert "winner-ordering" not in note and "watermark" in note, note


def test_batch_undo_puts_back_the_whole_pre_run_metadata():
    from types import SimpleNamespace

    from services.batch_undo import restore_route_watermark_after_undo
    from services.sync_cursor import get_watermark_record, set_watermark
    from src.transfer.stream_commit_window import _restore_point, _stored_metadata

    ck = f"f10-undo-{uuid.uuid4().hex[:12]}"
    pre = {"cursor_column": "updated_at", "tiebreak_column": "k", "runs_since_key_census": 3,
           "boundary_columns": {"watermark": "10", "columns": ["k", "name"]}}
    set_watermark(ck, "10", metadata=pre)
    cfg = SimpleNamespace(commit_window=None, route_boundary_columns=dict(pre["boundary_columns"]),
                          route_watermark_metadata=_stored_metadata(ck))
    point = _restore_point(cfg, ck, "10")
    set_watermark(ck, "40", metadata={"cursor_column": "updated_at", "runs_since_key_census": 4,
                                      "boundary_columns": {"watermark": "40", "columns": ["k"]}})
    restore_route_watermark_after_undo({"partial_batch_undo": "restored", "watermark_restore_point": point})
    value, meta = get_watermark_record(ck)
    assert value == "10"
    for key, want in pre.items():
        assert meta.get(key) == want, (key, meta)
