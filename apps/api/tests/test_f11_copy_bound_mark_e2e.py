"""The COPY route's boundary statements bind the stored mark and use the key index.

MEDIUM-2: the mark was written into the SQL as a text literal with ``'``
doubled. On MariaDB a backslash is an escape character, so a text cursor
whose mark holds one (``back\\slash``) never matched its own tie group:
the staged insert appended k=3, 4, 6 a second time and the tie check saw an
empty group, so an edit there was not refused either. The mark (and every
key) is now a bound parameter in the staged insert, the tie check and the
replay prune.

MEDIUM-1: cursor and key were matched NULL-safe (``IS NOT DISTINCT FROM``),
which PostgreSQL cannot serve from an index: one sequential scan of the
destination per staged tie row. They are plain ``=`` now (a row at the mark
has a cursor; a key is never NULL); the plans below must not scan the
destination once per row.
"""

from __future__ import annotations

import json
import uuid
from typing import Any

import pytest

from tests import w2dat_live as live
from tests.helpers.d359_ia_chain_scenario import request

pytestmark = pytest.mark.timeout(900)

MARKS = {
    "backslash": "back\\slash",
    "quote": "quote'q",
    "percent": "pct%s%%",
    "backslash_quote": "bs\\\\'q",
    "unicode": "uni✓é",
    # MariaDB reads ``\0`` in a literal as NUL. (A real control character in
    # source text is refused at preflight, before any boundary statement.)
    "nul_escape": "nul\\0adj",
}
PAIRS = {"my_my": ("my", "my"), "pg_pg": ("pg", "pg"), "pg_my": ("pg", "my")}
COLS = ["k", "name", "updated_at", "x"]


def _q(side: str, t: str) -> str:
    return f'public."{t}"' if side == "pg" else f"`{t}`"


def _x(side: str, sql: str, p: Any = None) -> list[tuple]:
    return (live.pg if side == "pg" else live.my)(sql, p)


def _ep(side: str, t: str) -> Any:
    return live.ep_pg(t) if side == "pg" else live.ep_my(t)


def _req(s: str, d: str, src: str, dst: str) -> Any:
    r = request(_ep(s, src), _ep(d, dst), src, mappings_cols=COLS)
    r.stream_contracts[0]["primary_key"] = ["k"]
    r.schema_policy = "manual_review"  # the default: the route takes COPY
    r.shape_recipe = None
    r.approved_shape_recipe_hash = None
    for m in r.mappings:
        m.pop("transform", None)
        m.pop("transform_override", None)
    return r


def _run(req: Any) -> Any:
    from src.transfer.engine import UniversalTransferEngine

    return UniversalTransferEngine().execute_tracked(req, "f11" + uuid.uuid4().hex[:16])


@pytest.fixture()
def route(tmp_path, monkeypatch):
    import src.transfer.stream as stream_mod
    from tests.r4_route_harness import isolate

    live.need_pg()
    live.need_mysql()
    isolate(tmp_path, monkeypatch)
    outcomes: list[str] = []
    made: list[tuple[str, str]] = []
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
    yield outcomes, made
    for side, name in made:
        (live.drop_pg if side == "pg" else live.drop_my)(name)


def _counts(d: str, dst: str) -> list[tuple]:
    return [tuple(r) for r in _x(d, f"SELECT k, count(*) FROM {_q(d, dst)} GROUP BY k ORDER BY k")]


@pytest.mark.parametrize("pair", sorted(PAIRS))
@pytest.mark.parametrize("mark", sorted(MARKS))
def test_a_text_mark_is_bound_its_tie_group_lands_once_and_an_edit_is_refused(route, pair, mark):
    outcomes, made = route
    s, d = PAIRS[pair]
    cur = MARKS[mark]
    u = live.uid()
    src, dst = f"f11s_{u}", f"f11d_{u}"
    made += [(s, src), (d, dst)]
    _x(s, f"CREATE TABLE {_q(s, src)} (k int PRIMARY KEY, name varchar(40), updated_at varchar(40) NOT NULL, x int)")
    marks = ["a0", "a1", cur, cur, "a0", cur]
    for i in range(6):
        _x(s, f"INSERT INTO {_q(s, src)} VALUES (%s,%s,%s,%s)", (i + 1, f"N{i + 1}", marks[i], i))
    first = _run(_req(s, d, src, dst))
    assert first.success, first.error
    assert outcomes == ["used"], outcomes
    outcomes.clear()
    # Run 2: nothing changed at the mark; a new row lands at the same mark (it stays).
    _x(s, f"INSERT INTO {_q(s, src)} VALUES (%s,%s,%s,%s)", (7, "N7", cur, 7))
    second = _run(_req(s, d, src, dst))
    assert second.success, second.error
    assert outcomes == ["used"], outcomes
    assert _counts(d, dst) == [(i, 1) for i in range(1, 8)], f"{mark}: the tie group was appended again"
    tie = (second.destination_summary or {}).get("incremental_boundary_tie") or {}
    assert {"3", "4", "6"} <= {k.get("k") for k in tie.get("keys") or []}, tie
    outcomes.clear()
    # Run 3: an edit at that same mark is refused; nothing is committed.
    _x(s, f"UPDATE {_q(s, src)} SET x = 99 WHERE k = 4")
    _x(s, f"INSERT INTO {_q(s, src)} VALUES (%s,%s,%s,%s)", (8, "N8", "zz8", 8))
    third = _run(_req(s, d, src, dst))
    assert not third.success, f"{mark}: the edit to k=4 was dropped"
    assert outcomes == ["BoundaryRowChanged"], outcomes
    assert "Boundary row k=4 changed at the watermark instant" in str(third.error), third.error
    assert _counts(d, dst) == [(i, 1) for i in range(1, 8)]


# --- MEDIUM-1: the plans ------------------------------------------------------------------


class _Capture:
    """A DB-API cursor stand-in that records statements and returns nothing."""

    def __init__(self) -> None:
        self.statements: list[tuple[str, tuple]] = []

    def execute(self, sql: str, params: Any = None) -> None:
        self.statements.append((sql, tuple(params or ())))

    def fetchall(self) -> list:
        return []

    def fetchmany(self, _n: int) -> list:
        return []


def _per_row_dest_scans(plan: dict, dest: str) -> list[str]:
    """Sequential scans of ``dest`` paired row by row with the tie group.

    A scan under a SubPlan (run per outer row) or on either side of a nested
    loop (a join filter compared against every pair) is O(tie rows x
    destination rows); a hash, merge or index join is not.
    """
    found: list[str] = []

    def walk(node: dict, repeated: bool) -> None:
        if node.get("Node Type") == "Seq Scan" and node.get("Relation Name") == dest and repeated:
            found.append(f"{node.get('Parent Relationship')} seq scan on {dest}")
        for child in node.get("Plans") or []:
            looped = node.get("Node Type") == "Nested Loop"
            walk(child, repeated or looped or child.get("Parent Relationship") == "SubPlan")

    walk(plan, False)
    return found


@pytest.fixture()
def pg_tables():
    live.need_pg()
    u = live.uid()
    dest, stage = f"f11pd_{u}", f"f11ps_{u}"
    live.pg(f'CREATE TABLE public."{dest}" (k int PRIMARY KEY, name varchar(40), updated_at timestamp NOT NULL, x int)')
    live.pg(f'CREATE TABLE public."{stage}" (k int, name varchar(40), updated_at timestamp, x int)')
    live.pg(f"INSERT INTO public.\"{dest}\" SELECT g, 'N'||g, "
            "CASE WHEN g <= 5000 THEN timestamp '2026-11-01 10:03:00' ELSE timestamp '2026-11-01 09:00:00' END, g "
            "FROM generate_series(1, 60000) g")
    live.pg(f"INSERT INTO public.\"{stage}\" SELECT g, 'N'||g, timestamp '2026-11-01 10:03:00', g "
            "FROM generate_series(1, 5000) g")
    live.pg(f'ANALYZE public."{dest}"')
    live.pg(f'ANALYZE public."{stage}"')
    yield dest, stage
    live.drop_pg(dest, stage)


def _explain(sql: str, params: tuple) -> dict:
    rows = live.pg("EXPLAIN (FORMAT JSON) " + sql, params)
    doc = rows[0][0]
    return (json.loads(doc) if isinstance(doc, str) else doc)[0]["Plan"]


def test_the_boundary_statements_do_not_scan_the_destination_per_row_on_postgresql(pg_tables):
    from services.copy_incremental import _quote, boundary_append_insert_stmt
    from services.copy_tie_check import TieGroupSql

    dest, stage = pg_tables
    ref = lambda t: f'public."{t}"'  # noqa: E731
    cols = ["k", "name", "updated_at", "x"]
    statements = [boundary_append_insert_stmt(
        ref(dest), ref(stage), cols, _quote, dialect="pg", cursor_col="updated_at",
        watermark="2026-11-01T10:03:00", pk_col="k",
    )]
    cap = _Capture()
    tie = TieGroupSql(cap, dialect="pg", dest_ref=ref(dest), staging_ref=ref(stage), quote=_quote,
                      cursor_col="updated_at", key_col="k", columns=cols, mark="2026-11-01T10:03:00")
    tie.group(["name", "x"])
    list(tie.rows(list(range(1, 501)), ["name", "x"]))
    statements += cap.statements
    assert len(statements) == 4, statements
    for sql, params in statements:
        assert "2026-11-01" not in sql and "IS NOT DISTINCT FROM d.\"k\"" not in sql
        plan = _explain(sql, params)
        assert not _per_row_dest_scans(plan, dest), (sql, json.dumps(plan)[:3000])


# --- LOW: the job copy of the restore point is bounded ------------------------------------


def test_the_job_copy_of_a_restore_point_is_bounded_and_the_undo_still_restores_it_whole():
    from services.batch_undo import restore_route_watermark_after_undo
    from services.job_document_budget import RESTORE_METADATA_LIST_MAX, trim_job_update_payload
    from services.sync_cursor import get_watermark_record, set_watermark

    ck = f"f11-undo-{uuid.uuid4().hex[:12]}"
    keys = [f"q{i}" for i in range(5000)]
    pre = {"cursor_column": "updated_at", "runs_since_key_census": 2, "quarantined_keys": keys,
           "quarantined_keys_complete": True, "boundary_columns": {"watermark": "10", "columns": ["k", "name"]}}
    summary = {"partial_batch_undo": "restored", "job_id": "j1",
               "watermark_restore_point": {"cursor_key": ck, "watermark": "10", "metadata": pre,
                                           "boundary_columns": pre["boundary_columns"]}}
    job_copy = trim_job_update_payload({"destination_summary": summary})["destination_summary"]
    point = job_copy["watermark_restore_point"]
    assert "quarantined_keys" not in point["metadata"], point
    assert point["metadata_trimmed"] == {"quarantined_keys": 5000}
    assert point["metadata"]["runs_since_key_census"] == 2
    assert len(json.dumps(job_copy)) < 2000 + RESTORE_METADATA_LIST_MAX * 40
    # The run's own summary is untouched: the undo puts the whole pre-run record back.
    assert summary["watermark_restore_point"]["metadata"]["quarantined_keys"] is keys
    set_watermark(ck, "40", metadata={"cursor_column": "updated_at", "quarantined_keys": ["other"]})
    restore_route_watermark_after_undo(summary)
    value, meta = get_watermark_record(ck)
    assert value == "10" and meta.get("quarantined_keys") == keys and meta.get("runs_since_key_census") == 2
