"""A tie-group key with trailing spaces is looked up as itself (round 8, item 3).

A keyed ``incremental_append`` whose source has no PRIMARY KEY (the contract
declares ``k``) re-reads the rows at the stored watermark. The row path spelled
each peer's key with ``present_cell_text``, which strips: ``'c '`` became
``'c'``. The destination lookup (``k IN ('c')``) then missed the stored
``'c '`` on PostgreSQL (and the fingerprint missed it on MariaDB), the peer
counted as never delivered, it was appended a second time and Gate-8 failed
the run "the window was appended twice" (my-my, pg-pg, pg-my). Keys are now
spelled by ``key_identity_text`` (exact; only NULL is "no key"), the rule the
upsert and census keys already use (D53 / D70). An edit of that row at the
watermark is still refused, never appended.

Round 9 MED-1: on the COPY route the tie record typed the cursor and value
columns but not the key, so Gate-8 fingerprinted keys untyped and folded
``'c'`` and ``'c '`` (two primary keys) into one: "more often than the source"
over an exact destination. The key column is typed now.
"""

from __future__ import annotations

import uuid

import pytest

from tests import w2dat_live as live
from tests.helpers.d359_ia_chain_scenario import request

pytestmark = pytest.mark.timeout(900)

MARK = "2026-11-01 10:03:00"
KEYS = ["a", "b", "c ", "d", "e", "f"]
CURS = ["2026-11-01 10:01:00", "2026-11-01 10:02:00", MARK, MARK, "2026-11-01 10:00:00", MARK]
KEY_DDL = {"pg": "varchar(20)", "my": "varchar(20) COLLATE utf8mb4_general_ci"}
COLS = ["k", "name", "updated_at", "x"]


def _q(side: str, t: str) -> str:
    return f'public."{t}"' if side == "pg" else f"`{t}`"


def _x(side: str, sql: str, p=None):
    return (live.pg if side == "pg" else live.my)(sql, p)


def _ep(side: str, t: str):
    return live.ep_pg(t) if side == "pg" else live.ep_my(t)


def _req(s: str, d: str, src: str, dst: str):
    r = request(_ep(s, src), _ep(d, dst), src, mappings_cols=COLS)
    r.stream_contracts[0]["primary_key"] = ["k"]
    r.schema_policy = "manual_review"
    r.shape_recipe = None
    r.approved_shape_recipe_hash = None
    for m in r.mappings:
        m.pop("transform", None)
        m.pop("transform_override", None)
    return r


def _run(req):
    from src.transfer.engine import UniversalTransferEngine

    return UniversalTransferEngine().execute_tracked(req, "tk" + uuid.uuid4().hex[:16])


@pytest.fixture()
def drops(tmp_path, monkeypatch):
    from tests.r4_route_harness import isolate

    live.need_pg()
    live.need_mysql()
    isolate(tmp_path, monkeypatch)
    out: list[tuple[str, str]] = []
    yield out
    for side, name in out:
        (live.drop_pg if side == "pg" else live.drop_my)(name)


PAIRS = [("my", "my"), ("pg", "pg"), ("pg", "my")]


@pytest.mark.parametrize("edit", [False, True], ids=["unchanged", "edited"])
@pytest.mark.parametrize("s,d", PAIRS, ids=[f"{s}-{d}" for s, d in PAIRS])
def test_a_padded_key_at_the_mark_is_found_not_appended_again(drops, s, d, edit):
    u = live.uid()
    src, dst = f"tkps_{u}", f"tkpd_{u}"
    drops.extend([(s, src), (d, dst)])
    cddl = "datetime" if s == "my" else "timestamp"
    # No PRIMARY KEY on the source: the contract declares k.
    _x(s, f"CREATE TABLE {_q(s, src)} (k {KEY_DDL[s]}, name varchar(40), updated_at {cddl} NOT NULL, x int)")
    for i in range(6):
        _x(s, f"INSERT INTO {_q(s, src)} VALUES (%s,%s,%s,%s)", (KEYS[i], f"N{i + 1}", CURS[i], i))
    first = _run(_req(s, d, src, dst))
    assert first.success, first.error
    if edit:
        _x(s, f"UPDATE {_q(s, src)} SET x = 99 WHERE x = 2")  # the 'c ' row, still at the mark
    _x(s, f"INSERT INTO {_q(s, src)} VALUES (%s,%s,%s,%s)", ("z", "N7", "2026-11-01 10:05:00", 7))
    second = _run(_req(s, d, src, dst))
    rows = [tuple(r) for r in _x(d, f"SELECT k, x FROM {_q(d, dst)} ORDER BY x")]
    if edit:
        assert not second.success, rows
        assert "Gate-8" not in str(second.error) and "appended twice" not in str(second.error), second.error
        assert ("c ", 99) not in rows, rows
    else:
        assert second.success, second.error
        assert rows == [("a", 0), ("b", 1), ("c ", 2), ("d", 3), ("e", 4), ("f", 5), ("z", 7)], rows


@pytest.mark.parametrize("dest,blank", [("postgresql", ""), ("mysql", ""), ("oracle", None)])
def test_source_key_text_is_exact_and_oracle_reads_blank_as_null(dest, blank):
    """No live engine: the key spelled for the destination lookup. ``''`` is a key
    (the old strip made it NULL); Oracle stores ``''`` as NULL, so it stays None there."""
    from types import SimpleNamespace

    from src.transfer.stream_boundary_keyed import source_key_texts

    cfg = SimpleNamespace(mappings=[{"source": "k", "target": "k"}], pk_target_cols=["k"],
                          dest_bind_dialect=None, dest_type=dest)
    rows = [["c "], [" c"], [""], ["__DF_SQL_NULL__"], [None]]
    assert [k["k"] for k in source_key_texts(cfg, ["k"], rows)] == ["c ", " c", blank, None, None]


TWIN_DDL = {"pg": "varchar(20)", "my": "varchar(20) COLLATE utf8mb4_nopad_bin"}


@pytest.mark.parametrize("side", ["pg", "my"])
def test_copy_route_keeps_twin_keys_that_differ_by_a_trailing_space(drops, monkeypatch, side):
    """'c ' and 'c' are two primary keys, both at the mark; the COPY route runs both passes."""
    import src.transfer.stream as stream_mod

    used: list[str] = []
    real = stream_mod._try_copy_fast_path

    def spy(*a, **k):
        out = real(*a, **k)
        used.append("declined" if out is None else "used")
        return out

    monkeypatch.setattr(stream_mod, "_try_copy_fast_path", spy)
    keys = ["a", "b", "c ", "c", "e", "f"]
    u = live.uid()
    src, dst = f"tkts_{u}", f"tktd_{u}"
    drops.extend([(side, src), (side, dst)])
    cddl = "datetime" if side == "my" else "timestamp"
    _x(side, f"CREATE TABLE {_q(side, src)} (k {TWIN_DDL[side]} PRIMARY KEY, name varchar(40), "
             f"updated_at {cddl} NOT NULL, x int)")
    for i in range(6):
        _x(side, f"INSERT INTO {_q(side, src)} VALUES (%s,%s,%s,%s)", (keys[i], f"N{i + 1}", CURS[i], i))
    first = _run(_req(side, side, src, dst))
    assert first.success, first.error
    _x(side, f"INSERT INTO {_q(side, src)} VALUES (%s,%s,%s,%s)", ("z", "N7", "2026-11-01 10:05:00", 7))
    second = _run(_req(side, side, src, dst))
    assert used and used[-1] == "used", used
    rows = [tuple(r) for r in _x(side, f"SELECT k, x FROM {_q(side, dst)} ORDER BY x")]
    assert second.success, second.error
    assert rows == [("a", 0), ("b", 1), ("c ", 2), ("c", 3), ("e", 4), ("f", 5), ("z", 7)], rows
