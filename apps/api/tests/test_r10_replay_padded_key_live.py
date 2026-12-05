"""Round 10 item 3 — a re-read row behind the watermark is looked up by its exact key.

A MariaDB source re-reads an overlap window behind the stored watermark on
every incremental run, and each re-read row is looked up at the destination
by its identity column to drop the ones it already holds
(``stream_commit_window.replay_rows_already_landed``). The lookup spelled the
key with ``present_cell_text``, which strips: ``'c '`` and ``' c'`` were looked
up as ``'c'``, missed on an exact (``nopad_bin`` / PostgreSQL) key, and were
appended again on every run, green. The key is spelled by
``key_identity_text`` now (only NULL is no key; Oracle's ``''`` is NULL).
PostgreSQL sources (pg→pg, pg→MariaDB) are locked in too (round 11 item 4).
"""

from __future__ import annotations

import pytest

from tests import w2dat_live as live
from tests.helpers.r10_live_pair import pair, q, req, run, x  # noqa: F401

pytestmark = pytest.mark.timeout(900)

CASES = [("my-pg", "pk"), ("my-pg", "none"), ("my-my", "none"), ("my-my", "pk")]


@pytest.mark.parametrize("keyname", ["pad", "lead", "plain"])
@pytest.mark.parametrize("pair_name,con", CASES, ids=[f"{p}-{c}" for p, c in CASES])
def test_a_replayed_padded_key_is_not_appended_again(pair, pair_name, con, keyname):  # noqa: F811
    s, d = pair_name.split("-")
    u = live.uid()
    src, dst = f"r10r_{u}", f"r10t_{u}"
    pair["drop"] += [(s, src), (d, dst)]
    kc = " PRIMARY KEY" if con == "pk" else ""
    x(s, f"CREATE TABLE {q(s, src)} (k varchar(20) COLLATE utf8mb4_nopad_bin{kc}, name varchar(40), "
         "updated_at datetime NOT NULL, x int)")
    kk = {"pad": "c ", "lead": " c", "plain": "c"}[keyname]
    rows = [("a", "A", "2026-11-01 10:01:00", 1), (kk, "C", "2026-11-01 10:02:00", 2),
            ("d", "D", "2026-11-01 10:03:00", 3)]
    for r in rows:
        x(s, f"INSERT INTO {q(s, src)} VALUES (%s,%s,%s,%s)", r)
    first = run(req(s, d, src, dst))
    assert first.success, first.error
    for i in range(2):
        x(s, f"INSERT INTO {q(s, src)} VALUES (%s,%s,%s,%s)", (f"n{i}", "N", f"2026-11-01 10:0{4 + i}:00", 10 + i))
        res = run(req(s, d, src, dst))
        assert res.success, (i, res.error)
    got = [tuple(r) for r in x(d, f"SELECT k, x FROM {q(d, dst)} ORDER BY x")]
    assert got == [("a", 1), (kk, 2), ("d", 3), ("n0", 10), ("n1", 11)], got


@pytest.mark.parametrize("keyname", ["pad", "lead", "plain"])
@pytest.mark.parametrize("con", ["pk", "none"])
@pytest.mark.parametrize("pair_name", ["pg-pg", "pg-my"])
def test_a_postgresql_source_replays_a_padded_key_once(pair, pair_name, con, keyname):  # noqa: F811
    """Round 11 item 4: a PostgreSQL source's commit window re-reads behind the mark too.

    pg→pg and pg→MariaDB appended the padded key again on every run before
    round 10 item 3; locked in here.
    """
    s, d = pair_name.split("-")
    u = live.uid()
    src, dst = f"r11p_{u}", f"r11o_{u}"
    pair["drop"] += [(s, src), (d, dst)]
    kc = " PRIMARY KEY" if con == "pk" else ""
    x(s, f"CREATE TABLE {q(s, src)} (k varchar(20){kc}, name varchar(40), updated_at timestamp NOT NULL, x int)")
    kk = {"pad": "c ", "lead": " c", "plain": "c"}[keyname]
    for r in [("a", "A", "2026-11-01 10:01:00", 1), (kk, "C", "2026-11-01 10:02:00", 2), ("d", "D", "2026-11-01 10:03:00", 3)]:
        x(s, f"INSERT INTO {q(s, src)} VALUES (%s,%s,%s,%s)", r)
    first = run(req(s, d, src, dst))
    assert first.success, first.error
    for i in range(2):
        # Edited in place behind the mark (the cursor does not move), and a new row past it.
        x(s, f"UPDATE {q(s, src)} SET name = %s WHERE x = 2", (f"C{i}",))
        x(s, f"INSERT INTO {q(s, src)} VALUES (%s,%s,%s,%s)", (f"n{i}", "N", f"2026-11-01 10:0{4 + i}:00", 10 + i))
        res = run(req(s, d, src, dst))
        assert res.success, (i, res.error)
    got = [tuple(r) for r in x(d, f"SELECT k, x FROM {q(d, dst)} ORDER BY x")]
    assert got == [("a", 1), (kk, 2), ("d", 3), ("n0", 10), ("n1", 11)], got


@pytest.mark.parametrize("dialect,cell,want", [
    ("postgresql", "c ", "c "), ("mysql", " c", " c"), ("postgresql", "", ""), ("mysql", None, None),
    ("oracle", "", None), ("oracle", "c ", "c "),
])
def test_the_replay_lookup_spells_a_key_exactly(dialect, cell, want):
    from src.transfer.stream_commit_window import _key_text_for

    assert _key_text_for(dialect)(cell) == want
