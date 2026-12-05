"""Round 12 (unit) — the exact keys a route delivered at its high mark's cursor value.

Live: ``test_r12_file_tie_keys_live`` (file -> database), ``test_r12_batch_tie_keys_live``
(database -> file export). The record is kept in the watermark's metadata
(``tie_keys``), names the mark it belongs to, and is never read for any other.
"""

from __future__ import annotations

import json

import pytest

from services import watermark_tie_keys as wtk
from services.keyset_pagination import KEYSET_SEP
from services.sync_cursor import (
    get_watermark_record,
    records_after_watermark,
    set_watermark,
    watermark_tie_rescue,
)

V = "2026-11-01 10:02:00"
MARK = f"{V}{KEYSET_SEP}c"
KEY = "file::r12unit"


@pytest.fixture()
def store(tmp_path, monkeypatch):
    from tests.r4_route_harness import isolate

    isolate(tmp_path, monkeypatch)
    return KEY


def _rows(*rows):
    return [{"ts": t, "k": k, "k2": k2} for t, k, k2 in rows]


def _judge(columns=("k",), ask=None, seen=None):
    return wtk.TieJudge(columns=list(columns), cursor_key=KEY, ask=ask, seen=seen)


def _run(judge, rows, watermark=MARK, primary_key="k"):
    with watermark_tie_rescue(judge):
        return records_after_watermark(rows, "ts", watermark, primary_key=primary_key)[0]


def _keys(rows, cols=("k",)):
    return [tuple(r[c] for c in cols) for r in rows]


def test_a_key_token_is_the_exact_tuple():
    t = wtk.key_token
    assert t({"k": "c"}, ["k"]) != t({"k": "c "}, ["k"]) != t({"k": " c"}, ["k"])
    assert t({"k": None}, ["k"]) == '[null]' and t({"k": ""}, ["k"]) == '[""]'
    assert t({"k": "c", "k2": 1}, ["k", "k2"]) != t({"k": "c", "k2": 2}, ["k", "k2"])


def test_every_row_at_the_marks_cursor_value_is_judged_by_the_kept_keys(store):
    set_watermark(KEY, MARK, metadata={"tie_keys": {"mark": MARK, "columns": ["k", "k2"],
                                                     "keys": [wtk.key_token({"k": "c", "k2": 1}, ["k", "k2"])]}})
    rows = _rows(("2026-11-01 10:01:00", "a", 1), (V, "c", 1), (V, "c", 2), (V, "b", 1), (V, None, 1),
                 (V, "c ", 1), (V, "z", 1), ("2026-11-01 10:03:00", "n", 1))
    judge = _judge(("k", "k2"))
    delta = _run(judge, rows)
    # Only the exact (c, 1) was delivered before: the composite peer, a lower key,
    # a NULL key, a padded twin and a higher key at the same value are all new.
    assert sorted(_keys(delta, ("k", "k2")), key=str) == sorted(
        [("n", 1), ("c", 2), ("b", 1), (None, 1), ("c ", 1), ("z", 1)], key=str)
    tie = judge.seen["watermark_tie"]
    assert (tie["held"], tie["landed"], tie["written"], tie["by"]) == (6, 1, 5, "bookmark_keys")


def test_the_next_mark_keeps_the_keys_at_its_cursor_value(store):
    judge = _judge()
    _run(judge, _rows(("2026-11-01 10:01:00", "a", 1), (V, "c", 1), (V, None, 1)), watermark=None)
    meta = judge.metadata(MARK)["tie_keys"]
    assert meta["mark"] == MARK and meta["count"] == 2
    assert set(meta["keys"]) == {'["c"]', "[null]"}
    # A higher cursor value starts a new set.
    judge2 = _judge()
    _run(judge2, _rows(("2026-11-01 10:03:00", "n", 1)), watermark=None)
    assert judge2.metadata(f"2026-11-01 10:03:00{KEYSET_SEP}n")["tie_keys"]["keys"] == ['["n"]']


def test_a_run_with_no_higher_cursor_value_adds_its_keys_to_the_same_mark(store):
    set_watermark(KEY, MARK, metadata={"tie_keys": {"mark": MARK, "columns": ["k"], "keys": ['["c"]']}})
    judge = _judge()
    delta = _run(judge, _rows((V, "c", 1), (V, "b", 1)))
    assert _keys(delta) == [("b",)]
    mark, meta = wtk.mark_to_store(judge, MARK, f"{V}{KEYSET_SEP}b")
    # The mark does not move below the stored one; the same mark is rewritten with both keys.
    assert mark == MARK and set(meta["tie_keys"]["keys"]) == {'["c"]', '["b"]'}
    set_watermark(KEY, mark, metadata=meta)
    assert _keys(_run(_judge(), _rows((V, "c", 1), (V, "b", 1)))) == []


def test_nothing_new_rewrites_nothing(store):
    set_watermark(KEY, MARK, metadata={"tie_keys": {"mark": MARK, "columns": ["k"], "count": 1, "keys": ['["c"]']}})
    judge = _judge()
    assert _run(judge, _rows((V, "c", 1))) == []
    assert wtk.mark_to_store(judge, MARK, None) == (None, {})


def test_a_record_for_another_mark_or_other_keys_is_never_read(store):
    set_watermark(KEY, MARK, metadata={"tie_keys": {"mark": MARK, "columns": ["k"], "keys": ['["c"]']}})
    # A later write that does not carry the record: the file store merges
    # metadata and keeps it, but it names the old mark.
    set_watermark(KEY, f"2026-11-01 10:03:00{KEYSET_SEP}n", metadata={"cursor_column": "ts"})
    stored, meta = get_watermark_record(KEY)
    assert meta.get("tie_keys", {}).get("mark") == MARK  # still there, stale
    assert wtk.stored_tie_record(KEY, ["k"]) == (stored, None)
    set_watermark(KEY, MARK, metadata={"tie_keys": {"mark": MARK, "columns": ["k"], "keys": ['["c"]']}})
    assert wtk.stored_tie_record(KEY, ["k", "k2"])[1] is None  # the route's key changed


def test_a_mongo_write_without_the_record_drops_it(monkeypatch, store):
    import services.sync_cursor as sc

    docs: dict = {}

    class Coll:
        def find_one(self, q):
            return docs.get(q["key"])

        def find_one_and_update(self, q, ops, upsert=False):
            doc = docs.setdefault(q["key"], dict(ops.get("$setOnInsert") or {}))
            doc.update(ops.get("$set") or {})
            for path in ops.get("$unset") or {}:
                doc.get("metadata", {}).pop(path.split(".", 1)[1], None)
            return doc

        update_one = find_one_and_update

    monkeypatch.setattr(sc, "_mongo_cursors", lambda: Coll())
    set_watermark(KEY, MARK, metadata={"tie_keys": {"mark": MARK, "columns": ["k"], "keys": ['["c"]']}})
    assert wtk.stored_tie_record(KEY, ["k"])[1] is not None
    set_watermark(KEY, MARK, metadata={"cursor_column": "ts"})  # same mark, metadata replaced
    assert wtk.stored_tie_record(KEY, ["k"])[1] is None


def test_without_a_record_a_lone_mark_row_stays_and_anything_else_is_delivered_again(store):
    set_watermark(KEY, MARK, metadata={"cursor_column": "ts"})  # an older bookmark
    judge = _judge()
    assert _run(judge, _rows((V, "c", 1))) == []
    judge = _judge()
    delta = _run(judge, _rows((V, "c", 1), (V, "b", 1)))
    assert sorted(_keys(delta)) == [("b",), ("c",)]
    assert judge.seen["watermark_tie"]["by"] == "redelivered" and judge.seen["watermark_tie"]["redelivered"] == 2


def test_without_a_record_a_destination_is_asked_about_every_row_there(store):
    set_watermark(KEY, MARK, metadata={"cursor_column": "ts"})
    asked = []

    def ask(rows, wm):
        asked.append([r["k"] for r in rows])
        return [i for i, r in enumerate(rows) if r["k"] != "c"]

    delta = _run(_judge(ask=ask), _rows((V, "c", 1), (V, "z", 1), (V, None, 1)))
    assert asked == [["c", "z", None]] and _keys(delta) == [("z",), (None,)]


def test_above_the_cap_the_population_is_counted_and_a_changed_one_is_delivered_again(monkeypatch, store):
    monkeypatch.setattr(wtk, "CAP", 2)
    rows = _rows((V, "a", 1), (V, "b", 1), (V, "c", 1))
    judge = _judge()
    _run(judge, rows, watermark=None)
    meta = judge.metadata(MARK)
    assert "keys" not in meta["tie_keys"] and meta["tie_keys"]["count"] == 3
    set_watermark(KEY, MARK, metadata=meta)
    assert _run(_judge(), rows) == []  # the same population: nothing new there
    # Round 13: a changed population is delivered again (at least once, named), never a stop.
    seen: dict = {}
    grown = rows + _rows((V, "d", 1))
    assert sorted(_keys(_run(_judge(seen=seen), grown))) == [("a",), ("b",), ("c",), ("d",)]
    assert seen["watermark_tie"]["by"] == "redelivered" and seen["watermark_tie"]["reason"] == "over_cap"
    assert seen["watermark_tie"]["redelivered"] == 4
    # A destination that can be asked answers instead.
    delta = _run(_judge(ask=lambda rs, wm: [i for i, r in enumerate(rs) if r["k"] == "d"]), rows + _rows((V, "d", 1)))
    assert _keys(delta) == [("d",)]


def test_a_replay_keeps_exactly_the_rows_the_run_wrote(store):
    set_watermark(KEY, MARK, metadata={"tie_keys": {"mark": MARK, "columns": ["k"], "keys": ['["c"]']}})
    judge = _judge()
    rows = _rows((V, "c", 1), (V, "b", 1))
    assert _keys(_run(judge, rows)) == [("b",)]
    # The record is unchanged until the run commits; the replay never asks nor collects.
    replay = judge.replay()
    assert _keys(_run(replay, rows)) == [("b",)]


def test_the_mark_never_moves_below_the_stored_one():
    assert wtk.settled_mark(MARK, f"{V}{KEYSET_SEP}b") == MARK
    assert wtk.settled_mark(MARK, f"2026-11-01 10:03:00{KEYSET_SEP}a") == f"2026-11-01 10:03:00{KEYSET_SEP}a"
    assert wtk.settled_mark(None, MARK) == MARK and wtk.settled_mark(MARK, None) == MARK


def test_wide_keys_are_kept_by_size_not_only_by_count(monkeypatch, store):
    """Round 13: above the byte budget the record keeps the digest, however few the keys."""
    wide = "w" * 4000
    rows = [{"ts": V, "k": f"{wide}{i:04d}", "k2": f"{wide}{i:04d}", "x": 1} for i in range(300)]  # ~2.4 MB of keys
    judge = wtk.TieJudge(columns=["k", "k2"], cursor_key=KEY)
    _run(judge, rows, watermark=None)
    meta = judge.metadata(MARK)
    rec = meta["tie_keys"]
    assert "keys" not in rec and rec["count"] == 300 and rec["digest"]
    assert len(json.dumps(meta)) < 4096
    narrow = wtk.TieJudge(columns=["k"], cursor_key=KEY)
    _run(narrow, rows[:3], watermark=None)
    assert "keys" in narrow.metadata(MARK)["tie_keys"]


def test_the_byte_budget_counts_what_is_stored():
    keys = ['["a"]', '["\u00e9"]']
    assert wtk._serialized_size(keys) == sum(len(json.dumps(k, ensure_ascii=False).encode()) + 1 for k in keys)
