"""Round 10 — the filtered re-read's disagreement with the destination, accounted key by key (unit).

See :mod:`src.transfer.filtered_reread_account`. Live: the ``test_r10_*_live``
files and ``test_med2_filtered_reread_fails_closed``.
"""

from __future__ import annotations

import pytest

from src.transfer.filtered_reread_account import (
    DROPPED,
    GONE,
    KEPT,
    LEAK,
    LOOKUP_CAP,
    MOVED,
    UNACCOUNTED,
    WRONG,
    KeyPrint,
    account_filtered_reread,
)

PAIRS = [("name", "name")]


def _rows(*keys, name="eu"):
    return [{"k": k, "name": name} for k in keys]


def _eu(row):
    return row.get("name") == "eu"


def _acct(kept, dest, *, states=None, overwrite=True, own=True, landed=None, kp=None, moved=(), lookup=True,
          when=_eu, answer_control=True):
    asked: list = []
    in_kept = {r["k"] for r in kept}

    def look(wanted):
        asked.append(sorted(wanted, key=str))
        out = {f: (states or {}).get(r.get("k"), (GONE, None)) for f, r in wanted.items()}
        for f, r in wanted.items():  # the control key: the re-read and the destination agree on it
            if r.get("k") in in_kept and r.get("k") not in (states or {}):
                out[f] = (KEPT, dict(r)) if answer_control else (GONE, None)
        return out

    out = account_filtered_reread(
        kept, dest, kp=kp or KeyPrint(["k"], "postgresql", {"k": "integer"}), overwrite=overwrite,
        own_rows=own, landed=len(dest) if landed is None else landed, held_out=set(), moved_rows=list(moved),
        lookup=look if lookup else None, filter_pairs=PAIRS, kept_when_written=when,
    )
    return out, asked


@pytest.mark.parametrize("dest_type,src_key,dst_key", [("mysql", "a    ", "a"), ("postgresql", "a", "a    ")])
def test_a_char_key_is_one_key_on_both_sides(dest_type, src_key, dst_key):
    kp = KeyPrint(["k"], dest_type, {"k": "char(5)"})
    out, asked = _acct(_rows(src_key, "dd   "), _rows(dst_key, "dd"), kp=kp)
    assert out.kind == "" and not asked


def test_an_exact_text_key_still_tells_padded_twins_apart():
    kp = KeyPrint(["k"], "postgresql", {"k": "varchar(20)"})
    out, _ = _acct(_rows("c "), _rows("c"), kp=kp, states={"c ": (KEPT, {"k": "c ", "name": "eu"})})
    assert out.kind == UNACCOUNTED, out


def test_unknown_key_types_are_unproven_never_failed():
    out, asked = _acct(_rows("a    "), _rows("a"), kp=KeyPrint(["k"], "mysql", {}))
    assert out.kind == UNACCOUNTED and "types are unknown" in out.why and not asked


@pytest.mark.parametrize("state,src", [(GONE, None), (MOVED, {"k": 4, "name": "eu"}),
                                       (DROPPED, {"k": 4, "name": "us"})], ids=["deleted", "moved", "left_filter"])
def test_a_landed_row_the_source_moved_on_from_is_explained(state, src):
    out, asked = _acct(_rows(1, 3), _rows(1, 3, 4), states={4: (state, src)})
    assert out.kind == "" and len(asked) == 1 and len(asked[0]) == 2  # the disagreeing key and one control
    assert sum(out.explained.values()) == 1


def test_a_row_past_the_window_in_the_reread_needs_no_lookup():
    out, asked = _acct(_rows(3, 4), _rows(1, 3, 4), overwrite=False, landed=3, moved=_rows(1))
    assert out.kind == "" and not asked and out.explained["moved"] == 1


def test_a_landed_row_the_source_filter_keeps_but_the_reread_dropped_is_wrong():
    out, _ = _acct([], _rows(1, 3), states={1: (KEPT, {"k": 1}), 3: (KEPT, {"k": 3})})
    assert out.kind == WRONG and "left out 2 row(s) the source's own filter keeps (k = 1, 3)" in out.why


def test_a_reread_row_the_source_filter_drops_is_wrong():
    out, _ = _acct(_rows(1, 2, 3), _rows(1, 3), states={2: (DROPPED, {"k": 2, "name": "us"})})
    assert out.kind == WRONG and "kept 1 row(s) the source's own filter drops (k = 2)" in out.why


def test_a_landed_row_the_filter_drops_unchanged_is_the_writers_leak():
    out, _ = _acct(_rows(1), _rows(1, 2, name="us"), states={2: (DROPPED, {"k": 2, "name": "us"})})
    assert out.kind == LEAK and "unchanged since the write (k = 2)" in out.why


def test_an_unchanged_dropped_row_of_an_earlier_run_is_not_called_a_leak():
    out, _ = _acct(_rows(1), _rows(1, 2, name="us"), overwrite=False, own=False, landed=2,
                   states={2: (DROPPED, {"k": 2, "name": "us"})})
    assert out.kind == UNACCOUNTED and "(k = 2)" in out.why


def test_a_key_inserted_inside_the_window_after_the_write_is_unproven():
    out, _ = _acct(_rows(1, 9), _rows(1), states={9: (KEPT, {"k": 9, "name": "eu"})})
    assert out.kind == UNACCOUNTED and "1 key(s) could not be accounted for (k = 9)" in out.why


def test_a_source_that_cannot_be_asked_is_unproven():
    out, _ = _acct([], _rows(1), lookup=False)
    assert out.kind == UNACCOUNTED and "could not be asked" in out.why


def test_more_disagreeing_keys_than_one_run_looks_up_is_unproven():
    out, asked = _acct([], _rows(*range(LOOKUP_CAP + 1)))
    assert out.kind == UNACCOUNTED and not asked


def test_a_keyless_disagreement_is_unproven():
    kp = KeyPrint([], "postgresql", {})
    out, _ = _acct(_rows(1), _rows(1, 2), kp=kp)
    assert out.kind == UNACCOUNTED and "with no key" in out.why


# Round 11: an explanation needs positive evidence; "cannot tell" is never one.


def test_a_row_whose_filter_cell_the_destination_does_not_carry_is_not_explained():
    dest = [{"k": 1, "name": "eu"}, {"k": 2}]  # the filter column was omitted on the write
    out, _ = _acct(_rows(1), dest, states={2: (DROPPED, {"k": 2, "name": "us"})})
    assert out.kind == UNACCOUNTED and "(k = 2)" in out.why and not out.explained.get("left_filter")


def test_a_changed_filter_cell_whose_written_copy_fails_the_filter_is_not_explained():
    # Written as 'xx' (the filter drops that too), 'us' now: it never passed the filter.
    out, _ = _acct(_rows(1), _rows(1) + [{"k": 2, "name": "xx"}], states={2: (DROPPED, {"k": 2, "name": "us"})})
    assert out.kind == UNACCOUNTED and not out.explained.get("left_filter")


def test_a_changed_filter_cell_with_no_evaluator_is_not_explained():
    out, _ = _acct(_rows(1), _rows(1, 2), states={2: (DROPPED, {"k": 2, "name": "us"})}, when=None)
    assert out.kind == UNACCOUNTED


def test_a_key_the_lookup_cannot_find_is_gone_only_when_a_control_key_is_found():
    out, _ = _acct(_rows(1, 3), _rows(1, 3, 4), answer_control=False)
    assert out.kind == UNACCOUNTED and "(k = 4)" in out.why and not out.explained.get("gone")


def test_a_key_the_lookup_cannot_find_with_no_control_key_is_not_gone():
    out, asked = _acct([], _rows(4))
    assert out.kind == UNACCOUNTED and len(asked[0]) == 1 and not out.explained.get("gone")


def test_a_key_the_lookup_did_not_answer_is_not_gone():
    from src.transfer.filtered_reread_account import account_filtered_reread

    out = account_filtered_reread(
        _rows(1, 3), _rows(1, 3, 4), kp=KeyPrint(["k"], "postgresql", {"k": "integer"}), overwrite=True,
        own_rows=True, landed=3, held_out=set(), moved_rows=[], filter_pairs=PAIRS, kept_when_written=_eu,
        lookup=lambda wanted: {f: (KEPT, r) for f, r in wanted.items() if r.get("k") == 1},
    )
    assert out.kind == UNACCOUNTED and "(k = 4)" in out.why


@pytest.mark.parametrize("transform,carried", [
    (None, True), ("none", True), ("integer", True), ("string", True),
    ("omit", False), ("upper", False), ("mask_pii", False), ("hash_pii", False), ("trim", False),
])
def test_a_filter_cell_explains_only_when_the_mapping_writes_it_as_read(transform, carried):
    from src.transfer.reconcile_step import _filter_pairs

    m = {"source": "name", "target": "name"}
    if transform:
        m["transform"] = transform
    summary = {"source_filter": {"column": "name", "op": "eq", "value": "eu"}}
    assert bool(_filter_pairs(summary, [m, {"source": "k", "target": "k"}])) is carried


def test_a_filter_the_mapping_carries_only_in_part_explains_nothing():
    from src.transfer.reconcile_step import _filter_pairs

    spec = {"and": [{"column": "name", "op": "eq", "value": "eu"}, {"column": "ts", "op": "gt", "value": 1}]}
    assert _filter_pairs({"source_filter": spec}, [{"source": "name", "target": "name"}]) == []
    assert _filter_pairs({"source_filter": spec}, [{"source": "name", "target": "name"},
                                                   {"source": "ts", "target": "ts"}]) == [("name", "name"), ("ts", "ts")]
    assert _filter_pairs({"source_filter": spec}, [{"source": "name", "target": "name", "code_crosswalk": {"eu": "EU"}},
                                                   {"source": "ts", "target": "ts"}]) == []
