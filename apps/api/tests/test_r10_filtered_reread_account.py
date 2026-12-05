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


def _acct(kept, dest, *, states=None, overwrite=True, own=True, landed=None, kp=None, moved=(), lookup=True):
    asked: list = []

    def look(wanted):
        asked.append(sorted(wanted, key=str))
        return {f: states.get(r.get("k"), (GONE, None)) for f, r in wanted.items()}

    out = account_filtered_reread(
        kept, dest, kp=kp or KeyPrint(["k"], "postgresql", {"k": "integer"}), overwrite=overwrite,
        own_rows=own, landed=len(dest) if landed is None else landed, held_out=set(), moved_rows=list(moved),
        lookup=look if lookup else None, filter_pairs=PAIRS,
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
    assert out.kind == "" and len(asked) == 1 and len(asked[0]) == 1  # only the disagreeing key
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
