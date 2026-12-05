"""Round 11 item 2 (unit) — the rows a composite watermark holds at its own cursor value.

Live: ``test_r11_file_watermark_tie_live``.
"""

from __future__ import annotations

from services.keyset_pagination import KEYSET_SEP
from services.sync_cursor import records_after_watermark, watermark_tie_rescue

TIE = "2026-11-01 10:02:00"
MARK = f"{TIE}{KEYSET_SEP}c"


def _rows(*pairs):
    return [{"ts": t, "k": k} for t, k in pairs]


def _bound(rows, watermark=MARK, rescue=None):
    from services.watermark_tie_keys import TieJudge

    asked: list = []

    def answer(held, mark):
        asked.append(([r["k"] for r in held], mark))
        return [i for i, r in enumerate(held) if r["k"] != "c"]  # the destination holds 'c' only

    if rescue is False:
        return records_after_watermark(rows, "ts", watermark, primary_key="k")[0], asked
    with watermark_tie_rescue(rescue or TieJudge(columns=["k"], ask=answer)):
        return records_after_watermark(rows, "ts", watermark, primary_key="k")[0], asked


def test_only_the_peers_at_the_marks_cursor_value_are_asked_about():
    rows = _rows(("2026-11-01 10:01:00", "a"), (TIE, "c"), (TIE, "c "), (TIE, " c"), (TIE, "b"),
                 (TIE, "z"), ("2026-11-01 10:03:00", "n"))
    delta, asked = _bound(rows)
    # Round 12: every row at the mark's cursor value is asked about, whatever its key sorts as.
    assert asked == [(["c", "c ", " c", "b", "z"], MARK)]
    assert [r["k"] for r in delta] == ["n", "c ", " c", "b", "z"]


def test_without_an_answer_the_bound_is_what_it_was():
    rows = _rows((TIE, "c"), (TIE, "c "), (TIE, "b"), (TIE, "z"))
    delta, _ = _bound(rows, rescue=False)
    assert [r["k"] for r in delta] == ["z"]


def test_a_mark_with_no_tie_part_asks_nothing():
    # A scalar mark cannot name a peer, so its whole tie group is read again (as before).
    delta, asked = _bound(_rows((TIE, "c"), ("2026-11-01 10:03:00", "n")), watermark=TIE)
    assert not asked and [r["k"] for r in delta] == ["c", "n"]


def test_the_stored_format_is_kept_a_padded_key_reads_as_its_stripped_mark():
    from services.sync_cursor import row_after_watermark

    # The mark's tie part is stored stripped, as ever: 'c ' is held, then asked about.
    assert row_after_watermark({"ts": TIE, "k": "c "}, "ts", MARK, primary_key="k") is False
    assert row_after_watermark({"ts": TIE, "k": "d"}, "ts", MARK, primary_key="k") is True
