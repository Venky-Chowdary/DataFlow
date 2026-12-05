"""The exact keys a route delivered at its high mark's cursor value (round 12).

A file or batch route bounds an incremental read after the parse by
``(cursor, key)``. A row past the stored mark's cursor value is new and a row
before it landed on an earlier run, but a row *at* that cursor value cannot be
judged by comparing keys with the mark's tie part:

* the tie part is one column, so a composite peer ``(c, 2)`` next to the
  landed ``(c, 1)`` compared equal and was held as landed;
* it is a key, not a row version, so an edit that moved ``b`` onto the mark's
  cursor value was held as the ``b`` an earlier run delivered;
* it sorts by key, not by arrival: a new ``'b'`` below a stored ``'c'`` was
  held, and the stored text is stripped, so ``'c'`` against a landed ``' c'``
  was too.

Each was never written and the run was green. The watermark record now keeps
the exact key tuple of every row the route delivered at the mark's cursor
value (``metadata["tie_keys"]``, each part spelled by ``key_identity_text``,
NULL its own token). On the next run a row at that cursor value is new unless
its exact key tuple is in the set; a run that writes no higher cursor value
adds the keys it delivered there. The record names the mark it belongs to and
is used only while the stored watermark is that mark (any other write leaves
it stale, and a stale record is never read).

Above :data:`CAP` keys the record keeps their count and a digest of the
population at that cursor value instead. With no usable record (a bookmark
written before this one, a different mark, a population over the cap that
changed) a database destination is asked (``src.transfer.file_tie_rescue``:
full key tuple, at the mark's cursor instant, a NULL key by ``IS NULL``).
A route with no destination to ask (a file export) re-delivers the rows it
cannot place — an older bookmark's, or a population above the cap that
changed (round 13: refusing it stopped the stream for good) — at least once,
named on the run, and the mark moves on as usual.

The keys are also kept by size (round 13): above :data:`BYTE_BUDGET` bytes of
serialized keys (wide composite keys) the record keeps the digest instead, so
a watermark document stays far below MongoDB's 16 MB document limit.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any, Callable, Iterable

#: Most exact keys one watermark record keeps.
CAP = 10_000
#: Most bytes of serialized keys one watermark record keeps (about 1 MB).
BYTE_BUDGET = 1_000_000
FIELD = "tie_keys"
#: Most keys one run names in its summary.
_NAMED = 20


def key_token(rec: Any, columns: list[str]) -> str:
    """The row's exact key tuple as one token (``null`` for a NULL part)."""
    from services.value_serializer import key_identity_text

    row = rec if isinstance(rec, dict) else {}
    return json.dumps([key_identity_text(row.get(c)) for c in columns], ensure_ascii=False, separators=(",", ":"))


def population_digest(tokens: Iterable[str]) -> str:
    digest = hashlib.sha256()
    for token in sorted(tokens):
        digest.update(token.encode("utf-8"))
        digest.update(b"\n")
    return digest.hexdigest()


def cursor_part(mark: Any) -> str:
    from services.keyset_pagination import split_cursor_bookmark

    return split_cursor_bookmark(None if mark is None else str(mark), has_tiebreak=True)[0]


def stored_tie_record(cursor_key: str, columns: list[str]) -> tuple[str | None, dict[str, Any] | None]:
    """``(stored mark, its tie record)``; the record is None unless it was written with that mark and these keys."""
    if not cursor_key or not columns:
        return None, None
    from services.sync_cursor import get_watermark_record

    mark, meta = get_watermark_record(cursor_key)
    rec = (meta or {}).get(FIELD)
    if mark is None or not isinstance(rec, dict) or str(rec.get("mark")) != str(mark):
        return mark, None
    if [str(c) for c in rec.get("columns") or []] != [str(c) for c in columns]:
        return mark, None
    if not isinstance(rec.get("keys"), list) and not rec.get("digest"):
        return mark, None
    return mark, rec


class TieJudge:
    """Answers the rows at a stored mark's cursor value, and collects the keys for the next mark.

    ``ask(rows, watermark) -> indices not at the destination`` is the
    destination lookup for a route that has one; None for a file export.
    ``seen["watermark_tie"]`` records what was found.
    """

    def __init__(
        self, *, columns: list[str], cursor_key: str = "", ask: Callable[..., list[int]] | None = None,
        seen: dict[str, Any] | None = None,
    ) -> None:
        self.columns = [str(c) for c in columns if c]
        self.stored_mark, self.record = stored_tie_record(cursor_key, self.columns)
        keys = (self.record or {}).get("keys")
        self.keys = frozenset(str(k) for k in keys) if isinstance(keys, list) else None
        self.ask = ask
        self.seen = seen if seen is not None else {}
        self.written: set[str] = set()
        self._top_key: Any = None
        self._top: str | None = None
        self._tokens: set[str] = set()

    def applies(self, watermark: Any) -> bool:
        return self.record is not None and watermark is not None and str(watermark) == str(self.stored_mark)

    def judge(self, held: list[tuple[dict[str, Any], bool]], watermark: Any) -> tuple[list[dict], list[dict]]:
        """``(rows to write, rows already delivered)`` of the rows at the mark's cursor value.

        ``held`` pairs each row with the old key comparison's verdict (True:
        its key sorts after the mark's tie part).
        """
        rows = [r for r, _ in held]
        if not rows:
            return [], []
        tokens = [key_token(r, self.columns) for r in rows]
        redelivered = 0
        if self.applies(watermark) and self.keys is not None:
            write = [i for i, t in enumerate(tokens) if t not in self.keys]
            by = "bookmark_keys"
        elif self.ask is not None:
            write = sorted(set(self.ask(rows, watermark)))
            by = "destination"
        elif self.applies(watermark):
            if population_digest(tokens) == str(self.record.get("digest")):
                write, by = [], "bookmark_digest"
            else:
                # Round 13: the population counted there changed and no
                # destination can be asked which rows it holds. Deliver every
                # row at that value again (at least once, named on the run)
                # rather than stop the stream for good; the mark moves on.
                write, by, redelivered = list(range(len(rows))), "redelivered", len(rows)
                self.seen.setdefault("watermark_tie", {
                    "held": 0, "landed": 0, "written": 0, "written_keys": [], "by": by,
                })["reason"] = "over_cap"
        else:
            write, by, redelivered = self._older_bookmark(held, watermark)
            if redelivered or by == "redelivered":
                self.seen.setdefault("watermark_tie", {
                    "held": 0, "landed": 0, "written": 0, "written_keys": [], "by": by,
                })["reason"] = "older_bookmark"
        chosen = set(write)
        out = [rows[i] for i in write]
        landed = [r for i, r in enumerate(rows) if i not in chosen]
        self.written.update(tokens[i] for i in write)
        tie = self.seen.setdefault(
            "watermark_tie", {"held": 0, "landed": 0, "written": 0, "written_keys": [], "by": by}
        )
        tie["by"] = by
        tie["held"] += len(rows)
        tie["landed"] += len(landed)
        tie["written"] += len(out)
        tie["written_keys"] = (tie["written_keys"] + [tokens[i] for i in write])[:_NAMED]
        if redelivered:
            tie["redelivered"] = int(tie.get("redelivered") or 0) + redelivered
        return out, landed

    def _older_bookmark(self, held: list[tuple[dict[str, Any], bool]], watermark: Any) -> tuple[list[int], str, int]:
        """No record and no destination: deliver what the old tie part cannot place.

        The lone row at the mark's cursor value whose key is the mark's own tie
        part is the row that set the mark. Any other arrangement cannot be told
        apart from a row added there later, so every row at that value goes out
        again (at least once), and the ones the old comparison held are counted.
        """
        from services.keyset_pagination import split_cursor_bookmark

        tie = split_cursor_bookmark(str(watermark), has_tiebreak=True)[1]
        if len(held) == 1 and len(self.columns) == 1:
            value = held[0][0].get(self.columns[0]) if isinstance(held[0][0], dict) else None
            if value is not None and str(value).strip() == str(tie).strip():
                return [], "older_bookmark", 0
        return list(range(len(held))), "redelivered", sum(1 for _, after in held if not after)

    def observe(self, rows: Iterable[dict[str, Any]], cursor_of: Callable[[Any], str | None]) -> None:
        """Remember the keys at the highest cursor value seen (delivered or found delivered)."""
        from services.cursor_order import order_key

        for rec in rows:
            enc = cursor_of(rec)
            if enc is None:
                continue
            if enc != self._top:
                k = order_key(enc)
                if self._top_key is not None and k < self._top_key:
                    continue
                if self._top_key is None or k > self._top_key:
                    self._top, self._top_key, self._tokens = enc, k, set()
            self._tokens.add(key_token(rec, self.columns))

    def metadata(self, final_mark: Any) -> dict[str, Any]:
        """``{"tie_keys": ...}`` to store with ``final_mark``; ``{}`` when nothing is known at its cursor value."""
        from services.sync_cursor import compare_cursor_values

        if final_mark in (None, "") or not self.columns:
            return {}
        cur = cursor_part(final_mark)
        tokens = set(self._tokens) if self._top is not None and compare_cursor_values(self._top, cur) == 0 else set()
        prior = self.record if (
            self.record is not None and compare_cursor_values(cursor_part(self.stored_mark), cur) == 0
        ) else None
        if not tokens and prior is None:
            return {}
        out: dict[str, Any] = {"mark": str(final_mark), "columns": list(self.columns)}
        if prior is not None and self.keys is None:
            if not tokens:  # nothing seen there this run: the population is the one counted
                return {FIELD: {**out, "count": prior.get("count"), "digest": prior.get("digest")}}
            keys = set(tokens)
        else:
            keys = tokens | set(self.keys or ())
        if len(keys) <= CAP and _serialized_size(keys) <= BYTE_BUDGET:
            return {FIELD: {**out, "count": len(keys), "keys": sorted(keys)}}
        # Every row at this cursor value was read this run (a file or a batch
        # reads whole), delivered or found delivered: the population is these.
        return {FIELD: {**out, "count": len(tokens), "digest": population_digest(tokens)}}

    def reset(self) -> None:
        """Forget this run's answers (a COPY that declined wrote nothing)."""
        self.written.clear()
        self._top, self._top_key, self._tokens = None, None, set()

    def changed(self, meta: dict[str, Any]) -> bool:
        """Does ``meta`` (from :meth:`metadata`) say more than the stored record?"""
        rec = meta.get(FIELD) if isinstance(meta, dict) else None
        if not isinstance(rec, dict):
            return False
        if self.record is None:
            return True
        return {k: v for k, v in rec.items() if k != "mark"} != {k: v for k, v in self.record.items() if k != "mark"}

    def replay(self) -> "ReplayJudge":
        return ReplayJudge(self.columns, self.written)  # live: a replay made before the write ends sees it all


class ReplayJudge:
    """The same answer again without asking or collecting: a second parse of the
    file (its digest, its reconcile sample) keeps exactly the rows this run wrote."""

    def __init__(self, columns: list[str], written: set[str]) -> None:
        self.columns, self.written = list(columns), written

    def judge(self, held: list[tuple[dict[str, Any], bool]], watermark: Any) -> tuple[list[dict], list[dict]]:
        out, landed = [], []
        for rec, _ in held:
            (out if key_token(rec, self.columns) in self.written else landed).append(rec)
        return out, landed

    def observe(self, rows: Any, cursor_of: Any) -> None:
        return None


def settled_mark(stored: Any, high: Any) -> Any:
    """The mark to store: never below the stored one (a new key at its cursor value sorts anywhere)."""
    from services.sync_cursor import compare_cursor_values

    if high in (None, ""):
        return stored
    if stored in (None, "") or compare_cursor_values(str(high), str(stored)) > 0:
        return high
    return stored


def mark_to_store(judge: TieJudge | None, stored: Any, high: Any) -> tuple[Any, dict[str, Any]]:
    """``(mark, tie metadata)`` a run that reached ``high`` persists; ``(None, {})``: nothing to write.

    The mark never moves below the stored one, and a run that delivered new
    keys at the stored mark's own cursor value rewrites the same mark with them.
    """
    mark = settled_mark(stored, high)
    if mark in (None, ""):
        return None, {}
    meta = judge.metadata(mark) if judge is not None else {}
    if str(mark) != str(stored or "") or (judge is not None and judge.changed(meta)):
        return mark, meta
    return None, {}


def _serialized_size(keys: Iterable[str]) -> int:
    """Bytes the keys take in the stored record (each a JSON string in a list)."""
    return sum(len(json.dumps(k, ensure_ascii=False).encode("utf-8")) + 1 for k in keys)
