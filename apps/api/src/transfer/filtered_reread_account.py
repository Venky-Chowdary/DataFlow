"""Round 10: a filtered proof re-read that disagrees with the destination, key by key.

The verification ladder grades the destination against the source re-read
narrowed by the declared filter. When that re-read and the destination
disagree (MED-2) there are three different stories, and the run says which:

* the source moved on after the write — a landed row was deleted, its cursor
  moved out of the run's window, or its filter cells changed (the
  destination still holds what the filter kept). That is drift, explained,
  and not a failure;
* the re-read did not apply the filter as declared — a fresh, key-targeted
  look at the source's own filter keeps a row the re-read left out, or drops
  a row it kept. Positively shown, so the run fails closed;
* neither can be shown (a key the source keeps but the destination lacks, a
  row whose filter cells are not on the destination, no key, too many keys):
  the run is unproven, never green, and says the source changed or the filter
  column read differently.

Round 11: every explanation is positive evidence, and "cannot tell" never
explains. A deletion needs the same lookup to find a key the re-read and the
destination agree on; a row that left the filter needs the destination to
carry every filter cell as read (no ``omit``, ``upper``, ``mask_pii``), one of
them changed, and the written copy to pass the filter.

Keys are compared by the destination-typed fingerprint Gate-8 uses
(:func:`stream_boundary_keyed.boundary_cell`): a PostgreSQL ``CHAR(5)`` key
``'a    '`` and its MariaDB copy ``'a'`` are one key (round 10 item 1). With
no destination type for a key column nothing is compared exactly and the
result is unproven.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable

GONE = "gone"  # no such key at the source now
MOVED = "moved"  # its cursor is outside the run's window now
KEPT = "kept"  # the source's own filter keeps it
DROPPED = "dropped"  # the source's own filter drops it

#: The most disagreeing keys one run looks up at the source.
LOOKUP_CAP = 500

WRONG = "wrong"  # the re-read misapplied the filter (failed)
LEAK = "leak"  # the destination holds a row the filter drops, unchanged (failed)
UNACCOUNTED = "unaccounted"  # unproven


@dataclass
class Account:
    """Why the filtered re-read and the destination disagree (``kind`` "" when they reconcile)."""

    kind: str = ""
    why: str = ""
    keys: list[tuple] = field(default_factory=list)
    explained: dict[str, int] = field(default_factory=dict)


def key_types(dest_summary: dict[str, Any], mappings: list[dict] | None) -> dict[str, str]:
    """The destination type basis Gate-8 digests by (stamped, else mapped; physical wins)."""
    from services.reconciliation import overlay_physical_dest_types

    types = {
        str(m.get("target")): str(m.get("target_type") or m.get("inferredType"))
        for m in mappings or []
        if isinstance(m, dict) and m.get("target") and (m.get("target_type") or m.get("inferredType"))
    }
    stamped = dest_summary.get("gate8_digest_types")
    if isinstance(stamped, dict) and stamped:
        types = {**types, **{str(k): str(v) for k, v in stamped.items() if v}}
    return overlay_physical_dest_types(types, dest_summary.get("column_types") or dest_summary.get("target_types"))


def _type_of(types: dict[str, str], col: str) -> str:
    return str(types.get(col) or types.get(col.lower()) or "")


def _get(row: dict[str, Any], col: str) -> Any:
    if col in row:
        return row[col]
    hits = [k for k in row if isinstance(k, str) and k.lower() == col.lower()]
    return row[hits[0]] if len(hits) == 1 else None


class KeyPrint:
    """A row's whole key as the destination stores it (None: NULL or absent part)."""

    def __init__(self, key_cols: list[str], dest_type: str, types: dict[str, str]):
        self.cols, self.dest_type, self.types = list(key_cols), str(dest_type or ""), types
        self.typed = bool(key_cols) and all(_type_of(types, c) for c in key_cols)

    def cell(self, value: Any, col: str) -> str:
        from .stream_boundary_keyed import boundary_cell

        return boundary_cell(value, col, self.dest_type, self.types)

    def __call__(self, row: Any) -> tuple | None:
        if not isinstance(row, dict) or not self.cols:
            return None
        vals = [_get(row, c) for c in self.cols]
        if any(v is None for v in vals):
            return None
        if not self.typed:
            from services.value_serializer import key_identity_text

            return tuple(key_identity_text(v) for v in vals)
        return tuple(self.cell(v, c) for c, v in zip(self.cols, vals))


def _named(key_cols: list[str], keys: list[tuple], rows: dict[tuple, dict] | None = None) -> str:
    """``k = a, b`` spelled from the rows' own key values (a fingerprint is not for people)."""
    from services.value_serializer import key_identity_text

    def show(k: tuple) -> str:
        row = (rows or {}).get(k)
        if not isinstance(row, dict):
            return "/".join(str(p) for p in k)
        return "/".join(str(key_identity_text(_get(row, c))) for c in key_cols)

    shown = ", ".join(sorted(show(k) for k in keys)[:5])
    return f"{', '.join(key_cols)} = {shown}"


def _carries(row: dict[str, Any], col: str) -> bool:
    return col in row or sum(1 for k in row if isinstance(k, str) and k.lower() == col.lower()) == 1


def _left_filter(
    dest_row: dict | None, src_row: dict | None, pairs: list[tuple[str, str]], kp: KeyPrint,
    kept_when_written: Callable[[dict[str, Any]], bool | None] | None,
) -> bool | None:
    """Did a landed row leave the filter after the write? Round 11: only on positive evidence.

    True needs all three: the destination carries every filter cell as written
    (``pairs`` covers the whole filter through identity or typed-cast
    mappings), one of them differs from the source's now, and the
    destination's own copy passes the declared filter (the row was kept when
    written). False: every filter cell is unchanged. None — cannot tell (a
    cell the destination does not carry, or a written copy that does not
    pass): never an explanation.
    """
    if not pairs or not isinstance(dest_row, dict) or not isinstance(src_row, dict):
        return None
    if not all(_carries(dest_row, t) and _carries(src_row, s) for s, t in pairs):
        return None
    if all(kp.cell(_get(dest_row, t), t) == kp.cell(_get(src_row, s), t) for s, t in pairs):
        return False
    return True if kept_when_written is not None and kept_when_written(dest_row) is True else None


def account_filtered_reread(
    kept_rows: list[dict[str, Any]],
    target_rows: list[dict[str, Any]],
    *,
    kp: KeyPrint,
    overwrite: bool,
    own_rows: bool,
    landed: int,
    held_out: set[tuple],
    moved_rows: list[dict[str, Any]],
    lookup: Callable[[dict[tuple, dict[str, Any]]], dict[tuple, tuple[str, dict | None]] | None] | None,
    filter_pairs: list[tuple[str, str]],
    in_run: Callable[[dict[str, Any]], bool] | None = None,
    kept_when_written: Callable[[dict[str, Any]], bool | None] | None = None,
) -> Account:
    """Reconcile the filtered re-read with the destination, accounting for drift key by key.

    ``kept_rows`` / ``target_rows`` are the populations the ladder compares;
    ``moved_rows`` the re-read rows the filter kept past the window;
    ``lookup({key: row})`` answers ``{key: (state, source row)}`` for those
    keys only, or None when it cannot. ``own_rows``: every destination row is
    this run's write (an overwrite or a first load), so a landed row the
    filter drops unchanged is the writer's leak. ``filter_pairs``: the
    filter's (source, destination) columns that the mapping carries;
    ``in_run(row)``: a destination row this run could have written (its window);
    ``kept_when_written(dest_row)``: the declared filter passes the
    destination's copy of the filter cells (None: cannot tell).

    Round 11: every explanation is positive evidence. GONE counts only when
    the same lookup finds a control key the re-read and the destination
    agree on (a lookup that cannot spell the keys finds nothing, which is not
    a deletion); a key the lookup did not answer, and a row whose filter
    cells cannot be shown to have changed, stay open.
    """
    cols = kp.cols
    if not cols:
        return _keyless(kept_rows, target_rows, overwrite, landed)
    by_kept = {f: r for r in kept_rows if (f := kp(r)) is not None}
    kept = set(by_kept) - set(held_out)
    by_dest = {f: r for r in target_rows if (f := kp(r)) is not None}
    have = set(by_dest)
    names = {**by_kept, **by_dest}
    extras = kept - have
    short = landed - len(kept_rows)
    if overwrite:
        missing = have - kept
    else:  # only rows this run could have landed explain a shortfall
        missing = {f for f in have - kept if in_run is None or in_run(by_dest[f])} if short > 0 else set()
    if not extras and not missing and (overwrite or short <= 0):
        return Account()
    if not kp.typed:
        return Account(
            UNACCOUNTED,
            "its keys could not be matched to the destination's exactly: the destination's key column types are unknown",
        )
    moved = {kp(r) for r in moved_rows} & missing
    explained = {"moved": len(moved), "gone": 0, "left_filter": 0}
    look = (missing - moved) | extras
    if len(look) > LOOKUP_CAP:
        return Account(UNACCOUNTED, f"{len(look)} key(s) differ, more than one run looks up at the source")
    control = min(kept & have, key=str, default=None)
    ask = {f: by_dest.get(f) or by_kept.get(f) or {} for f in look}
    if look and control is not None:
        ask[control] = by_dest[control]
    states = (lookup(ask) if lookup else None) if look else {}
    if states is None:
        return Account(UNACCOUNTED, f"{len(look)} key(s) differ and the source could not be asked about them")
    gone_shown = control is not None and states.get(control, (GONE,))[0] in (KEPT, DROPPED, MOVED)
    dropped_wrong = [f for f in missing - moved if states.get(f, ("",))[0] == KEPT]
    kept_wrong = [f for f in extras if states.get(f, ("",))[0] == DROPPED]
    if dropped_wrong or kept_wrong:
        parts = []
        if dropped_wrong:
            parts.append(f"left out {len(dropped_wrong)} row(s) the source's own filter keeps ({_named(cols, dropped_wrong, names)})")
        if kept_wrong:
            parts.append(f"kept {len(kept_wrong)} row(s) the source's own filter drops ({_named(cols, kept_wrong, names)})")
        return Account(WRONG, "did not apply the filter as declared: it " + " and ".join(parts), dropped_wrong + kept_wrong)
    leaks, open_missing = [], []
    for f in missing - moved:
        state, src_row = states.get(f, ("", None))
        if state == MOVED or (state == GONE and gone_shown):
            explained["gone" if state == GONE else "moved"] += 1
            moved.add(f)
            continue
        changed = _left_filter(by_dest.get(f), src_row, filter_pairs, kp, kept_when_written) if state == DROPPED else None
        if changed:
            explained["left_filter"] += 1
            moved.add(f)
        elif changed is False and own_rows:
            leaks.append(f)
        else:
            open_missing.append(f)
    if leaks:
        return Account(
            LEAK,
            f"left out {len(leaks)} row(s) the destination holds and the source's own filter drops, "
            f"unchanged since the write ({_named(cols, leaks, names)}): the writer kept rows the filter excludes",
            leaks,
        )
    open_extras = sorted(extras, key=str)
    left = 0 if overwrite else landed - len(kept_rows) - len(moved)
    if not overwrite and left <= 0:
        open_missing = []
    if open_missing or open_extras:
        keys = open_missing + open_extras
        return Account(UNACCOUNTED, f"{len(keys)} key(s) could not be accounted for ({_named(cols, keys, names)})", keys, explained)
    if left > 0:
        return Account(
            UNACCOUNTED, f"it keeps {len(kept_rows)} row(s) where this run landed {landed}: "
            f"{left} landed row(s) could not be accounted for", [], explained,
        )
    return Account(explained=explained)


def _keyless(kept_rows: list[dict], target_rows: list[dict], overwrite: bool, landed: int) -> Account:
    n, have = len(kept_rows), len(target_rows)
    if (overwrite and n != have) or n > have or n < landed:
        return Account(
            UNACCOUNTED,
            f"it keeps {n} row(s) where the destination holds {have} and this run landed {landed}: "
            "with no key the rows could not be accounted for",
        )
    return Account()


def source_key_states(
    wanted: dict[tuple, dict[str, Any]],
    *,
    key_pairs: list[tuple[str, str]],
    kp: KeyPrint,
    read_raw: Callable[[list[Any]], list[dict[str, Any]]],
    judge_kept: Callable[[list[Any], list[dict[str, Any]]], list[dict[str, Any]]],
    window: Any,
) -> dict[tuple, tuple[str, dict | None]] | None:
    """``{key: (state, source row)}`` for ``wanted``, read by those keys only; None when unreadable."""
    from services.incremental_drift import IN_WINDOW

    first_src, first_tgt = key_pairs[0]
    values = list(dict.fromkeys(_get(r, first_tgt) for r in wanted.values() if isinstance(r, dict)))
    values = [v for v in values if v is not None]

    def fp_src(row: dict[str, Any]) -> tuple | None:
        return kp({tgt: _get(row, src) for src, tgt in key_pairs})

    try:
        raw = read_raw(values) if values else []
        kept = {fp_src(r) for r in (judge_kept(values, raw) if raw else [])}
    except Exception as exc:  # noqa: BLE001 - unproven, never a guess
        import logging

        logging.getLogger(__name__).info("filtered re-read key lookup unavailable: %s", type(exc).__name__)
        return None
    found = {f: r for r in raw if (f := fp_src(r)) in wanted}
    out: dict[tuple, tuple[str, dict | None]] = {}
    for f in wanted:
        row = found.get(f)
        if row is None:
            out[f] = (GONE, None)
        elif window is not None and window.position(row) != IN_WINDOW:
            out[f] = (MOVED, row)
        else:
            out[f] = (KEPT if f in kept else DROPPED, row)
    return out
