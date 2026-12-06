"""Which destination rows an incremental_append transform proof grades (D359).

``incremental_append`` keeps every version of a key (R6). A read-back scoped by
key alone returns the earlier versions too, so a correct new version looked
untransformed. The run's cursor window selects exactly the versions this run
appended (R9: verify exactly this run's writes).

The window is used only when it can be: the run recorded it, and the cursor
column lands under a mapped destination column. Otherwise the proof keeps the
key-scoped read-back it always had. A run that was verifiable stays verifiable;
it never becomes "unverifiable" because a window is missing.
"""

from __future__ import annotations

from typing import Any

INCREMENTAL_APPEND_MODES = frozenset({"incremental_append", "incremental_append_only"})


def append_versions_by_window(
    dest_summary: dict[str, Any] | None,
    sync_mode: str,
    mappings: list[dict[str, Any]] | None,
    digest_cols: list[str],
) -> bool:
    """True when the proof should scope the destination by this run's cursor window."""
    from services.incremental_drift import RunWindow
    from services.sync_cursor import normalize_sync_mode

    if normalize_sync_mode(sync_mode or "", default="") not in INCREMENTAL_APPEND_MODES:
        return False
    summary = dest_summary if isinstance(dest_summary, dict) else {}
    window = RunWindow.from_summary(summary)
    if window is None:
        return False
    to_target = {
        str(m.get("source")): str(m.get("target"))
        for m in (mappings or [])
        if isinstance(m, dict) and m.get("source") and m.get("target")
    }
    dest_cursor = to_target.get(window.cursor, window.cursor)
    return dest_cursor in set(digest_cols or [])


def at_seed_tie(window: Any, row: Any) -> bool:
    """True when ``row`` sits in the tie group at an inclusive seed (D359).

    The run re-reads ``cursor >= watermark`` and the boundary dedupe drops the
    tie peers an earlier run already appended. Those peers are inside the
    window but are not this run's write: their stored copy predates any column
    added since (``ADD COLUMN tier DEFAULT 1`` gives the re-read a value the
    stored copy never had), so neither side of them is this run's proof.
    """
    from services.keyset_pagination import split_cursor_bookmark
    from services.sync_cursor import compare_cursor_values, watermark_is_composite
    from services.value_serializer import present_cell_text

    if window is None or not getattr(window, "seed_inclusive", False) or not window.seed:
        return False
    if not isinstance(row, dict):
        return False
    text = present_cell_text(row.get(window.cursor))
    if text is None:
        return False
    seed, _ = split_cursor_bookmark(str(window.seed), has_tiebreak=watermark_is_composite(window.seed))
    return compare_cursor_values(text, seed) == 0
