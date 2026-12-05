"""Prove a source change since Validate is only columns propagate will add.

Under ``propagate_columns`` / ``propagate_all`` a new source column is the
change the policy applies (DW-D344): CDC added ``tier`` and every later run
was refused because the live source fingerprint no longer matched the stamp.

The stamp holds the source fingerprint Validate took. A change is additive
only when removing some unmapped live source columns reproduces exactly that
fingerprint: every mapped column is still there with the same type (as the
fingerprint grades types), and at least one column was really added. A
dropped, renamed or retyped mapped column never reproduces it, so the source
drift refusal stands (PR #448 review: a ``bigint`` → ``numeric(20,6)`` change
hidden behind an added column passed).
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from itertools import combinations
from typing import Any

#: Unmapped columns tried one subset at a time up to this many; above it only
#: "all of them were added" is tried (a wider search would only add guesses).
_SUBSET_LIMIT = 4


def _fold(name: Any) -> str:
    return str(name or "").strip().casefold()


def policy_propagates(schema_policy: str | None) -> bool:
    return str(schema_policy or "").strip().lower() in {"propagate_columns", "propagate_all"}


def _unmapped_subsets(unmapped: list[str]) -> Iterator[tuple[str, ...]]:
    if len(unmapped) > _SUBSET_LIMIT:
        yield tuple(unmapped)
        return
    for size in range(len(unmapped), 0, -1):
        yield from combinations(unmapped, size)


def additive_source_candidates(
    *,
    mappings: list[dict[str, Any]] | None,
    source_column_types: Mapping[str, str] | None,
    source_fingerprint: str,
    schema_policy: str | None,
) -> list[tuple[str, frozenset[str]]]:
    """``(fingerprint before the add, added columns)`` pairs, most columns first.

    Empty unless the policy propagates, the live source types are known and
    are the ones ``source_fingerprint`` was taken over, every mapped source
    column is still present, and at least one live column is unmapped.
    """
    fp_now = str(source_fingerprint or "").strip()
    if not policy_propagates(schema_policy) or not fp_now or not source_column_types:
        return []
    from services.schema_fingerprint import live_source_schema_fingerprint

    types = {str(k): str(v) for k, v in source_column_types.items() if str(k).strip()}
    if live_source_schema_fingerprint(types, authoritative=True) != fp_now:
        return []
    mapped = {
        _fold(m.get("source"))
        for m in (mappings or [])
        if isinstance(m, dict) and _fold(m.get("source"))
    }
    present = {_fold(k) for k in types}
    if not mapped or not mapped <= present:
        return []
    unmapped = [k for k in types if _fold(k) not in mapped]
    out: list[tuple[str, frozenset[str]]] = []
    for subset in _unmapped_subsets(unmapped):
        added = frozenset(_fold(k) for k in subset)
        before = {k: v for k, v in types.items() if _fold(k) not in added}
        fp = str(live_source_schema_fingerprint(before, authoritative=True))
        if fp:
            out.append((fp, added))
    return out


def propagated_dest_columns(
    added: frozenset[str], live_column_types: Mapping[str, str] | None
) -> frozenset[str]:
    """The added source columns a previous run already propagated to the destination."""
    return frozenset(_fold(k) for k in (live_column_types or {}) if _fold(k) in added)


def dest_fingerprint_before_propagation(
    *,
    dest_fingerprint: str,
    live_column_types: Mapping[str, str] | None,
    propagated: frozenset[str],
    sync_mode: str,
) -> str | None:
    """The live destination fingerprint without the columns propagate added.

    ``dest_fingerprint`` itself when nothing was propagated yet; None when the
    live types are not the ones that fingerprint was taken over.
    """
    if not propagated:
        return dest_fingerprint
    from services.schema_fingerprint import live_dest_schema_fingerprint

    live = {str(k): str(v) for k, v in (live_column_types or {}).items() if str(k).strip()}
    if live_dest_schema_fingerprint(
        live, destination_table_exists=True, sync_mode=sync_mode
    ) != dest_fingerprint:
        return None
    before = {k: v for k, v in live.items() if _fold(k) not in propagated}
    return str(live_dest_schema_fingerprint(
        before, destination_table_exists=True, sync_mode=sync_mode
    ))


__all__ = [
    "additive_source_candidates",
    "dest_fingerprint_before_propagation",
    "policy_propagates",
    "propagated_dest_columns",
]
