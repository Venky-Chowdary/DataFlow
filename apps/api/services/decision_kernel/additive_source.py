"""Find possible additive source changes since Validate.

Under ``propagate_columns`` / ``propagate_all`` a new source column is the
change the policy applies (DW-D344): CDC added ``tier`` and every later run
was refused because the live source fingerprint no longer matched the stamp.

The stamp holds the source fingerprint Validate took. A change is additive
only when removing some unmapped live source columns reproduces exactly that
fingerprint: every mapped column is still there with the same logical type
under the legacy fingerprint, and at least one column was added. That
fingerprint does not retain physical widths. Map declarations can detect
some hidden narrowing, but cannot prove the original physical source shape.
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
    source_db: str = "",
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
    if len({_fold(k) for k in types}) != len(types):
        return []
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
    # The legacy fingerprint collapses physical widths. It cannot prove a
    # mapped declaration stayed unchanged, but the approved Map may still
    # provide enough evidence to detect a narrowing that it would hide.
    from services.mapping_constraints import is_intentional_omit
    from services.schema_drift import classify_from_column_maps
    from services.type_system import integer_bit_width, normalize_logical_type

    live_by_name = {_fold(k): v for k, v in types.items()}
    for mapping in mappings or []:
        if not isinstance(mapping, dict) or is_intentional_omit(mapping):
            continue
        name = _fold(mapping.get("source"))
        declared_type = str(
            mapping.get("source_type") or mapping.get("inferred_type") or mapping.get("type") or ""
        ).strip()
        if not name or not declared_type:
            continue
        live_type = live_by_name[name]
        old_bits = integer_bit_width(declared_type)
        new_bits = integer_bit_width(live_type)
        if old_bits is not None and normalize_logical_type(live_type) in {"integer", "bigint"}:
            if new_bits is None or new_bits < old_bits:
                return []
        comparison = classify_from_column_maps(
            [name], {name: declared_type}, [name], {name: live_type},
            dest_db=source_db,
        )
        if comparison.get("breaking"):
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
