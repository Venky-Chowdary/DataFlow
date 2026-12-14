"""Destination-aware mapping constraints — enforce known target columns."""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any


def _norm(name: str) -> str:
    """Normalize internal whitespace/dashes to a single underscore while preserving
    leading and trailing underscores so `id` and `_id` stay distinct."""
    return re.sub(r"[\s-]+", "_", name.strip().lower())


_OMIT_TRANSFORMS = frozenset({"omit", "intentional_omit", "drop", "exclude"})


#: Every flag spelling a stored or posted mapping uses to say "not written".
#: The one definition the writer, read-back, parity, reversibility and key
#: logic share: a writer that missed ``omitted`` bound ``d`` into ``_id`` while
#: the read-back skipped it as omitted (D369).
_OMIT_FLAGS = ("intentional_omit", "intentionalOmit", "omit", "omitted")


def is_intentional_omit(mapping: Mapping[str, Any] | None) -> bool:
    """True when the operator explicitly excluded this source from the write map."""
    if not mapping:
        return False
    if any(mapping.get(flag) for flag in _OMIT_FLAGS):
        return True
    for key in ("transform", "engine_transform", "engineTransform"):
        raw = str(mapping.get(key) or "").strip().lower()
        if raw in _OMIT_TRANSFORMS:
            return True
    return False


def write_mappings(mappings: list[dict] | None) -> list[dict]:
    """Mappings that participate in DDL / row projection (excludes intentional omits)."""
    return [m for m in (mappings or []) if not is_intentional_omit(m)]


def verify_write_pairs(
    mappings: list[dict] | None,
    *,
    key_target: str = "",
    key_source: str = "",
) -> list[tuple[str, str]]:
    """``(source, destination)`` columns a re-read may select.

    An omitted column is not on the destination, so selecting it fails the
    poll (``Invalid column name``) and fails a run whose cells were exact
    (D409). A rename is verified under the destination name. The key is
    always included so a tampered row can be named.
    """
    pairs: list[tuple[str, str]] = []
    for mapping in write_mappings(mappings):
        source = str(mapping.get("source") or mapping.get("source_column") or "").strip()
        target = str(mapping.get("target") or mapping.get("target_column") or "").strip()
        if not source or not target:
            continue
        pairs.append((source, target))
    key = str(key_target or "").strip()
    if key and not any(target == key for _source, target in pairs):
        pairs.append((str(key_source or key).strip() or key, key))
    return pairs


def known_target(name: str, target_columns: list[str]) -> bool:
    """True when name matches a declared destination column (case/underscore insensitive)."""
    if not target_columns:
        return True
    from services.semantic_mapper import name_identical

    needle = _norm(name)
    # ``name_identical`` is the one owner of "same column" (case, separators,
    # transliteration, sanitiser spellings); ``_norm`` keeps the whitespace /
    # dash fold this module always had.
    return any(name_identical(name, col) or _norm(col) == needle for col in target_columns)


def _is_create_new_mapping(m: dict) -> bool:
    """True when the mapper intentionally proposes ADD COLUMN / create-new DDL."""
    if m.get("create_new"):
        return True
    strategy = str(m.get("assignment_strategy") or "")
    return strategy in {"create_compatible_new", "identity_passthrough"}


def enforce_destination_constraints(
    mappings: list[dict],
    target_columns: list[str],
    *,
    confidence_floor: float = 0.55,
    target_schemas: list[dict] | None = None,
) -> tuple[list[dict], list[str], list[str]]:
    """
    Keep mappings whose target exists in the destination schema.

    Create-new / ADD COLUMN proposals (ObjectId→new VARCHAR, etc.) are kept
    even when the target is not yet on the destination — blocking them emptied
    Transfer Studio Map after type-safe remaps.

    Returns (kept_mappings, dropped_sources, invented_targets).
    """
    if not target_columns:
        return mappings, [], []

    kept: list[dict] = []
    dropped: list[str] = []
    invented: list[str] = []
    schema_by_name = {
        str(s.get("name") or ""): s for s in (target_schemas or []) if s.get("name")
    }
    from services.mapping_engine_contract import is_operator_locked, waives_key_rule
    from services.semantic_mapper import mapping_violates_key_rule

    for m in mappings:
        src = m["source"]
        tgt = m["target"]
        if mapping_violates_key_rule(
            src,
            tgt,
            schema_by_name.get(tgt),
            operator_locked=waives_key_rule(m),
        ):
            dropped.append(src)
            continue
        if _is_create_new_mapping(m):
            out = dict(m)
            out["create_new"] = True
            kept.append(out)
            continue
        if not known_target(tgt, target_columns):
            invented.append(src)
            dropped.append(src)
            continue
        # The floor judges engine proposals; an operator's own row (a stored
        # plan often carries no confidence) is not the engine's to drop.
        conf = float(m.get("confidence") or 0.0)
        if conf < confidence_floor and not is_operator_locked(m):
            dropped.append(src)
            continue
        out = dict(m)
        # Resolve canonical target spelling from the destination schema.
        # Prefer an exact (case-insensitive) match so columns like `id` and
        # `_id` do not collapse to the first normalized hit.
        from services.semantic_mapper import name_identical

        exact = next((c for c in target_columns if name_identical(tgt, c)), None)
        canon = exact or next((c for c in target_columns if _norm(c) == _norm(tgt)), tgt)
        if mapping_violates_key_rule(
            src,
            canon,
            schema_by_name.get(canon) or schema_by_name.get(tgt),
            operator_locked=waives_key_rule(out),
        ):
            dropped.append(src)
            continue
        out["target"] = canon
        kept.append(out)

    return kept, dropped, invented


def detect_duplicate_targets(mappings: list[dict]) -> list[str]:
    seen: dict[str, str] = {}
    dupes: list[str] = []
    for m in mappings:
        if is_intentional_omit(m) or not m.get("target"):
            continue
        key = _norm(m["target"])
        if key in seen and seen[key] != m["source"]:
            dupes.append(m["target"])
        seen[key] = m["source"]
    return dupes


def unmapped_sources(source_columns: list[str], mappings: list[dict]) -> list[str]:
    """Sources with no write mapping and no intentional-omit policy.

    A row that names a source but carries no target and no omission policy
    used to count as accounted, so a mapping the pipeline had already dropped
    kept its source out of this list and the column left silently.
    """
    return classify_source_coverage(source_columns, mappings)["unaccounted"]


#: Transforms that carry a value with every key intact: the identity set
#: (``transform_engine._IDENTITY_TRANSFORMS``) and the JSON document carry.
_WHOLE_VALUE_TRANSFORMS = frozenset({
    "", "none", "identity", "passthrough", "string", "varchar", "text",
    "json", "parse_json", "to_json",
})


def writes_value_whole(mapping: Mapping[str, Any] | None) -> bool:
    """True when this mapping writes its source value whole, keys untouched.

    A transform other than a pass-through or the JSON carry, a code crosswalk
    or a pipeline can drop or rewrite what the value holds, so it is not whole.
    """
    if not mapping or is_intentional_omit(mapping) or not str(mapping.get("target") or "").strip():
        return False
    for key in ("transform", "engine_transform", "engineTransform"):
        if str(mapping.get(key) or "").strip().lower() not in _WHOLE_VALUE_TRANSFORMS:
            return False
    return not any(mapping.get(key) for key in ("code_crosswalk", "pipeline", "column_pipeline", "steps"))


def carried_by_parent(
    column: str,
    mappings: list[dict] | None,
    lineage: Mapping[str, str] | None,
) -> str:
    """The source column whose whole value carries ``column``, or ``""``.

    ``lineage`` is the flattener's ``{child: parent}`` (never a name-prefix
    guess). Any ancestor written whole carries the child: its keys travel
    inside that column. Lead decision on G13 (27 Nov).
    """
    if not lineage:
        return ""
    parents = {_norm(str(k)): str(v) for k, v in lineage.items() if str(k).strip() and str(v).strip()}
    whole = {
        _norm(str(m.get("source") or "")): str(m.get("source") or "")
        for m in mappings or []
        if isinstance(m, dict) and writes_value_whole(m)
    }
    seen: set[str] = set()
    node = _norm(column)
    while node in parents and node not in seen:
        seen.add(node)
        parent = parents[node]
        if _norm(parent) in whole:
            return whole[_norm(parent)]
        node = _norm(parent)
    return ""


def classify_source_coverage(
    source_columns: list[str] | None,
    mappings: list[dict] | None,
    lineage: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Account for every source column: written, declared omitted, or neither.

    A source column the operator never mentioned is not a decision — it is an
    unanswered question. Writing anyway drops it silently, which is the failure
    mode this product exists to prevent (30 source columns into a 20-column
    destination must not quietly become 20). Callers gate on
    ``unaccounted``; ``omitted`` is the operator's recorded decision and
    belongs in the decision artifact and proof bundle.
    """
    cols = [str(c) for c in (source_columns or []) if str(c).strip()]
    written: list[str] = []
    omitted: list[str] = []
    for m in mappings or []:
        if not isinstance(m, dict):
            continue
        src = str(m.get("source") or "").strip()
        if not src:
            continue
        if is_intentional_omit(m):
            omitted.append(src)
        elif str(m.get("target") or "").strip():
            written.append(src)
    written_l = {_norm(s) for s in written}
    omitted_l = {_norm(s) for s in omitted}
    undecided = [c for c in cols if _norm(c) not in written_l and _norm(c) not in omitted_l]
    # A flattened child whose parent object is written whole is carried inside
    # it: its values reach the destination, so it is not an undecided column.
    carried = [
        {"column": c, "parent": parent}
        for c in undecided
        if (parent := carried_by_parent(c, mappings, lineage))
    ]
    carried_l = {_norm(e["column"]) for e in carried}
    unaccounted = [c for c in undecided if _norm(c) not in carried_l]
    return {
        "source_count": len(cols),
        "written": written,
        "omitted": omitted,
        "carried": carried,
        "unaccounted": unaccounted,
        "accounted": len(cols) - len(unaccounted),
        "complete": not unaccounted,
    }


def dest_exists_write_column_names(
    *,
    target_schema: dict[str, Any] | None = None,
    dest_extra: dict[str, Any] | None = None,
) -> list[str]:
    """Dest column names for dest-exists overwrite retain (G13).

    Overwrite dest-exists clears live *types* so recreate is not typed against
    the doomed carrier (``_destination_schema_probe`` returns ``{}``). Column
    *names* still live on ``overwrite_replaced_column_types`` /
    ``schema_nullability`` so extra source stays unaccounted instead of becoming
    an invented dest column.
    """
    extra = dest_extra or {}
    for src in (
        target_schema,
        extra.get("overwrite_replaced_column_types"),
        extra.get("schema_types"),
        extra.get("schema_nullability"),
    ):
        if isinstance(src, dict) and src:
            names = [str(k).strip() for k in src.keys() if str(k).strip()]
            if names:
                return names
        if isinstance(src, (list, tuple)):
            names = [str(x).strip() for x in src if str(x).strip()]
            if names:
                return names
    return []


def retain_dest_exists_write_mappings(
    mappings: list[dict] | None,
    dest_columns: list[str] | None,
) -> list[dict]:
    """Dest-exists overwrite writes dest columns only.

    Extra source columns stay unaccounted so G13 can block. Inventing a
    create-new dest column from source position is the dest-exists jumble
    (write by dest name — never source position).
    """
    from connectors.sql_identifiers import sanitize_identifier, sanitized_spellings

    dest = {_norm(c) for c in (dest_columns or []) if str(c).strip()}
    if not dest:
        return list(mappings or [])
    # The table DataFlow created holds sanitised names (``Café`` -> ``Caf_``).
    # A source spelled differently from its column resolves through the
    # sanitiser's own mapping, and the write targets the column that exists
    # (D55) - otherwise drift reads the original spelling as a new column.
    dest_by_sanitised = {
        sanitize_identifier(str(c)).lower(): str(c).strip()
        for c in (dest_columns or [])
        if str(c).strip()
    }
    kept: list[dict] = []
    for m in mappings or []:
        if not isinstance(m, dict):
            continue
        if is_intentional_omit(m):
            kept.append(m)
            continue
        tgt = str(m.get("target") or "").strip()
        if not tgt:
            continue
        # Run 1 may predate transliteration (``Caf_``) or follow it (``cafe``).
        actual = next(
            (dest_by_sanitised[k] for k in sorted(sanitized_spellings(tgt)) if k in dest_by_sanitised),
            None,
        )
        if actual and actual != tgt:
            kept.append({**m, "target": actual})
        elif _norm(tgt) in dest:
            kept.append(m)
    return kept


def mapping_plan_summary(
    *,
    source_columns: list[str],
    target_columns: list[str],
    mappings: list[dict],
    dropped_sources: list[str] | None = None,
    invented_targets: list[str] | None = None,
) -> dict[str, Any]:
    dropped = dropped_sources or []
    invented = invented_targets or []
    active = write_mappings(mappings)
    omitted = [m for m in mappings if is_intentional_omit(m)]
    dupes = detect_duplicate_targets(mappings)
    unmapped = unmapped_sources(source_columns, mappings)
    coverage = len(active) / max(len(source_columns), 1)
    return {
        "source_count": len(source_columns),
        "target_count": len(target_columns),
        "mapped_count": len(active),
        "omitted_count": len(omitted),
        "coverage_pct": round(coverage * 100, 1),
        "unmapped_sources": unmapped,
        "dropped_sources": dropped,
        "intentional_omits": [str(m.get("source") or "") for m in omitted if m.get("source")],
        "invented_targets_blocked": invented,
        "duplicate_targets": dupes,
        "requires_review_count": sum(1 for m in active if m.get("requires_review")),
        "low_confidence_count": sum(1 for m in active if float(m.get("confidence", 0)) < 0.75),
    }
