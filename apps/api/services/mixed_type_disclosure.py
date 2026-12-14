"""Say when a few stray values turn a typed file column into text (D319, R3, R8).

Type inference keeps a file column numeric when a few stray words sit among
numbers (``schema_inference._count_stray_numeric_votes``, below
``INVALID_CALENDAR_MAX_SHARE``) and quarantines those rows. A column mapped to
text anyway (the operator kept TEXT, or the source was typed text) used to be
silent: the plan listed the bad date in the same row as an issue and said
nothing about the integer column it had made text.

:func:`mixed_type_text_warnings` names each column the plan writes as text
whose sampled values are otherwise of one numeric or temporal type, how many
values are not, which ones, and the remedy the operator has: remap the column
to that type and accept cast & continue, so the stray rows are quarantined
with their reason instead of the whole column changing type. It only reads
the plan's own mappings and sample, so the plan says exactly what Execute
will create.
"""

from __future__ import annotations

from collections import Counter
from typing import Any

#: Value classes a text column is "really" made of, with their plain name.
_TYPED_CLASSES = {
    "INTEGER": "integer",
    "DECIMAL": "number",
    "DATE": "date",
    "TIMESTAMP": "timestamp",
    "TIMESTAMPTZ": "timestamp",
}


def _is_text(type_name: Any) -> bool:
    from services.type_system import normalize_logical_type

    return normalize_logical_type(str(type_name or "")) in {"string", "text"}


def _column_finding(column: str, values: list[str]) -> dict[str, Any] | None:
    from connectors.sql_temporal import INVALID_CALENDAR_MAX_SHARE
    from services.schema_inference import classify_value

    classes = [classify_value(v, field_name=column) for v in values]
    typed = Counter(c for c in classes if c in _TYPED_CLASSES)
    if not typed:
        return None
    numeric_hits = typed.get("INTEGER", 0) + typed.get("DECIMAL", 0)
    candidates = [(count, name) for name, count in typed.items() if name not in {"INTEGER", "DECIMAL"}]
    if numeric_hits:
        candidates.append((numeric_hits, "DECIMAL" if typed.get("DECIMAL") else "INTEGER"))
    hits, dominant = max(candidates)
    if dominant in {"DATE", "TIMESTAMP", "TIMESTAMPTZ"} and len(
        set(typed) & {"DATE", "TIMESTAMP", "TIMESTAMPTZ"}
    ) > 1:
        return None
    accepted = {"INTEGER", "DECIMAL"} if dominant == "DECIMAL" else {dominant}
    strays = [v for v, c in zip(values, classes) if c not in accepted]
    if not strays:
        return None
    if len(strays) >= INVALID_CALENDAR_MAX_SHARE * len(values):
        return None  # a column this mixed is text, not a typed column with strays
    return {
        "column": column,
        "dominant_type": dominant,
        "typed_values": hits,
        "stray_values": len(strays),
        "sampled_values": len(values),
        "examples": list(dict.fromkeys(strays))[:3],
    }


def mixed_type_text_warnings(
    mappings: list[dict] | None, sample_rows: list[dict] | None
) -> list[dict[str, Any]]:
    from services.value_serializer import evidence_text

    rows = [r for r in (sample_rows or []) if isinstance(r, dict)]
    if not rows:
        return []
    out: list[dict[str, Any]] = []
    for m in mappings or []:
        if not isinstance(m, dict) or not _is_text(m.get("target_type")):
            continue
        if not _is_text(m.get("source_type") or "VARCHAR"):
            continue  # a typed source column is not inferred from its values
        source = str(m.get("source") or "")
        values = [
            evidence_text(r.get(source))
            for r in rows
            if r.get(source) is not None and str(r.get(source)).strip()
        ]
        finding = _column_finding(source, [v for v in values if v.strip()])
        if finding is None:
            continue
        kind = _TYPED_CLASSES[finding["dominant_type"]]
        target = str(m.get("target") or source)
        shown = ", ".join(repr(v) for v in finding["examples"])
        article = "an" if kind == "integer" else "a"
        out.append({
            "id": "mixed_type_text",
            "message": (
                f"{target}: mapped to text; {finding['stray_values']} of "
                f"{finding['sampled_values']} sampled value(s) are not {article} {kind} "
                f"({shown}); the other {finding['typed_values']} are. "
                f"To use {article} {kind} destination column, remap {target} to "
                f"{finding['dominant_type']} in Map and accept cast & continue: "
                "rows that fail the cast can be quarantined according to the run's rejection policy."
            ),
            "details": {**finding, "target": target, "target_type": m.get("target_type")},
        })
    return out
