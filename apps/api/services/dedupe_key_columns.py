"""The declared dedupe key, read against the rows it collapses (D402 review).

``dedupe_key`` is operator text. It used to be used as typed:

* a key naming no column (``idx``) or the right column in another case
  (``ID`` for ``id``) collapsed nothing, since every row's key was ``None``,
  so both copies landed under a green job;
* ``3`` and `` 3`` (or ``03``, ``3.0``) are two keys to the text collapse and
  one key to a numeric destination column, so both copies landed and the
  post-write check failed only after the overwrite had replaced the table.

:func:`resolve_key_columns` matches the key to the source columns (exact, else
one case-insensitive match, disclosed) and refuses a missing or ambiguous one
before anything is written. :func:`numeric_key_columns` names the key columns
compared as numbers, the way the destination will compare them.
"""

from __future__ import annotations

import re
from decimal import Decimal, InvalidOperation
from typing import Any, Iterable

RESOLVED_KEY = "dedupe_key_resolved"
NOTE_KEY = "dedupe_key_note"
_NUMERIC = re.compile(
    r"^(?:(?:big|small|tiny|medium)?int(?:eger)?\d*|(?:u?int)\d+|float\d*|double(?: precision)?"
    r"|decimal|numeric|number|real|long|short)$"
)


class DedupeKeyColumnRefused(ValueError):
    """The declared dedupe key names no source column, or more than one."""


def row_columns(rows: Iterable[Any], *, scan: int = 1000) -> list[str]:
    """The column names the rows carry (ordered union of the first ``scan`` rows)."""
    seen: dict[str, None] = {}
    for index, row in enumerate(rows):
        if index >= scan:
            break
        if isinstance(row, dict):
            for col in row:
                seen.setdefault(str(col), None)
    return list(seen)


def parse_key(raw: Any) -> list[str]:
    """``"id, name"`` / ``"id;name"`` → ``["id", "name"]``."""
    return [p.strip() for p in str(raw or "").replace(";", ",").split(",") if p.strip()]


def normalize_key(raw: Any) -> str:
    """One spelling of a key list: ``"id , name"`` and ``"id,name"`` are the same key."""
    return ",".join(parse_key(raw))


def resolve_key_columns(keys: list[str], columns: list[str]) -> tuple[list[str], str]:
    """``(columns to collapse on, disclosure or "")``; refuses a key the rows lack.

    An exact name is used as is. Otherwise one case-insensitive match is used
    and disclosed. No match, or several, refuses: nothing has been written.
    """
    if not columns:
        return list(keys), ""  # no rows: nothing to collapse, nothing to name
    exact = set(columns)
    resolved: list[str] = []
    notes: list[str] = []
    for key in keys:
        if key in exact:
            resolved.append(key)
            continue
        folded = [c for c in columns if c.strip().casefold() == key.strip().casefold()]
        if len(folded) == 1:
            resolved.append(folded[0])
            notes.append(f"dedupe_key {key!r} matched the source column {folded[0]!r} (case differs)")
            continue
        shown = ", ".join(columns[:12]) + (" …" if len(columns) > 12 else "")
        if folded:
            raise DedupeKeyColumnRefused(
                f"dedupe_key {key!r} matches more than one source column by case "
                f"({', '.join(folded)}). Name the exact column. Nothing was written."
            )
        raise DedupeKeyColumnRefused(
            f"dedupe_key {key!r} is not a column of the source (columns: {shown}). "
            "Name an existing column. Nothing was written."
        )
    return resolved, "; ".join(notes)


def _is_numeric_type(raw: Any) -> bool:
    base = str(raw or "").strip().lower().split("(", 1)[0].strip()
    return bool(base) and bool(_NUMERIC.match(base))


def numeric_key_columns(keys: list[str], column_types: Any = None, mappings: Any = None) -> set[str]:
    """Key columns whose values compare as numbers on the destination.

    Numeric when the source column is typed numeric and no mapping sends it to
    a non-numeric target (an existing text column keeps ``03`` and ``3`` apart).
    """
    types = {str(k).casefold(): v for k, v in dict(column_types or {}).items()}
    targets: dict[str, str] = {}
    for m in mappings or []:
        if isinstance(m, dict) and m.get("source") and m.get("target_type"):
            targets[str(m["source"]).casefold()] = str(m["target_type"])
    out: set[str] = set()
    for key in keys:
        folded = key.casefold()
        if not _is_numeric_type(types.get(folded)):
            continue
        if folded in targets and not _is_numeric_type(targets[folded]):
            continue
        out.add(key)
    return out


def canonical_key_value(value: Any) -> Any:
    """A numeric key cell as the number it is (``' 3'``, ``'03'``, ``'3.0'`` → 3); else as is."""
    if isinstance(value, bool) or value is None:
        return value
    try:
        number = Decimal(str(value).strip())
    except (InvalidOperation, ValueError):
        return value
    if not number.is_finite():
        return value
    return ("\x00num", number.normalize() if number else Decimal(0))
