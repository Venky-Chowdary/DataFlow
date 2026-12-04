"""Execute creates the table Validate sized — one source of truth for widths.

Validate re-projects every create-new carrier from the type it judges the
source against and only ever widens it (``decision_kernel.invent``), then
proves the population fits *that* carrier. Execute used to keep the mapping
Map stamped from its 8-row automap and carried back only the widens the
population scan itself proposed, so a column Validate had already widened
(``NUMERIC(2,1)`` -> ``NUMERIC(3,1)``) reached the CREATE at the Map width and
the load quarantined the rows Validate had just proved fit (QA round 11,
``clean.parquet``: 491 of 500 rows).

:func:`adopt_validate_create_widths` applies both: the population scan's proven
widens and Validate's stamped create-new widths. Only widenings are adopted —
never a narrower or different-family type, never over an operator's choice.
"""

from __future__ import annotations

import re
from typing import Any, Mapping

_TYPE_KEYS = ("target_type", "dest_type", "destination_type", "destType")


_DECIMAL_SPELLING = re.compile(
    r"^\s*(?:DECIMAL|NUMERIC|NUMBER|DEC)\s*(?:\(\s*(\d+)\s*(?:,\s*(-?\d+)\s*)?\))?\s*$",
    re.I,
)


# A bare DECIMAL/NUMBER is a fixed precision on these engines; elsewhere
# (PostgreSQL NUMERIC, Oracle NUMBER) it is unbounded.
_BARE_DECIMAL_DIGITS: dict[str, tuple[int, int]] = {
    "mysql": (10, 0), "mariadb": (10, 0), "sqlserver": (18, 0), "mssql": (18, 0),
    "snowflake": (38, 0),
}


def _decimal_digits(type_sql: str, dest_db: str) -> tuple[int, int] | None | bool:
    """``(integer digits, scale)`` of a decimal spelling; None when unbounded.

    False when ``type_sql`` is not a decimal spelling. ``DECIMAL(p)`` is scale
    0, and a bare ``DECIMAL`` is ``DECIMAL(10,0)`` on MySQL/MariaDB, (18,0) on
    SQL Server and (38,0) on Snowflake (unbounded on PostgreSQL and Oracle).
    """
    m = _DECIMAL_SPELLING.match(str(type_sql or ""))
    if not m:
        return False
    if m.group(1) is None:
        return _BARE_DECIMAL_DIGITS.get((dest_db or "").strip().lower())
    precision, scale = int(m.group(1)), int(m.group(2) or 0)
    return precision - scale, scale


def _decimal_widens(have: str, want: str, dest_db: str) -> bool | None:
    """Whether decimal ``want`` holds every value of decimal ``have``; None if either is not one.

    Fixed-point holds fixed-point when it keeps at least the integer digits
    and the scale. An unbounded decimal never fits a fixed one; into an
    unbounded one (Oracle's 38-digit NUMBER) the engine rules decide.
    """
    h, w = _decimal_digits(have, dest_db), _decimal_digits(want, dest_db)
    if h is False or w is False or w is None:
        return None  # not decimals, or into an unbounded one: the engine rules decide
    if not isinstance(w, tuple) or not isinstance(h, tuple):
        return False  # unbounded into a fixed precision
    return w != h and w[0] >= h[0] and w[1] >= h[1]


def _is_widening(have: str, want: str, dest_db: str) -> bool:
    from services.type_system import is_lossy_coercion, normalize_logical_type

    if not want or want.strip().upper() == (have or "").strip().upper():
        return False
    if not have:
        return False
    if normalize_logical_type(have) != normalize_logical_type(want):
        return False
    # Decimal digits decide on their own: DECIMAL(10,2) -> DECIMAL(10) loses
    # the scale, and a MySQL bare DECIMAL (10,0) -> DECIMAL(12,2) gains digits.
    decided = _decimal_widens(have, want, dest_db)
    if decided is not None:
        return decided
    try:
        return not is_lossy_coercion(have, want, dest_db=dest_db) and is_lossy_coercion(
            want, have, dest_db=dest_db
        )
    except Exception:  # noqa: BLE001 - an undecidable pair is not adopted
        return False


def adopt_validate_create_widths(
    mappings: list[dict[str, Any]],
    preflight: Mapping[str, Any] | None,
    *,
    dest_db: str = "",
) -> list[dict[str, str]]:
    """Stamp Validate's create-new widths onto the mappings Execute writes with."""
    from services.population_fit_scan import stamp_create_widens

    pf = preflight or {}
    applied = stamp_create_widens(mappings, pf.get("population_fit"))
    widened = {str(item.get("column") or "") for item in applied}
    stamped = {
        str(row.get("source") or ""): row
        for row in pf.get("stamped_mappings") or []
        if isinstance(row, Mapping) and row.get("create_new")
    }
    for mapping in mappings:
        source = str(mapping.get("source") or "")
        if source in widened or source not in stamped:
            continue
        if mapping.get("user_override") or mapping.get("userOverride") or mapping.get("risk_acknowledged"):
            continue
        have = str(mapping.get("target_type") or mapping.get("dest_type") or "")
        want = str(stamped[source].get("target_type") or "")
        if not _is_widening(have, want, dest_db):
            continue
        for key in _TYPE_KEYS:
            if key in mapping or key in ("target_type", "dest_type"):
                mapping[key] = want
        applied.append({"column": source, "from": have, "to": want, "reason": "validate_create_stamp"})
    return applied
