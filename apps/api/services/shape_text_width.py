"""How wide a text step can leave a national column, in UTF-16 units (D416).

SQL Server ``NVARCHAR(n)`` counts UTF-16 code units: a character outside the
Basic Multilingual Plane (an emoji, a rare CJK ideograph) is one code point but
two units. The step functions in :mod:`services.shape_expr` count code points
(``lpad(v, 8)`` makes eight code points), so every bound here is converted to
units at the worst case, two units per code point the step can produce.

Each rule mirrors the step's one implementation (``shape_engine._transform_value``
calls the expression library), and ``test_d416_text_width_bounds`` checks the
rules against those functions over every code point and over real values.
"""

from __future__ import annotations

from datetime import date, datetime, time
from decimal import Decimal
from typing import Any

#: Worst-case growth, in UTF-16 units, of the ``case`` step's modes.
#: ``lower`` / ``upper`` call ``sql_lower`` / ``sql_upper``, which map one code
#: point to one code point of the same width (ratio 1.0 over every code point).
#: ``title`` (``title_case``) runs Python's full ``lower()`` then ``upper()`` on
#: each word's first letter: 'ΐ' (U+0390) becomes three units. Any other mode
#: runs ``title_case`` too.
CASE_GROWTH = {"lower": 1, "upper": 1}
TITLE_CASE_GROWTH = 3

#: A national carrier whose bound exceeds both the source width and this limit
#: is declared unbounded (``bound > max(width, 450)`` → ``NVARCHAR(MAX)``). 450
#: is the widest full-value SQL Server key (upsert_identity), and an unbounded
#: key is what the writer's key-width rule (unbounded_key_widths) sizes. A
#: bound within it, or within the source's own width, is the column's contract
#: on every run.
BOUNDED_NATIONAL_LIMIT = 450

#: Steps that only delete or squeeze characters: ``str.strip``, whitespace runs
#: to one space, a character class removed, a sentinel set to NULL. None can
#: add a unit.
_NEVER_LENGTHEN = frozenset({"trim", "collapse_whitespace", "strip_characters", "null_if"})
#: Steps whose output is text when their input is: a chain of only these on a
#: national column leaves a national column, whatever its sample reads as.
TEXT_STEPS = _NEVER_LENGTHEN | {"case", "pad", "replace", "default_if_null", "normalize_unicode"}


def utf16_len(text: Any) -> int:
    """UTF-16 code units of ``text`` (the unit ``NVARCHAR(n)`` counts)."""
    return len(str(text or "").encode("utf-16-le")) // 2


def _max_char_units(text: str) -> int:
    """The widest single code point of ``text``, in units (2 for a surrogate pair)."""
    return max((utf16_len(ch) for ch in text), default=1)


#: The longest text an engine writes for a value of this kind, whatever Python
#: prints: SQL Server's float conversion runs to ~24 characters (30 is the
#: conservative bound), DATETIMEOFFSET text to 34.
_TEXT_FORM_CEILING = {float: 30, datetime: 34, date: 34, time: 34}


def literal_units(value: Any) -> int | None:
    """Units of a literal the step writes as it is, however the writer spells it.

    ``default_if_null`` passes its value through unchanged: ``False`` reaches
    the writer as a bool, stored as text ``False`` / ``false``. An int, bool or
    decimal is the widest of ``str()`` and the expression library's text; a
    float or date/time also at least its kind's engine text ceiling, since the
    writer's conversion, not Python's, spells it. Anything else (a structured
    value) has no fixed text width (None: unbounded).
    """
    from services.shape_expr import _as_text

    if value is None:
        return 0
    if isinstance(value, str):
        return utf16_len(value)
    if not isinstance(value, (int, float, Decimal, datetime, date, time)):
        return None
    spelled = max(utf16_len(str(value)), utf16_len(_as_text(value) or ""))
    ceiling = next((n for kind, n in _TEXT_FORM_CEILING.items() if isinstance(value, kind)), 0)
    return max(spelled, ceiling)


def pad_units(width: int, options: dict[str, Any]) -> int | None:
    """The widest value ``pad`` leaves from text at most ``width`` units long.

    ``_fn_pad`` makes exactly ``target`` code points: ``k`` taken from the text
    (truncated when longer) and ``target - k`` from the fill. The text part is
    at most ``min(width, 2k)`` units; each fill code point is at most ``f``
    units (``f`` = the fill's widest character). The sum peaks at
    ``k = min(target, width // 2)`` for a one-unit fill and at ``k = 0`` for a
    two-unit fill: ``target * f + min(target, width // 2) * (2 - f)``.
    """
    from services.shape_expr import _as_text

    try:
        target = int(options.get("width") or 0)
    except (TypeError, ValueError):
        return None
    if target < 0:
        return None
    fill = _as_text(options.get("fill", " ")) or " "
    f = _max_char_units(fill)
    return target * f + min(target, width // 2) * (2 - f)


def text_width_after(width: int, steps: list[Any]) -> int | None:
    """The widest value ``steps`` can leave from text at most ``width`` units long, or None.

    trim / collapse_whitespace / strip_characters / null_if never lengthen; ``case``
    grows by :data:`CASE_GROWTH`; ``default_if_null`` reaches its literal;
    ``pad`` reaches :func:`pad_units`; a literal ``replace`` whose replacement
    is not wider than what it replaces keeps the width. Anything else (a regex
    replace, an expression) is unbounded.
    """
    from services.shape_expr import _as_text

    out = width
    for st in steps:
        op, options = st.op, dict(st.options or {})
        if op in _NEVER_LENGTHEN:
            continue
        if op == "case":
            out *= CASE_GROWTH.get(str(options.get("mode") or ""), TITLE_CASE_GROWTH)
        elif op == "default_if_null":
            units = literal_units(options.get("value"))
            if units is None:
                return None
            out = max(out, units)
        elif op == "pad":
            padded = pad_units(out, options)
            if padded is None:
                return None
            out = padded
        elif op == "replace" and not options.get("regex"):
            needle = _as_text(options.get("search")) or ""
            replacement = _as_text(options.get("replacement", "")) or ""
            # ``"".replace`` inserts between every character; only a no-op is safe.
            if utf16_len(replacement) > utf16_len(needle):
                return None
        else:
            return None
    return out


def open_carried_text(declared: str, steps: list[Any]) -> str:
    """A bounded non-national text carrier the steps may outgrow opens to ``VARCHAR``.

    A blank / whitespace / NULL sample (or none) leaves a step-written column on
    the source's own ``VARCHAR(n)``, which describes the values before the
    steps: VARCHAR(3) + a 21-character default was declared VARCHAR(3). The
    width's unit is not in the type string (``VARCHAR(n)`` counts characters on
    PostgreSQL / MySQL, bytes on SQL Server and Oracle's default), so it is
    kept only when every step only deletes characters, which never grows a
    value in any unit; otherwise the carrier is bare ``VARCHAR``, what the same
    chain plans from a measured sample and every writer creates unbounded
    (TEXT / CLOB / NVARCHAR(MAX)).
    """
    from services.type_system import (
        is_national_string_carrier,
        is_unlimited_string_carrier,
        normalize_logical_type,
        parse_string_carrier_width,
    )

    if not steps or is_national_string_carrier(declared) or is_unlimited_string_carrier(declared):
        return declared
    try:
        logical = normalize_logical_type(declared)
    except (TypeError, ValueError):
        return declared
    if logical not in {"string", "text"} or parse_string_carrier_width(declared) is None:
        return declared
    if all(st.op in _NEVER_LENGTHEN for st in steps):
        return declared
    return "VARCHAR"
