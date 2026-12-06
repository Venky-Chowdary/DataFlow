"""Typed source-filter comparisons: a literal means what the source column means.

The row filter used to compare a cell's canonical text with the operator's
literal. A timestamp cell reads ``2026-01-01T10:05:00.123456`` and the literal
``2026-01-01 10:05:00.123456``; ``'T'`` sorts after ``' '``, so ``ts > bound``
kept the bound row itself and ``ts <= bound`` kept nothing, every run reported
"verified", and the destination held rows SQL's ``WHERE`` never returns (F1).

Here the literal is parsed to the column's declared type and compared the way
the source database compares it:

* ``timestamp`` (no zone): wall-clock values; a date-only literal is midnight.
  A literal carrying a UTC offset is refused — engines disagree on whether the
  offset is ignored (PostgreSQL) or converted (MySQL 8).
* ``timestamptz``: instants; an offset-less literal is read as UTC, the zone
  the readers normalize every instant to.
* ``date``: calendar days; a literal with a non-midnight time is refused
  (PostgreSQL truncates it, MySQL compares it as a datetime).
* ``time``, numeric (exact ``Decimal``), boolean, ``uuid`` and ``inet``
  (PostgreSQL's network order: ``10.0.0.4`` equals ``10.0.0.4/32``).
* text: compared exactly as held, blanks included. A ``*_ci`` collation
  folds case (``_ai`` also folds accents), and a PAD SPACE collation or a
  ``CHAR(n)`` column ignores trailing blanks in ``=`` and ordering, never in
  ``LIKE``-style matches. A number on a text column is refused (MySQL casts
  both to numbers, PostgreSQL refuses).
* a timestamp or time literal with more than 6 fractional digits is refused
  (engines round the extra digits differently), and so is an integer on a
  boolean column outside MySQL/MariaDB (where BOOLEAN is TINYINT(1)).

A literal that does not parse for the column's type is refused with a
message; it is never compared as text instead. A column with no declared type
keeps the untyped behaviour. The verification re-read does not depend on this
evaluator where the source is SQL: it pushes the filter down as a WHERE
(``proof_source_reader``), so a divergence here fails the proof, never passes.
"""

from __future__ import annotations

import ipaddress
import re
import unicodedata
import uuid as _uuid
from datetime import date, datetime, time, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Callable

_TZ_RE = re.compile(
    r"^(?:TIMESTAMPTZ|TIMESTAMP_TZ|TIMESTAMP_LTZ|DATETIMEOFFSET|"
    r"TIMESTAMP\s*(?:\(\s*\d+\s*\))?\s+WITH\s+(?:LOCAL\s+)?TIME\s+ZONE)",
    re.I,
)
_TS_RE = re.compile(
    r"^(?:TIMESTAMP_NTZ|TIMESTAMP(?!\s*(?:\(\s*\d+\s*\))?\s+WITH\b)|DATETIME2?|SMALLDATETIME)\b",
    re.I,
)
_DATE_RE = re.compile(r"^DATE\b(?!TIME)", re.I)
_TIMETZ_RE = re.compile(r"^(?:TIMETZ|TIME\s*(?:\(\s*\d+\s*\))?\s+WITH\s+TIME\s+ZONE)", re.I)
_TIME_RE = re.compile(r"^TIME\b(?!STAMP)", re.I)
_BOOL_RE = re.compile(r"^(?:BOOL|BOOLEAN)\b", re.I)
_NUM_RE = re.compile(
    r"^(?:U?INT\d*|INTEGER|TINYINT|SMALLINT|MEDIUMINT|BIGINT|SMALLSERIAL|SERIAL\d*|"
    r"BIGSERIAL|DECIMAL|NUMERIC|NUMBER|DEC|MONEY|SMALLMONEY|FLOAT\d*|DOUBLE|REAL|"
    r"BINARY_FLOAT|BINARY_DOUBLE)\b",
    re.I,
)
_UUID_RE = re.compile(r"^(?:UUID|UNIQUEIDENTIFIER)\b", re.I)
_INET_RE = re.compile(r"^(?:INET|CIDR)\b", re.I)
_CHAR_RE = re.compile(r"^(?:N?CHAR(?:ACTER)?|BPCHAR)\b(?!\s+VARYING)", re.I)
_TEXT_RE = re.compile(
    r"^(?:N?VARCHAR2?|N?CHAR(?:ACTER)?|BPCHAR|TEXT|TINYTEXT|MEDIUMTEXT|LONGTEXT|"
    r"NTEXT|CLOB|NCLOB|STRING|CITEXT|ENUM|SET)\b",
    re.I,
)
_ORDER_OPS = frozenset({"eq", "ne", "gt", "gte", "lt", "lte"})
_EQUALITY_OPS = frozenset({"eq", "ne", "in", "not_in"})


class FilterLiteralError(ValueError):
    """The filter's literal is not a value of the column's declared type."""


def _base_type(ddl: str) -> str:
    from services.type_system import strip_collation_qualifier

    return strip_collation_qualifier(str(ddl or "")).strip()


def column_family(ddl: str | None) -> str | None:
    """The comparison family of a declared source type, or None (untyped)."""
    t = _base_type(ddl or "")
    if not t:
        return None
    if _TZ_RE.match(t):
        return "timestamptz"
    if _TS_RE.match(t):
        return "timestamp"
    if _DATE_RE.match(t):
        return "date"
    if _TIMETZ_RE.match(t):
        return None
    if _TIME_RE.match(t):
        return "time"
    if _BOOL_RE.match(t):
        return "bool"
    if _NUM_RE.match(t):
        return "numeric"
    if _UUID_RE.match(t):
        return "uuid"
    if _INET_RE.match(t):
        return "inet"
    if _TEXT_RE.match(t):
        return "text"
    return None


# --- parsing ---------------------------------------------------------------------


def _text(value: Any) -> str:
    from services.value_serializer import present_cell_text

    return (present_cell_text(value) or "").strip()


def _exact_text(value: Any) -> str:
    """A text cell or literal exactly as the source holds it: never stripped.

    ``present_cell_text`` strips, which made ``'Name5 '`` equal ``'Name5'`` on
    every engine (HIGH-2); only a PAD SPACE collation or ``CHAR(n)`` ignores
    trailing blanks, and nothing ignores leading ones.
    """
    from services.value_serializer import present_cell_text, unescape_wire_text

    if isinstance(value, str):
        return unescape_wire_text(value)
    return present_cell_text(value) or ""


_MICROS = 6
_FRACTION_RE = re.compile(r"[.,](\d+)")


def _iso(text: str) -> datetime:
    s = text.strip()
    if s.endswith(("z", "Z")):
        s = s[:-1] + "+00:00"
    return datetime.fromisoformat(s)


def _parse_timestamp(value: Any, *, literal: bool) -> datetime:
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, date):
        dt = datetime.combine(value, time.min)
    else:
        dt = _iso(_text(value))
    if dt.tzinfo is not None:
        if literal:
            raise FilterLiteralError(
                "carries a UTC offset, but the column has no time zone; "
                "write the wall-clock value without an offset"
            )
        dt = dt.replace(tzinfo=None)
    return dt


def _parse_timestamptz(value: Any, *, literal: bool) -> datetime:
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, date):
        dt = datetime.combine(value, time.min)
    else:
        dt = _iso(_text(value))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _parse_date(value: Any, *, literal: bool) -> date:
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, date):
        return value
    else:
        dt = _iso(_text(value))
    if dt.time() != time.min or dt.tzinfo is not None:
        if literal:
            raise FilterLiteralError(
                "has a time of day, but the column is a DATE; engines disagree "
                "on how to compare it, so write the date alone"
            )
    return dt.date()


def _parse_time(value: Any, *, literal: bool) -> time:
    if isinstance(value, time):
        return value.replace(tzinfo=None)
    return time.fromisoformat(_text(value))


def _parse_numeric(value: Any, *, literal: bool) -> Decimal:
    if isinstance(value, bool):
        if literal:
            raise FilterLiteralError("is a boolean, but the column is numeric")
        return Decimal(int(value))
    if isinstance(value, (int, Decimal)):
        return Decimal(value)
    if isinstance(value, float):
        return Decimal(repr(value)) if value == value else Decimal("NaN")
    text = _text(value)
    try:
        out = Decimal(text)
    except InvalidOperation:
        out = None
    if out is None:
        from services.transform_engine import decimal_wire_value

        parsed = decimal_wire_value(text)
        if parsed is None:
            raise ValueError(text)
        out = Decimal(str(parsed))
    return out


def _parse_bool(value: Any, *, literal: bool) -> int:
    from services.row_filter import _boolean_bit

    bit = _boolean_bit(value)
    if bit is None:
        raise ValueError(value)
    return int(bit)


def _parse_uuid(value: Any, *, literal: bool) -> int:
    if isinstance(value, _uuid.UUID):
        return value.int
    return _uuid.UUID(_text(value)).int


def _parse_inet(value: Any, *, literal: bool) -> tuple[int, int, int, int]:
    """``(family, prefixlen, address, maxbits)``: compared in PostgreSQL's order."""
    if isinstance(value, (ipaddress.IPv4Interface, ipaddress.IPv6Interface)):
        iface = value
    elif isinstance(value, (ipaddress.IPv4Network, ipaddress.IPv6Network)):
        iface = ipaddress.ip_interface(f"{value.network_address}/{value.prefixlen}")
    else:
        iface = ipaddress.ip_interface(_text(value))
    return (iface.version, iface.network.prefixlen, int(iface.ip), iface.max_prefixlen)


_PARSERS: dict[str, Callable[..., Any]] = {
    "timestamp": _parse_timestamp,
    "timestamptz": _parse_timestamptz,
    "date": _parse_date,
    "time": _parse_time,
    "numeric": _parse_numeric,
    "bool": _parse_bool,
    "uuid": _parse_uuid,
    "inet": _parse_inet,
}

_KIND = {
    "timestamp": "a timestamp",
    "timestamptz": "a timestamp with time zone",
    "date": "a date",
    "time": "a time of day",
    "numeric": "a number",
    "bool": "a boolean",
    "uuid": "a UUID",
    "inet": "an IP address",
    "text": "text",
}


def _check_literal_kind(family: str, value: Any, engine: str | None) -> None:
    """Refuse a literal whose Python kind the engines read differently."""
    if family == "text" and isinstance(value, (int, float, Decimal)) and not isinstance(value, bool):
        raise FilterLiteralError(
            "is a number, but the column holds text; MySQL compares the two as numbers "
            "('01' = 1) and PostgreSQL refuses the comparison, so write the value as text"
        )
    if family == "bool" and isinstance(value, (int, float, Decimal)) and not isinstance(value, bool):
        if str(engine or "").strip().lower() not in {"mysql", "mariadb"}:
            raise FilterLiteralError("is a number, but the column is a boolean; write true or false")
    if family in {"timestamp", "timestamptz", "time"} and isinstance(value, str):
        m = _FRACTION_RE.search(value)
        if m and len(m.group(1)) > _MICROS:
            raise FilterLiteralError(
                f"has {len(m.group(1))} fractional-second digits; the column holds at most "
                f"{_MICROS}, and engines round the extra digits differently, so write at most {_MICROS}"
            )


def _parse_literal(family: str, column: str, ddl: str, value: Any, engine: str | None = None) -> Any:
    try:
        _check_literal_kind(family, value, engine)
        if family == "text":
            return _exact_text(value)
        return _PARSERS[family](value, literal=True)
    except FilterLiteralError as exc:
        raise FilterLiteralError(f"Filter on {column!r}: {value!r} {exc} ({_base_type(ddl)}).") from None
    except (ValueError, TypeError, ArithmeticError):
        raise FilterLiteralError(
            f"Filter on {column!r}: {value!r} is not {_KIND[family]}, which the "
            f"column holds ({_base_type(ddl)}). Comparing it as text would keep "
            "rows the source database does not, so the filter is refused."
        ) from None


def _cmp(a: Any, b: Any, family: str) -> int:
    if family == "inet":
        # PostgreSQL network_cmp: family, the common network bits, the mask
        # length, then the whole address.
        if a[0] != b[0]:
            return -1 if a[0] < b[0] else 1
        bits = min(a[1], b[1])
        shift = a[3] - bits
        na, nb = a[2] >> shift, b[2] >> shift
        if na != nb:
            return -1 if na < nb else 1
        if a[1] != b[1]:
            return -1 if a[1] < b[1] else 1
        return (a[2] > b[2]) - (a[2] < b[2])
    return (a > b) - (a < b)


def _decide(c: int, op: str) -> bool:
    return {
        "eq": c == 0, "ne": c != 0, "gt": c > 0, "gte": c >= 0, "lt": c < 0, "lte": c <= 0,
    }[op]


def _is_nan(x: Any) -> bool:
    return isinstance(x, Decimal) and x.is_nan()


def _numeric_nan_compare(rv: Decimal, fv: Decimal, op: str) -> bool:
    # PostgreSQL: NaN equals NaN and sorts above every number.
    from services.row_filter import _compare_nan

    as_f = lambda d: float("nan") if d.is_nan() else float(d)  # noqa: E731
    return _compare_nan(as_f(rv), as_f(fv), op)


# --- text collations -------------------------------------------------------------


def _text_folder(ddl: str, engine: str | None) -> tuple[Callable[[str], str], bool]:
    """``(fold, pad_space)`` for a text column's declared collation."""
    from services.type_system import (
        is_accent_insensitive_collation,
        is_case_insensitive_collation,
        parse_collation,
    )

    raw = str(ddl or "")
    ci = is_case_insensitive_collation(raw)
    ai = ci and is_accent_insensitive_collation(raw)
    name = (parse_collation(raw) or "").lower()
    # MySQL/MariaDB: every collation but the UCA 9.0.0 (``_0900_``) and the
    # explicit ``_nopad_`` ones is PAD SPACE. CHAR(n) pads on every engine.
    pad = bool(_CHAR_RE.match(_base_type(raw))) or bool(
        name and "_0900_" not in name and "nopad" not in name and re.search(r"_(?:ci|cs|bin)$", name)
    )

    def fold(s: str) -> str:
        if ai:
            s = "".join(ch for ch in unicodedata.normalize("NFKD", s) if not unicodedata.combining(ch))
        return s.casefold() if ci else s

    return fold, pad


def _text_compare(rv: Any, fv: Any, op: str, ddl: str, engine: str | None) -> bool | None:
    fold, pad = _text_folder(ddl, engine)
    r, f = fold(_exact_text(rv)), fold(_exact_text(fv))
    if op in {"contains", "startswith", "endswith"}:
        # LIKE never pads: the value as read (PostgreSQL hands CHAR(n) back
        # padded and matches it padded; MySQL stores CHAR without the blanks).
        return {"contains": f in r, "startswith": r.startswith(f), "endswith": r.endswith(f)}[op]
    if op in _ORDER_OPS:
        if pad:
            r, f = r.rstrip(" "), f.rstrip(" ")
        return _decide((r > f) - (r < f), op)
    return None


def text_in(rv: Any, items: list[Any], ddl: str, engine: str | None) -> bool:
    fold, pad = _text_folder(ddl, engine)
    norm = (lambda s: fold(s).rstrip(" ")) if pad else fold  # noqa: E731
    r = norm(_exact_text(rv))
    return any(norm(_exact_text(item)) == r for item in items)


# --- entry point -----------------------------------------------------------------


def typed_compare(
    row_value: Any, filter_value: Any, op: str, *, column: str, ddl: str | None, engine: str | None
) -> bool | None:
    """The source database's verdict for one non-NULL comparison, or None.

    None means "no typed rule applies" (untyped column, a pattern operator on
    a typed column, or a cell that does not parse as its own column type); the
    caller keeps its untyped comparison. A literal that does not parse for a
    typed column raises :class:`FilterLiteralError`.
    """
    family = column_family(ddl)
    if family is None:
        return None
    if family == "text":
        if op in {"in", "not_in"}:
            items = list(filter_value) if isinstance(filter_value, (list, tuple, set)) else [filter_value]
            for item in items:
                _parse_literal(family, column, str(ddl), item, engine)
            hit = text_in(row_value, items, str(ddl), engine)
            return hit if op == "in" else not hit
        if op in _ORDER_OPS:
            _parse_literal(family, column, str(ddl), filter_value, engine)
        return _text_compare(row_value, filter_value, op, str(ddl), engine)
    if op not in _ORDER_OPS and op not in {"in", "not_in"}:
        if op in {"contains", "startswith", "endswith"} and family in {"timestamp", "timestamptz"}:
            # SQL's text form of an instant has a space, not the ISO 'T'.
            from services.row_filter import _cell_text

            text = _cell_text(row_value).replace("T", " ", 1)
            pat = _cell_text(filter_value)
            return {"contains": pat in text, "startswith": text.startswith(pat),
                    "endswith": text.endswith(pat)}[op]
        return None
    if op in {"in", "not_in"}:
        items = list(filter_value) if isinstance(filter_value, (list, tuple, set)) else [filter_value]
        lits = [_parse_literal(family, column, str(ddl), item, engine) for item in items]
    else:
        lits = [_parse_literal(family, column, str(ddl), filter_value, engine)]
    try:
        rv = _PARSERS[family](row_value, literal=False)
    except (ValueError, TypeError, ArithmeticError, FilterLiteralError):
        return None
    if op in {"in", "not_in"}:
        hit = any(
            (_is_nan(rv) and _is_nan(lit)) if (_is_nan(rv) or _is_nan(lit)) else _cmp(rv, lit, family) == 0
            for lit in lits
        )
        return hit if op == "in" else not hit
    lit = lits[0]
    if _is_nan(rv) or _is_nan(lit):
        return _numeric_nan_compare(rv, lit, op)
    return _decide(_cmp(rv, lit, family), op)


def check_filter_literals(spec: Any, column_types: dict[str, str] | None, *, engine: str | None = None) -> None:
    """Refuse, before any row is read, a literal its column's type cannot hold."""
    if not isinstance(spec, dict) or not spec or not column_types:
        return
    for key in ("and", "or"):
        if key in spec:
            for child in spec.get(key) or []:
                check_filter_literals(child, column_types, engine=engine)
            return
    from services.row_filter import canonical_filter_op

    column = str(spec.get("column") or spec.get("field") or "")
    ddl = lookup_type(column_types, column)
    family = column_family(ddl)
    op = canonical_filter_op(spec.get("operator") or spec.get("op") or "eq")
    if family is None or op not in _ORDER_OPS | {"in", "not_in"}:
        return
    value = spec.get("value")
    items = list(value) if op in {"in", "not_in"} and isinstance(value, (list, tuple, set)) else [value]
    for item in items:
        if isinstance(item, list) and len(item) == 1:
            item = item[0]
        if item is None:
            continue
        _parse_literal(family, column, str(ddl), item, engine)


def typed_bind_value(value: Any, ddl: str | None, *, engine: str | None = None) -> Any:
    """A literal as a driver bind of its column's type, for a source-side WHERE.

    An untyped string bind is compared by the engine's own coercion: MariaDB
    reads ``b = 'true'`` as ``b = 0`` and ``n = '5.4999999999999999999999999'``
    as a double (MED-1). Booleans bind as booleans and numbers as exact
    ``Decimal``; every other value is passed through unchanged.
    """
    family = column_family(ddl)
    if family not in {"bool", "numeric"} or value is None:
        return value
    try:
        parsed = _PARSERS[family](value, literal=True)
    except (ValueError, TypeError, ArithmeticError):
        return value
    if family == "bool":
        return bool(parsed)
    return value if parsed.is_nan() else parsed


def lookup_type(column_types: dict[str, str] | None, column: str) -> str | None:
    """The declared type of ``column``; a case-insensitive match when it is unique."""
    if not column_types or not column:
        return None
    if column in column_types:
        return column_types[column]
    hits = [v for k, v in column_types.items() if str(k).lower() == column.lower()]
    return hits[0] if len(hits) == 1 else None
