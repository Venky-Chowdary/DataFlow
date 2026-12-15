"""Deterministic transform execution for dry-run and write paths."""

from __future__ import annotations

import base64
import contextvars
import functools
import hashlib
import hmac
import json
from services.brand_env import getenv_brand
from services.pii_hash_keys import KEY_UNAVAILABLE_MESSAGE
from services import cell_fastpath as _cell_fastpath
import re
import unicodedata
import uuid as uuid_lib
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation, Overflow
from collections.abc import Iterable
from typing import Any, Callable, Final

from services.pii_mask_transform import mask_pii_cell
from services.semantic_types import (
    SemanticType,
    detect_semantic_type,
    normalize_value_for_target,
)
from services.value_serializer import json_default, json_loads_exact

#: An unadorned ASCII integer — no sign but ``-``, no separator, no exponent.
_PLAIN_ASCII_INT_RE = re.compile(r"^-?[0-9]{1,38}$")
#: Unadorned ASCII decimal. Exactly three fraction digits is excluded: Auto
#: reads ``1.234`` as possibly grouped, so it keeps the full resolver.
_PLAIN_ASCII_DECIMAL_RE = re.compile(r"[+-]?[0-9]+(?:\.(?:[0-9]{1,2}|[0-9]{4,}))?\Z")
#: Already-canonical ISO calendar date, which needs validation but no pattern search.
_ISO_DATE_RE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")
#: ISO date and clock (space or ``T``), optional 1-6 fraction digits, no zone.
_ISO_STAMP_RE = re.compile(
    r"([0-9]{4})-([0-9]{2})-([0-9]{2})[ T]([0-9]{2}):([0-9]{2}):([0-9]{2})(?:\.[0-9]{1,6})?\Z"
)

_MONTH_NAME_RE = r"(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*"
_ISO_YEAR_FIRST_RE = re.compile(r"^\d{4}-\d{1,2}-\d{1,2}(?:[ T].*)?$")
_DATE_LIKE_RE = re.compile(
    r"\d{1,4}[-/.]\d{1,2}[-/.]\d{1,4}|"
    r"\d{8}|"
    r"\d{1,2}\s+" + _MONTH_NAME_RE + r"\s+\d{2,4}|"
    r"" + _MONTH_NAME_RE + r"\s+\d{1,2},?\s+\d{2,4}",
    re.IGNORECASE,
)

DATE_PATTERNS = (
    "%Y-%m-%d",
    "%Y/%m/%d",
    "%Y.%m.%d",
    "%Y%m%d",
    "%m/%d/%Y",
    "%d/%m/%Y",
    "%m/%d/%y",
    "%d/%m/%y",
    "%m-%d-%Y",
    "%d-%m-%Y",
    "%m-%d-%y",
    "%d-%m-%y",
    "%m.%d.%Y",
    "%d.%m.%Y",
    "%m.%d.%y",
    "%d.%m.%y",
    "%d-%b-%Y",
    "%d-%b-%y",
    "%d-%B-%Y",
    "%d-%B-%y",
    "%b %d, %Y",
    "%b %d, %y",
    "%B %d, %Y",
    "%B %d, %y",
    "%d %b %Y",
    "%d %b %y",
    "%d %B %Y",
    "%d %B %y",
    "%Y-%b-%d",
    "%y-%b-%d",
)

# Additional patterns that represent a full date but may contain time.
# Used only for the "date" transform so it can parse a datetime string and
# return the date portion without widening schema inference to classify
# datetime values as plain DATE.
DATE_WITH_TIME_PATTERNS = (
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M:%S.%f",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%dT%H:%M:%SZ",
    "%Y-%m-%dT%H:%M:%S%z",
    "%Y-%m-%dT%H:%M:%S.%f",
    "%Y-%m-%dT%H:%M:%S.%fZ",
    "%Y-%m-%dT%H:%M:%S.%f%z",
    "%Y/%m/%d %H:%M:%S",
    "%m/%d/%Y %H:%M:%S",
    "%d/%m/%Y %H:%M:%S",
    "%m/%d/%y %H:%M:%S",
    "%d/%m/%y %H:%M:%S",
    "%m-%d-%Y %H:%M:%S",
    "%d-%m-%Y %H:%M:%S",
    "%m-%d-%y %H:%M:%S",
    "%d-%m-%y %H:%M:%S",
    "%m.%d.%Y %H:%M:%S",
    "%d.%m.%Y %H:%M:%S",
    "%m.%d.%y %H:%M:%S",
    "%d.%m.%y %H:%M:%S",
    "%Y-%m-%d %H:%M",
    "%Y-%m-%d %I:%M:%S %p",
    "%Y-%m-%d %I:%M %p",
    "%m/%d/%Y %I:%M:%S %p",
    "%m-%d-%Y %I:%M %p",
    "%d-%b-%Y %H:%M:%S",
    "%d-%b-%y %H:%M:%S",
    "%d-%B-%Y %H:%M:%S",
    "%d-%B-%y %H:%M:%S",
)

DATETIME_PATTERNS = (
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M:%S.%f",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%dT%H:%M:%SZ",
    "%Y-%m-%dT%H:%M:%S%z",
    "%Y-%m-%dT%H:%M:%S.%f",
    "%Y-%m-%dT%H:%M:%S.%f%z",
    "%Y/%m/%d %H:%M:%S",
    "%m/%d/%Y %H:%M:%S",
    "%d/%m/%Y %H:%M:%S",
    "%m/%d/%y %H:%M:%S",
    "%d/%m/%y %H:%M:%S",
    "%m-%d-%Y %H:%M:%S",
    "%d-%m-%Y %H:%M:%S",
    "%m-%d-%y %H:%M:%S",
    "%d-%m-%y %H:%M:%S",
    "%m.%d.%Y %H:%M:%S",
    "%d.%m.%Y %H:%M:%S",
    "%m.%d.%y %H:%M:%S",
    "%d.%m.%y %H:%M:%S",
    "%Y-%m-%d %H:%M",
    "%Y-%m-%d %I:%M:%S %p",
    "%Y-%m-%d %I:%M %p",
    "%m/%d/%Y %I:%M:%S %p",
    "%m-%d-%Y %I:%M %p",
    "%d-%b-%Y %H:%M:%S",
    "%d-%b-%y %H:%M:%S",
    "%d-%B-%Y %H:%M:%S",
    "%d-%B-%y %H:%M:%S",
)

# Values that are unambiguously empty/missing for non-string types.
NULL_SENTINELS = frozenset({
    "null", "none", "nil", "undefined", "n/a", "na", "nan", "",
    "-", "--", "—", "empty", "blank", "missing", "not available",
    "not applicable", "not_applicable",
    # Dynamo / SQL explicit NULL — distinct from missing attr / empty string.
    "__df_ddb_null__",
    "__df_sql_null__",
    # NOTE: __df_missing__ is NOT a null — writers must omit the field (sparse CDC).
})

# Transform-classification sets used by the per-cell coercion path. These are
# module-level because that path runs once per cell: rebuilding three frozensets
# inside it cost a set construction per cell, which is billions of avoidable
# allocations on a wide, large table.

#: Identity / text transforms where an empty string is a real value, not a null.
#: ``mask_pii`` / ``hash_pii`` are here because a cell with no characters holds
#: no PII to protect: it stays empty (distinct from SQL NULL, which stays NULL)
#: instead of failing as an uncastable value (D184). ``redact`` stamps its token
#: before this check.
_KEEP_EMPTY_TRANSFORMS = frozenset({
    "none", "identity", "passthrough", "string", "varchar", "text",
    "upper", "lower", "trim", "trim_id",
    "strip_controls", "normalize_unicode",
    "mask_pii", "hash_pii",
})

#: NaN / ±Infinity are not SQL null for JSON/vector — the typed parsers reject
#: them rather than inventing JSON null or an empty embedding.
_NONFINITE_TOKENS = frozenset({"nan", "infinity", "+infinity", "-infinity"})
#: PostgreSQL's unbounded date/timestamp literals, as the PG reads keep them (D63).
_PG_TEMPORAL_INFINITY = frozenset({"infinity", "-infinity"})

#: Transforms that parse into a concrete type, so null sentinels mean null.
#: Includes currency/percentage — empty must not silent-NULL into numeric sinks.
_TYPED_TRANSFORMS = frozenset({
    "decimal", "integer", "boolean", "date", "datetime", "time",
    "json", "uuid", "binary", "vector",
    "currency", "percentage",
})

# Per-request date locale for ambiguous MDY/DMY parsing.  The engine and
# preflight service set this via :func:`set_active_date_locale` so every
# coerce / dry-run / preview path resolves dates with the operator-chosen
# locale without threading the value through every helper signature.
_DATE_LOCALE_VAR: contextvars.ContextVar[str] = contextvars.ContextVar("date_locale", default="")


@functools.lru_cache(maxsize=1)
def _env_date_locale() -> str:
    """Deployment-level date order from the environment.

    The env var is process configuration, so it is read once — a per-cell read
    cost two ``os.environ`` lookups on every date column of every row. Per-run
    and per-request overrides travel through ``set_active_date_locale``; call
    ``_env_date_locale.cache_clear()`` if the environment is changed in place.
    """
    return (getenv_brand("DATE_ORDER") or "").strip().upper()


_DATE_LOCALES = frozenset({"DMY", "MDY"})
# Pinned when the caller sent a token that is not a locale. Empty means
# Auto (deployment default may apply). This marker is not a locale and
# must not be copied onto a report.
_DATE_LOCALE_REJECTED = "REJECTED"
#: Not a day/month order: the read's dates are year-first ISO and no slash
#: date in it settles DMY or MDY. Pinned by :func:`infer_date_locale`. Under it
#: a slash date valid under both orders (``01/02/2024``) is refused as
#: ambiguous instead of being read one way; one valid under only one order
#: (``31/12/2024``, ``03/15/1985``) has a single reading and keeps it. DMY / MDY
#: consumers see Auto.
DATE_LOCALE_ISO = "ISO"


def canonical_date_locale(locale: str) -> str:
    """DMY or MDY. Any other token is Auto — never a locale, never echoed."""
    loc = (locale or "").strip().upper()
    return loc if loc in _DATE_LOCALES else ""


def _active_date_locale(explicit: str = "") -> str:
    """Return 'DMY' or 'MDY' from explicit > context > env, or '' if unset.

    A non-empty explicit token that is not DMY/MDY does not fall through
    to context or the deployment default. A rejected pin does the same:
    invalid means fail closed for that request, not the env order.
    """
    if (explicit or "").strip():
        return canonical_date_locale(explicit)
    pinned = (_DATE_LOCALE_VAR.get() or "").strip().upper()
    if pinned == _DATE_LOCALE_REJECTED:
        return ""
    chosen = canonical_date_locale(pinned)
    if chosen:
        return chosen
    return canonical_date_locale(_env_date_locale())


def set_active_date_locale(locale: str) -> contextvars.Token[str]:
    """Pin DMY/MDY for this request.

    Empty is Auto: the deployment default may apply. Any other token that
    is not DMY/MDY is a rejected pin — it is not stored, and it does not
    fall through to the deployment default.
    """
    raw = (locale or "").strip()
    if not raw:
        return _DATE_LOCALE_VAR.set("")
    chosen = canonical_date_locale(raw)
    if not chosen and raw.upper() == DATE_LOCALE_ISO:
        return _DATE_LOCALE_VAR.set(DATE_LOCALE_ISO)
    return _DATE_LOCALE_VAR.set(chosen or _DATE_LOCALE_REJECTED)


_SLASH_DATE_RE = re.compile(r"^(\d{1,2})[-/.](\d{1,2})[-/.](\d{2,4})(?:[ T].*)?$")


def _calendar_reason(text: str) -> str:
    """The shared temporal model's reason a date-shaped text names no real day."""
    from connectors.sql_temporal import invalid_calendar_reason

    return invalid_calendar_reason(text)


def mixed_date_format_reason(text: str, date_locale: str = "") -> str:
    """Why a slash date is refused in an ISO-dated read, else ``""``.

    ``01/02/2024`` beside ``2024-01-15`` is 1 February under DMY and 2 January
    under MDY, and nothing in the read declares which: refused as ambiguous,
    the operator declares DMY / MDY and the value loads. ``31/12/2024`` or
    ``03/15/1985`` is valid under one order only - there is nothing to guess,
    so it is not refused here (the parse reads its single valid day).
    """
    if _active_date_locale(date_locale):
        return ""
    if (_DATE_LOCALE_VAR.get() or "").strip().upper() != DATE_LOCALE_ISO:
        return ""
    raw = (text or "").strip()
    if not _SLASH_DATE_RE.match(raw) or not _is_ambiguous_mdy_dmy(raw):
        return ""
    return (
        f"{raw!r} is a different day under DMY and MDY and this read's dates "
        "are ISO (YYYY-MM-DD) — mixed date formats, so the day/month order is "
        "ambiguous; set date locale DMY or MDY to load it"
    )


def reset_active_date_locale(token: contextvars.Token[str]) -> None:
    """Restore the previous date locale."""
    _DATE_LOCALE_VAR.reset(token)


def date_locale_scoped(fn: Callable[..., Any]) -> Callable[..., Any]:
    """Run ``fn`` so the date reading it pins does not outlive the call.

    A file read pins the order its own evidence settles (DMY / MDY / ISO). Left
    on the thread, that pin decided how the *next* read on the thread parsed
    ``31/12/2024`` - another file, another job.
    """

    @functools.wraps(fn)
    def _scoped(*args: Any, **kwargs: Any) -> Any:
        token = _DATE_LOCALE_VAR.set(_DATE_LOCALE_VAR.get())
        try:
            return fn(*args, **kwargs)
        finally:
            _DATE_LOCALE_VAR.reset(token)

    return _scoped


# Number grouping: 'US' (1,234.56), 'EU' (1.234,56), 'WIRE' (machine-canonical
# 10.129, no grouping at all), or '' fail-closed on a lone 3-digit group
# (1,234 / 1.234). Same contract shape as date_locale — never guess US vs EU.
# Currency marks and both separators still parse.
NUMBER_LOCALE_WIRE = "WIRE"
_NUMBER_LOCALES = frozenset({"US", "EU", NUMBER_LOCALE_WIRE})
# What a typed carrier renders as: sign, digits, one dot, optional exponent.
_WIRE_NUMBER_RE = re.compile(r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$")
_NUMBER_LOCALE_VAR: contextvars.ContextVar[str] = contextvars.ContextVar(
    "number_locale", default=""
)
# Strict validation with no declared locale: a decimal comma is a locale guess.
_STRICT_NUMBER_VAR: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "strict_number_reading", default=False
)


def _active_number_locale(explicit: str = "") -> str:
    if (explicit or "").strip():
        return canonical_number_locale(explicit)
    return canonical_number_locale(_NUMBER_LOCALE_VAR.get())


def canonical_number_locale(locale: str) -> str:
    """US, EU, or WIRE. Any other token is Auto."""
    loc = (locale or "").strip().upper()
    return loc if loc in _NUMBER_LOCALES else ""


def set_active_number_locale(locale: str) -> contextvars.Token[str]:
    """Pin US/EU/WIRE for this transfer, or Auto when ``locale`` is empty.

    Empty must clear the pin — ``_active_number_locale("")`` inherits the
    current context, so ``set(\"\")`` used to leave EU in place and Gate-8
    re-read dest ``1.234`` as thousands.

    ``WIRE`` is for values our own readers rendered from a typed carrier: a
    PostgreSQL ``NUMERIC(12,3)`` reaches the write path as ``10.129``, which
    Auto refuses as US-thousands-vs-EU-decimal ambiguous even though no human
    ever typed it. Under WIRE a dot is the decimal point and a grouping
    separator is not a number at all — canonical, still no guessing.
    """
    return _NUMBER_LOCALE_VAR.set(canonical_number_locale(locale))


def reset_active_number_locale(token: contextvars.Token[str]) -> None:
    """Restore the previous number locale."""
    _NUMBER_LOCALE_VAR.reset(token)


def set_strict_number_reading(strict: bool) -> contextvars.Token[bool]:
    """Refuse decimal-comma guesses (``4,0``) for this run.

    Set for ``validation_mode=strict`` when the operator declared no number
    locale: ``4,0`` is 4.0 only under EU and not a US number at all, so strict
    quarantines it instead of picking EU silently (QA MX3-11).
    """
    return _STRICT_NUMBER_VAR.set(bool(strict))


def reset_strict_number_reading(token: contextvars.Token[bool]) -> None:
    """Restore the previous strict-number setting."""
    _STRICT_NUMBER_VAR.reset(token)


def strict_decimal_comma_reason(value: Any) -> str:
    """Why strict refused ``value``, when the only reason is its decimal comma."""
    text = str(value or "").strip()
    if not text or "," not in text or not _STRICT_NUMBER_VAR.get():
        return ""
    if _parse_decimal(text) is not None:
        return ""
    token = _STRICT_NUMBER_VAR.set(False)
    try:
        auto = _parse_decimal(text)
    finally:
        _STRICT_NUMBER_VAR.reset(token)
    if auto is None:
        return ""
    return (
        f"'{text}' is a number only if ',' is the decimal separator (EU reads "
        f"{auto}). Strict validation never guesses a number locale — set number "
        "locale EU in Destination → Advanced, or fix the source value."
    )


_LONE_GROUP_RE = re.compile(r"^[+-]?\d{1,3}([.,])\d{3}$")


def ambiguous_grouping_reason(value: Any) -> str:
    """Why ``1.239`` / ``1,239`` is refused: one 3-digit group reads two ways."""
    text = str(value or "").strip()
    match = _LONE_GROUP_RE.match(text)
    if not match:
        return ""
    sep = match.group(1)
    as_fraction = text.replace(",", ".")
    as_thousands = text.replace(sep, "")
    return (
        f"Invalid decimal: '{text}' is ambiguous: one 3-digit group after '{sep}' reads as "
        f"{as_fraction} or {as_thousands}. Datawrap never guesses a number "
        "locale — set number locale in Destination → Advanced, or fix the "
        "source value."
    )


def _implied_number_locale_from_currency(raw: str) -> str:
    """Currency marks that carry a grouping convention, or '' if mixed/absent.

    ``$`` / USD / ``£`` / GBP use 1,234.56. ``€`` / EUR use 1.234,56.
    A mark is evidence for that *cell*, not a column-wide guess.
    """
    text = unicodedata.normalize("NFKC", str(raw or ""))
    us = bool(re.search(r"(?<![A-Za-z])(?:USD|GBP|US\$)(?![A-Za-z])|[$£]", text, re.I))
    eu = bool(re.search(r"(?<![A-Za-z])EUR(?![A-Za-z])|[€]", text, re.I))
    if us and not eu:
        return "US"
    if eu and not us:
        return "EU"
    return ""


def infer_number_locale(
    rows: list[dict] | None,
    columns: list[str] | None = None,
    existing_locale: str = "",
) -> str:
    """US or EU when every marked/both-separator sample agrees; else ''."""
    pinned = _active_number_locale(existing_locale)
    if pinned:
        return pinned
    if not rows:
        return ""
    cols = columns or (list(rows[0].keys()) if rows and isinstance(rows[0], dict) else [])
    votes = {"US": 0, "EU": 0}
    for row in rows:
        if not isinstance(row, dict):
            continue
        for col in cols:
            raw = str(row.get(col) or "").strip()
            if not raw:
                continue
            implied = _implied_number_locale_from_currency(raw)
            if implied:
                votes[implied] += 1
                continue
            if "." in raw and "," in raw:
                if raw.rfind(".") > raw.rfind(","):
                    votes["US"] += 1
                else:
                    votes["EU"] += 1
    if votes["US"] and not votes["EU"]:
        return "US"
    if votes["EU"] and not votes["US"]:
        return "EU"
    return ""


def _looks_like_grouped_number(raw: str) -> bool:
    text = str(raw or "").strip()
    if not text or not any(ch.isdigit() for ch in text):
        return False
    # A colon is a clock, never a grouping: "01.02.2024 10:30" is a day-first
    # timestamp, and the locale warning must not fire on it (D61).
    if ":" in text:
        return False
    return "," in text or "." in text


def number_locale_ambiguity_reason(value: Any) -> str:
    """Why Auto refused ``value``, when the only reason is US/EU grouping.

    ``'10.129' is not a number`` is a wrong diagnosis with no next action:
    the value *is* a number, it just reads 10.129 under US grouping and 10129
    under EU, and Auto refuses to pick. Returns '' when the value is refused
    for any other reason, so a genuinely unparseable cell keeps its own error.
    """
    text = str(value or "").strip()
    strict_reason = strict_decimal_comma_reason(text)
    if strict_reason:
        return strict_reason
    if not text or not _looks_like_grouped_number(text):
        return ""
    if _parse_decimal(text) is not None:
        return ""
    readings: dict[str, str] = {}
    for loc in ("US", "EU"):
        token = set_active_number_locale(loc)
        try:
            parsed = _parse_decimal(text)
        finally:
            reset_active_number_locale(token)
        if parsed is not None:
            readings[loc] = parsed
    if len(readings) < 2 or readings["US"] == readings["EU"]:
        return ""
    return (
        f"'{text}' is ambiguous number grouping — US reads {readings['US']}, "
        f"EU reads {readings['EU']}. Set number locale US or EU in "
        "Destination → Advanced. Auto never guesses which one you meant."
    )


def ambiguous_number_columns(
    rows: list[dict] | None,
    columns: list[str] | None = None,
    number_locale: str = "",
    column_types: dict[str, str] | None = None,
) -> list[dict[str, Any]]:
    """Columns whose samples fail Auto grouping and look numeric.

    Operator next action: set number locale US or EU. Never invent a parse.
    """
    if _active_number_locale(number_locale) or not rows:
        return []
    cols = columns or (list(rows[0].keys()) if rows and isinstance(rows[0], dict) else [])
    declared = column_types or {}
    findings: list[dict[str, Any]] = []
    for col in cols:
        if _declared_text_column(declared, str(col)):
            continue
        if _declared_non_numeric_column(declared, str(col)):
            continue
        samples: list[str] = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            cell = row.get(col)
            # Only delimited-file *text* can be grouping-ambiguous — a typed
            # cell (Parquet timestamp, Decimal, int) already carries a value.
            if not isinstance(cell, str):
                continue
            raw = cell.strip()
            if not raw or not _looks_like_grouped_number(raw):
                continue
            if raw[:1] in "{[":
                continue  # JSON documents are not locale numbers (D61 family)
            if _parse_datetime(raw) is not None or _parse_date(raw) is not None:
                continue  # temporal text — its own contract, its own error (D61)
            if _parse_decimal(raw) is None:
                samples.append(raw)
        if samples:
            findings.append({
                "column": col,
                "samples": samples[:5],
                "next_action": "Set number locale US or EU in Destination → Advanced",
            })
    return findings


# Last resort after declaration, typed-wire and sample evidence. Machine
# exports overwhelmingly write 1,234.56, and refusing a whole load because
# 10.129 *could* be EU grouping strands operators on files no competitor
# refuses. This is an assumption, not a reading: callers must stamp it.
NUMBER_LOCALE_DEFAULT = "US"


def _declared_text_column(column_types: dict[str, str], column: str) -> bool:
    raw = str(column_types.get(column) or "").strip()
    if not raw:
        return False
    from services.type_system import normalize_logical_type

    return normalize_logical_type(raw) in {"string", "text"}


#: Declared contracts that can never carry US/EU grouping ambiguity — only a
#: *numeric* or undeclared column in a delimited file is in scope (D61).
_NON_NUMERIC_DECLARED: Final[frozenset[str]] = frozenset({
    "string", "text",
    "date", "time", "datetime", "timestamp", "timestamptz",
    "boolean", "bool",
    "json", "object", "array", "map", "list", "struct",
    "binary", "bytes", "uuid",
})


def _declared_non_numeric_column(column_types: dict[str, str], column: str) -> bool:
    raw = str(column_types.get(column) or "").strip()
    if not raw:
        return False
    from services.type_system import normalize_logical_type

    return normalize_logical_type(raw) in _NON_NUMERIC_DECLARED


def assumed_number_locale(
    rows: list[dict] | None,
    columns: list[str] | None = None,
    number_locale: str = "",
    column_types: dict[str, str] | None = None,
) -> str:
    """``US`` when a sample still holds Auto-ambiguous numbers, else ''.

    Returns '' whenever a locale is already settled or nothing in the sample
    is ambiguous, so the assumption is only ever made where Auto would
    otherwise refuse — and the columns it covers are exactly
    ``ambiguous_number_columns``, which the caller reports as the assumption's
    scope alongside the control to switch to EU.
    """
    if _active_number_locale(number_locale) or not rows:
        return ""
    if not ambiguous_number_columns(
        rows, columns, number_locale=number_locale, column_types=column_types
    ):
        return ""
    return NUMBER_LOCALE_DEFAULT


def pin_settled_number_locale(
    rows: list[dict] | None, columns: list[str] | None = None
) -> "contextvars.Token[str] | None":
    """Pin the contract a read settles on, or ``None`` if nothing to pin.

    The one place that answers "how does this sample's grouping read": an
    already-pinned locale stands, else evidence in the sample, else the
    reported US fallback. Type inference and profiling call it so a column the
    writer lands as DECIMAL is not typed VARCHAR a step earlier. Callers must
    ``reset_active_number_locale`` the token they get back.
    """
    if _active_number_locale() or not rows:
        return None
    settled = infer_number_locale(rows, columns) or assumed_number_locale(rows, columns)
    return set_active_number_locale(settled) if settled else None


# Currency symbols and codes that are safe to strip from numeric values.
_CURRENCY_SYMBOLS = "".join({
    "$", "€", "£", "¥", "₹", "₩", "₽", "₺", "₴", "₱", "₫", "₭", "₦", "₲",
    "₮", "₣", "₤", "₨", "₪", "₸", "₾", "₼", "₿", "Ξ", "Ð", "₳", "✕", "Ł",
    "⚛", "∞", "Ȧ", "฿", "﷼", "؋", "৳",
})

# ISO / common letter codes and regional dollar notations.
_CURRENCY_CODES = "|".join(sorted({
    "USD", "EUR", "GBP", "INR", "JPY", "CNY", "CAD", "AUD", "CHF", "SEK",
    "DKK", "NOK", "NZD", "SGD", "HKD", "MXN", "BRL", "ZAR", "SAR", "AED",
    "KRW", "RUB", "TRY", "PLN", "THB", "IDR", "MYR", "PHP", "VND", "CZK",
    "HUF", "ILS", "CLP", "PEN", "COP", "ARS", "PKR", "BDT", "EGP", "NGN",
    "KES", "GHS", "XOF", "XAF", "XCD", "XPF", "XDR", "USDC", "USDT", "BUSD",
    "DAI", "BTC", "ETH", "DOGE", "ADA", "SOL", "XRP", "LTC", "BCH", "BNB",
    "DOT", "MATIC", "LINK", "UNI", "AAVE", "MKR", "COMP", "CRV", "SUSHI",
    "1INCH", "YFI", "BAL", "GRT", "SNX", "ZRX", "KNC", "BNT", "REN", "ANT",
    "BAND", "KAVA", "SC", "OCEAN", "STORJ", "FET", "AGIX", "RNDR", "COTI",
    "CELO", "NEAR", "ALGO", "XLM", "VET", "TRX", "EOS", "XTZ", "AVAX", "LDO",
    "ATOM", "IMX", "GALA", "MANA", "SAND", "ENJ", "AXS", "GODS", "BICO", "ANKR",
}, key=len, reverse=True))

_CURRENCY_RE = re.compile(
    rf"(?:^|\s)({_CURRENCY_CODES})(?:\s|$)|"
    rf"(?:^|\s)(US\$|A\$|C\$|HK\$|NZ\$|S\$|MX\$|R\$|CA\$|AU\$|SG\$)(?:\s|$)|"
    rf"(?:^|\s)(Rs\.?|Rp|RM|kr|Ft|Kč|zł|lei|лв|ден|ман|Нэм|CHF|Fr\.?|SFr)(?:\s|$)|"
    rf"[{re.escape(_CURRENCY_SYMBOLS)}]",
    re.IGNORECASE,
)


def _format_datetime(dt: datetime) -> str:
    """Canonical datetime wire form.

    - Naive values stay naive — no ``Z``, no offset.
    - UTC-aware values use ``Z`` (same instant, canonical form).
    - Non-UTC aware values keep their original offset (instant + offset fidelity).
      Destination NTZ writers (MySQL DATETIME, Snowflake TIMESTAMP_NTZ) normalize
      at bind time — never erase offset on the shared transform wire.

    Naive used to be stamped with ``Z``. That is the "UTC invent" the write
    quarantine in ``writer_common`` exists to prevent, so the two rules fought
    each other: a Postgres ``TIMESTAMP WITHOUT TIME ZONE`` picked up a zone it
    never had, and the MySQL ``DATETIME`` writer then quarantined every row for
    being timezone-aware. Postgres→MySQL moved zero rows as a result. A value
    with no zone carries no zone downstream; only a real offset survives.

    Sub-second precision survives too. Every branch here used to render seconds
    and nothing finer, and the mapper stamps this transform on *every* timestamp
    column by default, so a PostgreSQL ``timestamp(6)`` copied to an identical
    ``timestamp(6)`` arrived with its microseconds gone — on every route, for
    every row, with no finding raised. ``isoformat`` omits the fractional part
    when it is zero, so whole-second values render exactly as they did.
    """
    from connectors.sqlserver_tick import temporal_iso_text

    # temporal_iso_text keeps a SQL Server DATETIME2(7) seventh digit.
    if dt.tzinfo is None:
        return temporal_iso_text(dt)
    offset = dt.utcoffset()
    if offset is not None and offset.total_seconds() == 0:
        return temporal_iso_text(dt).replace("+00:00", "Z")
    return temporal_iso_text(dt)


def _to_utc_z(dt: datetime) -> str:
    """Backward-compatible alias — prefer :func:`_format_datetime` for new code."""
    return _format_datetime(dt)


def _detect_dayfirst(text: str, date_locale: str = "") -> bool | None:
    """Return True for day-first ordering, False for month-first, or None if ambiguous.

    Looks at the first two numeric fields of slash/dash/dot-delimited dates.
    A value like 31/12/2024 or 31.12.2024 is unambiguously day-first;
    12/31/2024 or 12-31-24 is month-first.  When both fields are <= 12 and
    unequal, locale is ambiguous — callers must fail closed (no silent MDY)
    unless an explicit ``date_locale`` (or ``DATAFLOW_DATE_ORDER`` env var) is
    set to ``DMY`` or ``MDY``.
    When both fields are equal (05/05/2024) either locale yields the same date.
    """
    order = _active_date_locale(date_locale)
    if order == "DMY":
        return True
    if order == "MDY":
        return False
    m = re.match(r"^(\d{1,2})[-/.](\d{1,2})[-/.](\d{2,4})(?:[ T].*)?$", text)
    if not m:
        return None
    first, second = int(m.group(1)), int(m.group(2))
    if first > 12:
        return True
    if second > 12:
        return False
    if first == second:
        return False  # same calendar date either way — prefer month-first patterns
    return None


def _is_ambiguous_mdy_dmy(text: str, date_locale: str = "") -> bool:
    """True when slash/dash/dot date could be either MDY or DMY with different results."""
    raw = text.strip()
    # ISO timestamps (2024-01-02T15:04:05 and the space form) are not MDY/DMY.
    if re.match(r"^\d{4}-\d{2}-\d{2}(?:[ T].*)?$", raw):
        return False
    return _detect_dayfirst(text, date_locale) is None and bool(
        re.match(r"^(\d{1,2})[-/.](\d{1,2})[-/.](\d{2,4})(?:[ T].*)?$", text.strip())
    )


def ambiguous_date_columns(
    rows: list[dict] | None,
    columns: list[str] | None = None,
    date_locale: str = "",
) -> list[dict[str, Any]]:
    """Columns whose slash/dash/dot dates are MDY/DMY-ambiguous under Auto.

    Operator next action: set date locale DMY or MDY. Never invent Jan 2 vs Feb 1.
    """
    if _active_date_locale(date_locale) or not rows:
        return []
    cols = columns or (list(rows[0].keys()) if rows and isinstance(rows[0], dict) else [])
    findings: list[dict[str, Any]] = []
    for col in cols:
        samples: list[str] = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            raw = str(row.get(col) or "").strip()
            if not raw or not _is_ambiguous_mdy_dmy(raw):
                continue
            samples.append(raw)
        if not samples:
            continue
        # 01/15/2024 in this column settles it. A settler in a different
        # column must not clear the finding — that would parse 05/06/2024
        # as May 6 because some other field was unambiguous.
        column_values = [
            str(row.get(col) or "").strip()
            for row in rows
            if isinstance(row, dict) and str(row.get(col) or "").strip()
        ]
        if not samples_are_auto_ambiguous_dates(column_values, date_locale):
            continue
        findings.append({
            "column": col,
            "samples": samples[:5],
            "next_action": "Set date locale DMY or MDY in Destination → Advanced",
        })
    return findings


def samples_are_auto_ambiguous_dates(
    source_samples: list[str] | None,
    date_locale: str = "",
) -> bool:
    """True when slash dates exist and Auto cannot settle MDY vs DMY.

    An unambiguous member (31/12/2024, ISO) is enough to type the column.
    A lone 01/02/2024 is not — inventing DATE / Date→ISO from the name then
    billing a Risk Contract is this pipeline charging for its own guess.
    """
    if _active_date_locale(date_locale) or not source_samples:
        return False
    saw_ambiguous = False
    for raw in source_samples[:25]:
        text = str(raw or "").strip()
        if not text:
            continue
        if _is_ambiguous_mdy_dmy(text, date_locale):
            saw_ambiguous = True
            continue
        if _parse_date(text, date_locale=date_locale) is not None:
            return False
        if _parse_datetime(text, date_locale=date_locale) is not None:
            return False
    return saw_ambiguous


def infer_date_locale(
    records: Iterable[Any],
    columns: list[str] | None = None,
    *,
    existing_locale: str = "",
    max_rows: int = 1000,
) -> str:
    """Infer DMY or MDY from unambiguous slash/dash/dot dates in a sample.

    A value like 31/12/2024 is unambiguously DMY; 12/31/2024 is MDY.
    Ambiguous values (both fields <= 12 and unequal) are ignored.
    If an explicit locale is already set, it is returned unchanged.

    ``ISO`` (:data:`DATE_LOCALE_ISO`) when the dates seen are year-first ISO
    and no slash date settles an order (none seen, or only ones valid under
    both): a slash date in such a read that is valid under both orders has no
    declared day/month order and is refused as ambiguous. ISO beside slash
    dates that consistently settle one order (``1987-12-31`` with
    ``03/15/1985`` and ``12-31-1990``) is that order: the ISO values are
    year-first either way.
    """
    order = _active_date_locale(existing_locale)
    if order:
        return order
    dmy = 0
    mdy = 0
    pattern = _SLASH_DATE_RE
    # Per column: does it hold year-first ISO dates, slash dates, or both?
    iso_cols: set[Any] = set()
    slash_cols: set[Any] = set()
    checked = 0
    for rec in records:
        if checked >= max_rows:
            break
        checked += 1
        if isinstance(rec, dict):
            items = rec.items() if columns is None else ((c, rec.get(c)) for c in columns)
        elif isinstance(rec, (list, tuple)) and columns is not None:
            items = ((c, rec[columns.index(c)]) for c in columns if c in columns)
        else:
            items = [(None, rec)]
        for col, v in items:
            if not isinstance(v, str):
                continue
            v = v.strip()
            if not _DATE_LIKE_RE.search(v):
                continue
            if _ISO_YEAR_FIRST_RE.match(v):
                iso_cols.add(col)
                continue
            m = pattern.match(v)
            if not m:
                continue
            slash_cols.add(col)
            first, second = int(m.group(1)), int(m.group(2))
            if first > 12 and second <= 12:
                dmy += 1
            elif second > 12 and first <= 12:
                mdy += 1
            # if both > 12 it's invalid; if equal it's locale-independent
    if dmy and dmy >= mdy:
        return "DMY"
    if mdy and mdy > dmy:
        return "MDY"
    if iso_cols and (iso_cols & slash_cols or not slash_cols):
        # ISO, and no slash date settles an order: either every date seen is
        # ISO, or a column mixes ISO with slash dates valid under both orders.
        # A slash date valid under both orders is refused as ambiguous
        # wherever it sits; one valid under one order only keeps that reading.
        return DATE_LOCALE_ISO
    return ""


def records_from_sample(
    headers: list[str],
    rows: list[Any],
) -> list[dict[str, Any]]:
    """Matrix or dict sample → records ``infer_date_locale`` can scan."""
    out: list[dict[str, Any]] = []
    for row in rows or []:
        if isinstance(row, dict):
            out.append(row)
            continue
        if isinstance(row, (list, tuple)):
            out.append({
                headers[i]: row[i]
                for i in range(min(len(headers), len(row)))
            })
    return out


_DATE_PARSE_TRANSFORMS = frozenset({"date", "datetime", "date_iso"})


def bind_inferred_date_locale(
    records: list[dict[str, Any]] | None,
    columns: list[str] | None = None,
) -> contextvars.Token[str] | None:
    """Set MDY/DMY from unambiguous values in ``columns`` when Auto is unset.

    Pass one column. ``01/15/2024`` in that column settles it, so
    ``11/03/1992`` parses as November. A column of only ambiguous slash
    dates stays unset — Auto does not guess, and it does not borrow the
    order proven by a different column.
    """
    if _active_date_locale() or not records:
        return None
    inferred = infer_date_locale(records, columns)
    if not inferred:
        return None
    return set_active_date_locale(inferred)


def bind_column_date_locale(
    values: Iterable[Any],
    column: str,
    *,
    transform: str = "",
) -> contextvars.Token[str] | None:
    """Bind locale for one date column. Non-date transforms are a no-op."""
    if (transform or "").strip().lower() not in _DATE_PARSE_TRANSFORMS:
        return None
    if _active_date_locale():
        return None
    records = [{column: value} for value in values]
    return bind_inferred_date_locale(records, [column])


def _reorder_date_patterns(text: str, patterns: tuple[str, ...], date_locale: str = "") -> list[str]:
    """Move the most likely day/month ordering patterns to the front.

    Year-first patterns only use 4-digit years (`%Y`).  Two-digit year-last
    patterns (`%m/%d/%y`, `%d/%m/%y`, etc.) are grouped with their leading
    month/day letter so that day-first vs month-first disambiguation works
    correctly and two-digit years cannot be mistaken for the first field.
    """
    dayfirst = _detect_dayfirst(text, date_locale)
    if dayfirst is None:
        return list(patterns)
    year_first = [p for p in patterns if p.startswith("%Y")]
    day_first = [p for p in patterns if p.startswith("%d")]
    month_first = [p for p in patterns if p.startswith("%m")]
    if dayfirst:
        return year_first + day_first + month_first
    return year_first + month_first + day_first


def _is_lossless_temporal_normalize(raw: str, out: str, transform: str) -> bool:
    """True when coerce is only canonical ISO formatting of the same instant/date."""
    locale = _active_date_locale()
    try:
        if transform == "datetime":
            a = _parse_datetime(raw, date_locale=locale)
            b = _parse_datetime(out, date_locale=locale)
            return bool(a and b and a == b)
        if transform == "date":
            a = _parse_date(raw, with_time=True, date_locale=locale) or _parse_date(raw, date_locale=locale)
            b = _parse_date(out, date_locale=locale)
            return bool(a and b and a == b)
        if transform == "time":
            return raw.strip()[:8] == out.strip()[:8] or raw.strip() == out.strip()
    except Exception:
        return False
    return False


_EPOCH_MS_RE = re.compile(r"^\d{13}$")
_EPOCH_S_RE = re.compile(r"^\d{10}$")


@functools.lru_cache(maxsize=4096)
def _parse_datetime_worker(value: str, date_locale: str) -> str | None:
    text = value.strip()
    if not _DATE_LIKE_RE.search(text):
        return None
    # Fail closed on ambiguous MDY/DMY — including timestamps with a time-of-day.
    # Inventing DMY for "06/05/2024 14:30" while AM/PM paths fell through to MDY
    # silently corrupted calendars across US/EU/IN feeds. Require date_locale.
    if _is_ambiguous_mdy_dmy(text, date_locale):
        return None
    if _EPOCH_MS_RE.match(text):
        ms = int(text)
        return _to_utc_z(datetime.fromtimestamp(ms / 1000, tz=timezone.utc))
    if _EPOCH_S_RE.match(text):
        return _to_utc_z(datetime.fromtimestamp(int(text), tz=timezone.utc))
    try:
        iso = text.replace("Z", "+00:00")
        # Hour-only offsets ("+00") are valid wire spellings; fromisoformat
        # wants "+00:00". Only rewrite when a time part exists — a bare date
        # like "2026-01-01" must not read its day as an offset.
        if re.search(r"\d{2}:\d{2}", iso):
            iso = re.sub(r"([+-]\d{2})$", r"\1:00", iso)
        from connectors.sqlserver_tick import tick_from_text, with_tick

        # fromisoformat keeps six fractional digits; a seventh (SQL Server
        # DATETIME2(7)'s 100 ns tick) rides along instead of being cut.
        return _to_utc_z(with_tick(datetime.fromisoformat(iso), tick_from_text(iso)))
    except ValueError:
        pass
    for fmt in _reorder_date_patterns(text, DATETIME_PATTERNS, date_locale):
        try:
            parsed = datetime.strptime(text, fmt)
            return _to_utc_z(parsed)
        except ValueError:
            continue
    parsed = _parse_date(text, date_locale=date_locale)
    # Date-only → datetime: attach midnight without inventing a timezone.
    # Stamping Z implied UTC and silently shifted warehouse TIMESTAMP_NTZ binds.
    return f"{parsed}T00:00:00" if parsed else None


def _parse_datetime(value: str, date_locale: str = "") -> str | None:
    return _parse_datetime_worker(value, _active_date_locale(date_locale))


@functools.lru_cache(maxsize=4096)
def _parse_date_worker(value: str, with_time: bool, date_locale: str) -> str | None:
    text = value.strip()
    if not text:
        return None
    # ISO 8601 calendar dates are unambiguous under every locale and already in
    # the output form, so they need one validation instead of a pattern sweep.
    if _ISO_DATE_RE.match(text):
        try:
            date.fromisoformat(text)
        except ValueError:
            return None
        return text
    iso_stamp = _ISO_STAMP_RE.match(text)
    if iso_stamp is not None:
        # ``YYYY-MM-DD[ T]HH:MM:SS[.f]``: no DATE_PATTERNS entry has a clock,
        # so the sweep below fails them all and then, with_time, the first
        # year-first DATE_WITH_TIME pattern of this exact shape parses it.
        # That parse is the calendar fields when they form a datetime; any
        # other outcome is left to the sweep itself.
        if not with_time:
            return None
        year, month, day, hour, minute, second = (int(g) for g in iso_stamp.groups())
        try:
            return datetime(year, month, day, hour, minute, second).strftime("%Y-%m-%d")
        except ValueError:
            pass
    if not _DATE_LIKE_RE.search(text):
        return None
    if text.lower() in NULL_SENTINELS:
        return None
    # Fail closed when 05/06/2024 could be May 6 or June 5 depending on locale.
    if _is_ambiguous_mdy_dmy(text, date_locale):
        return None
    # Plain YYYYMMDD integer
    if re.match(r"^\d{8}$", text):
        try:
            return datetime.strptime(text, "%Y%m%d").strftime("%Y-%m-%d")
        except ValueError:
            pass
    patterns = _reorder_date_patterns(text, DATE_PATTERNS, date_locale)
    if with_time:
        patterns += _reorder_date_patterns(text, DATE_WITH_TIME_PATTERNS, date_locale)
    for fmt in patterns:
        try:
            return datetime.strptime(text, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return None


def _non_midnight_clock(text: str) -> str:
    """The ``HH:MM:SS`` a date-with-time literal carries past midnight, or ``""``."""
    stamp = _parse_datetime(text)
    if not stamp or "T" not in stamp:
        return ""
    clock = stamp.split("T", 1)[1][:8]
    return "" if clock in {"00:00:00", ""} else clock


def _parse_date(value: str, *, with_time: bool = False, date_locale: str = "") -> str | None:
    return _parse_date_worker(value, with_time, _active_date_locale(date_locale))

def _normalize_numeric_text(value: str) -> str:
    """Normalize unicode spaces, currency markers, accounting negatives, and percent signs."""
    text = unicodedata.normalize("NFKC", value)
    for ch in ("\u00a0", "\u2007", "\u202f", "\u2009", "\u2002", "\u2003",
               "\u2000", "\u2001", "\u2004", "\u2005", "\u2006", "\u2008",
               "\u200a", "\u205f", "\u3000"):
        text = text.replace(ch, "")
    text = text.strip()
    if text.endswith("%"):
        text = text[:-1].strip()
    # Accounting negative: (1,234.56) or 1,234.56-
    if text.startswith("(") and text.endswith(")"):
        text = f"-{text[1:-1].strip()}"
    if text.endswith("-") and text[:-1].strip():
        text = f"-{text[:-1].strip()}"
    # Remove currency symbols and common codes.
    text = _CURRENCY_RE.sub("", text)
    return text.strip()


def numeric_text_without_markers(value: str) -> str:
    """The number a numeric read sees, with percent/currency/accounting markers gone.

    Callers that judge the *shape* of a numeric sample (leading zeros, digit
    runs) must judge it on this, not on the raw text, or a marker decides the
    carrier.
    """
    return _normalize_numeric_text(value)


def _digit_parts(parts: list[str]) -> bool:
    if not parts or not parts[0]:
        return False
    head = parts[0][1:] if parts[0].startswith("-") else parts[0]
    if not head.isdigit():
        return False
    return all(part.isdigit() for part in parts[1:])


def _normalize_locale_separators(text: str, number_locale: str = "") -> str | None:
    """Resolve . / , / space separators, or None when the grouping is ambiguous.

    Auto (no locale): both separators, 3+ thousand groups, and a 1–2 digit
    last group still parse. A lone 3-digit group (``1,234`` / ``1.234``)
    fails closed — US thousands and EU decimals share that shape.
    ``0.025`` / ``0,025`` cannot be thousands (leading-zero integer) and
    stay dest-canonical fractions so FLOAT/DECIMAL samples are not widened
    to VARCHAR.
    """
    if text.lower() in NULL_SENTINELS:
        return None
    if not text:
        return None

    locale = _active_number_locale(number_locale)
    if locale == NUMBER_LOCALE_WIRE:
        # Machine-rendered text from a typed carrier: a lone dot group is the
        # decimal point, because no reader ever emits grouping. Anything that
        # is not wire-shaped is not ours and keeps the Auto contract, so this
        # only ever resolves the one ambiguity Auto cannot — it never guesses
        # a grouping convention Auto would have refused.
        if _WIRE_NUMBER_RE.match(text):
            return text
        locale = ""
    refuse_comma_decimal = not locale and _STRICT_NUMBER_VAR.get()
    # Remove ASCII spaces used as thousands separators (e.g. "1 000 000").
    text = text.replace(" ", "").replace("\t", "")

    if "." in text and "," in text:
        last_dot = text.rfind(".")
        last_comma = text.rfind(",")
        if last_dot > last_comma:
            candidate = text.replace(",", "")
            if candidate.count(".") <= 1:
                return candidate
            return None
        if refuse_comma_decimal:
            return None
        text = text.replace(".", "")
        last_comma = text.rfind(",")
        candidate = text[:last_comma] + "." + text[last_comma + 1:]
        if "," in candidate or candidate.count(".") > 1:
            return None
        return candidate

    if "," in text:
        parts = text.split(",")
        if not _digit_parts(parts):
            return None
        if locale == "US":
            if all(len(part) == 3 for part in parts[1:]):
                return "".join(parts)
            return None
        if locale == "EU":
            if len(parts) == 2:
                return parts[0] + "." + parts[1]
            if (
                len(parts) >= 2
                and all(len(part) == 3 for part in parts[1:-1])
                and 1 <= len(parts[-1]) <= 2
            ):
                return "".join(parts[:-1]) + "." + parts[-1]
            return None
        if (
            len(parts) >= 3
            and parts[0]
            and not parts[0].lstrip("-").startswith("0")
            and all(len(part) == 3 for part in parts[1:])
        ):
            return "".join(parts)
        if refuse_comma_decimal:
            return None
        if (
            len(parts) >= 2
            and all(len(part) == 3 for part in parts[1:-1])
            and 1 <= len(parts[-1]) <= 2
        ):
            return "".join(parts[:-1]) + "." + parts[-1]
        # A last group longer than 3 cannot be thousands — it is a decimal scale.
        if len(parts) == 2 and len(parts[1]) > 3:
            return parts[0] + "." + parts[1]
        # Leading-zero integer + 3-digit last group is a fraction, not thousands
        # (``0,025`` is 0.025, never 25).
        if (
            len(parts) == 2
            and len(parts[1]) == 3
            and parts[0].lstrip("-") == "0"
        ):
            return parts[0] + "." + parts[1]
        return None

    if "." in text:
        parts = text.split(".")
        if not _digit_parts(parts):
            return text
        if locale == "US":
            if len(parts) == 2:
                return text
            return None
        if locale == "EU":
            if all(len(part) == 3 for part in parts[1:]):
                return "".join(parts)
            if len(parts) == 2 and 1 <= len(parts[1]) <= 2:
                return text
            if len(parts) == 2 and len(parts[1]) > 3:
                return text
            return None
        if (
            len(parts) >= 3
            and parts[0]
            and not parts[0].lstrip("-").startswith("0")
            and all(len(part) == 3 for part in parts[1:])
        ):
            return "".join(parts)
        if (
            len(parts) >= 2
            and all(len(part) == 3 for part in parts[1:-1])
            and 1 <= len(parts[-1]) <= 2
        ):
            return "".join(parts[:-1]) + "." + parts[-1]
        if len(parts) == 2 and 1 <= len(parts[1]) <= 2:
            return text
        # A last group longer than 3 cannot be thousands — IEEE/Excel residue
        # and money scales (52.310500000000000, 1.2345) stay decimals.
        if len(parts) == 2 and len(parts[1]) > 3:
            return text
        # Leading-zero integer + 3-digit last group is a fraction, not thousands
        # (``0.025`` is 0.025, never 25). ``1.234`` stays Auto-ambiguous.
        if (
            len(parts) == 2
            and len(parts[1]) == 3
            and parts[0].lstrip("-") == "0"
        ):
            return text
        return None
    return text


def _numeric_text_has_markers(value: str) -> bool:
    """Percent, currency, or accounting parentheses — not a plain number.

    Grouping (``1,234.56``) and outer whitespace are not markers. Callers that
    declared ``currency`` / ``percentage`` still parse those shapes; the
    default integer and decimal transforms do not (R4-D07).
    """
    text = unicodedata.normalize("NFKC", value or "").strip()
    if not text:
        return False
    if "%" in text:
        return True
    if text.startswith("(") and text.endswith(")"):
        return True
    return _CURRENCY_RE.search(text) is not None


def _parse_decimal(value: str, *, allow_markers: bool = True) -> str | None:
    if not allow_markers and _numeric_text_has_markers(value):
        return None
    text = value.strip()
    if _PLAIN_ASCII_DECIMAL_RE.match(text):
        # Nothing for currency, NFKC or separator resolution to change: the
        # per-row cursor, filter and checksum paths spent most of a large
        # run's CPU proving that, cell by cell.
        from services.value_serializer import safe_decimal_text

        return safe_decimal_text(Decimal(text))
    # Tuple / point / coordinate strings such as (1,2) or (1, 2) are not numbers.
    if text.startswith("(") and text.endswith(")") and "," in text and "." not in text:
        return None
    implied = _implied_number_locale_from_currency(text)
    text = _normalize_numeric_text(text)
    text = _normalize_locale_separators(text, implied)
    if text is None or text == "":
        return None
    try:
        dec = Decimal(text)
    except (InvalidOperation, Overflow):
        return None
    if not dec.is_finite():
        return None

    from services.value_serializer import safe_decimal_text

    # Scientific / extreme magnitudes: keep a short exact form (never expand
    # 1e+1000000 into a million-character fixed-point string mid-transfer).
    rendered = safe_decimal_text(dec)
    if rendered is None:
        return None
    # Preserve Decimal scale (e.g. 1000.00 stays 1000.00). Stripping trailing
    # zeros caused money-fidelity regressions and false INTEGER inferences.
    return rendered

def currency_samples_carry_markers(samples: list[str] | None) -> bool:
    """True when sample values carry real currency / locale-money formatting.

    Distinguishes a money column (``$1,000.00`` / ``€2.000,50`` / ``USD 100``)
    from a plain numeric column that merely *shares a money-ish name* (``amount``
    holding ``100``). Only the former is safe to normalise into a DECIMAL carrier
    on create-new — a plain integer column must keep the engine's no-invent
    honesty. Evidence is a currency symbol/code OR a locale grouping that the
    numeric parser can still disambiguate to a finite decimal.
    """
    if not samples:
        return False
    parseable = 0
    with_marker = 0
    for raw in samples:
        text = str(raw or "").strip()
        if not text or text.lower() in NULL_SENTINELS:
            continue
        if _parse_decimal(text) is None:
            continue
        parseable += 1
        stripped = _CURRENCY_RE.sub("", unicodedata.normalize("NFKC", text)).strip()
        has_currency = stripped != text.strip()
        has_grouping = ("," in text) or ("." in text and text.count(".") > 1)
        if has_currency or has_grouping:
            with_marker += 1
    return parseable > 0 and with_marker > 0




def _parse_integer(value: str, *, allow_markers: bool = True) -> int | None:
    if not allow_markers and _numeric_text_has_markers(value):
        return None
    plain = value.strip()
    # An unadorned ASCII integer has nothing for NFKC, currency, accounting or
    # separator resolution to change, and its digit count is inside the wire
    # budget by construction — the common integer column skips all of it.
    if _PLAIN_ASCII_INT_RE.match(plain):
        return int(plain)
    implied = _implied_number_locale_from_currency(plain)
    text = _normalize_numeric_text(plain)
    text = _normalize_locale_separators(text, implied)
    if text is None or text == "":
        return None
    try:
        if re.match(r"^-?\d+(\.\d+)?[eE][+-]?\d+$", text):
            dec = Decimal(text)
            if not dec.is_finite():
                return None
            if dec != dec.to_integral_value():
                return None
            from services.type_system import integer_within_wire_budget

            _sign, digits, exp = dec.as_tuple()
            if isinstance(exp, int) and not integer_within_wire_budget(
                digit_count=len(digits), exponent=exp
            ):
                return None
            return int(dec)
        dec = Decimal(text)
    except (InvalidOperation, Overflow, ValueError):
        return None
    if not dec.is_finite():
        return None
    if dec != dec.to_integral_value():
        return None
    from services.type_system import integer_within_wire_budget

    _sign, digits, exp = dec.as_tuple()
    if isinstance(exp, int) and not integer_within_wire_budget(
        digit_count=len(digits), exponent=exp
    ):
        return None
    try:
        return int(dec)
    except (Overflow, ValueError, InvalidOperation):
        return None


def decimal_wire_value(value: Any) -> Decimal | None:
    """The decimal the write path would bind for ``value``, or ``None``.

    The one parser profilers, preflight, reconcile, and shape must consult.
    Auto fails closed on ``1,234`` / ``1.234``. Currency marks and both-separator
    forms still parse. ``Decimal(text.replace(",", ""))`` is a second algorithm
    and is forbidden at call sites.
    """
    if value is None:
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, Decimal):
        return value if value.is_finite() else None
    if isinstance(value, int):
        return Decimal(value)
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            return None
        try:
            parsed = Decimal(str(value))
        except (InvalidOperation, Overflow, ValueError):
            return None
        return parsed if parsed.is_finite() else None
    text = str(value).strip()
    if not text:
        return None
    if _cell_fastpath.text_is_never_a_decimal(text):
        return None
    rendered = _parse_decimal(text)
    if rendered is None:
        return None
    try:
        dec = Decimal(rendered)
    except (InvalidOperation, Overflow, ValueError):
        return None
    return dec if dec.is_finite() else None


def float_carrier_or_refuse(parsed: Decimal) -> float:
    """IEEE float only when it is the same number the write path bound.

    ``float(2**53+1)`` is ``2**53``. Leftover/CDC Float keys must refuse
    that collapse rather than delete the wrong row. Scale-only money
    (``10.00``) still fits.
    """
    try:
        as_float = float(parsed)
    except (OverflowError, ValueError, InvalidOperation) as exc:
        raise ValueError("float write path refused") from exc
    if as_float != as_float or as_float in (float("inf"), float("-inf")):
        raise ValueError("float write path refused")
    if +parsed != +Decimal(repr(as_float)):
        raise ValueError("float write path refused")
    return as_float


def is_fractional_wire_value(value: Any) -> bool:
    """True when the write path binds a non-integral decimal.

    Locale money (``$1,234.56`` / ``€1.234,56``) counts. Auto ``1,234`` and
    whole ``$1,234`` do not. ``Decimal(text)`` is a second algorithm.
    """
    parsed = decimal_wire_value(value)
    if parsed is None:
        return False
    return parsed != parsed.to_integral_value()


def integer_wire_value(value: str) -> int | None:
    """The integer the write path would bind for ``value``, or ``None``.

    The one parser a fit check must consult. ``Decimal(text)`` answers a
    different question in both directions: it refuses ``$1,000`` and ``true``,
    which this write coerces, and accepts ``NaN``/``Infinity``, which it does
    not. A fit check that asked ``Decimal`` alone therefore called values
    writable that the writer refuses at row 1.
    """
    text = str(value).strip()
    if not text:
        return None
    as_number = canonical_boolean_as_number(text)
    if as_number is not None:
        return as_number
    return _parse_integer(text)


def integer_parse_failure_reason(value: str) -> str:
    """Why the integer transform refused ``value``, in remediation terms.

    ``Invalid integer: '22.433332'`` names the value but not the fix, so an
    operator reviewing quarantine cannot tell a fractional value (widen the
    carrier, or round explicitly) from unparseable text (repair the source).
    The refusal keeps its prefix so existing reason grouping still holds.
    """
    stem = f"Invalid integer: {value!r}"
    try:
        dec = Decimal(value.strip())
    except (InvalidOperation, Overflow, ValueError, TypeError):
        return stem
    if dec.is_finite() and dec != dec.to_integral_value():
        return (
            f"{stem} — fractional value is not an integer; widen the "
            "destination to DECIMAL/DOUBLE, or round it explicitly before "
            "the write"
        )
    return stem


# Canonical boolean wire only (SSOT with type_system.boolean_value_fits and
# schema_inference BOOLEAN dest invent). Informal "yes"/"on"/"y" invents
# truth (Airbyte-class); refuse — operator must remap or transform.
_STRICT_BOOL_TRUE = frozenset({"true", "t", "1"})
_STRICT_BOOL_FALSE = frozenset({"false", "f", "0"})
# The boolean *transform* accepts the words operators type. Inference and
# numeric coercion stay on the strict set so a Y/N text column is not retargeted
# as BOOLEAN and then rejected, and so "yes" does not become 1 in an integer.
_TRANSFORM_BOOL_TRUE = _STRICT_BOOL_TRUE | frozenset({"yes", "y", "on"})
_TRANSFORM_BOOL_FALSE = _STRICT_BOOL_FALSE | frozenset({"no", "n", "off"})

#: Every token the write path can actually coerce to a boolean. A column typed
#: BOOLEAN off ``Y``/``N`` samples is rejected here on every row ("Invalid
#: boolean: 'Y'"), so any caller routing values through the boolean transform
#: must first check the destination can hold the outcome.
CANONICAL_BOOLEAN_TOKENS: frozenset[str] = _STRICT_BOOL_TRUE | _STRICT_BOOL_FALSE
# Assist / quality sample regex — same tokens, longer first so ``true`` beats ``t``.
CANONICAL_BOOLEAN_SAMPLE_PATTERN = (
    r"^(?:"
    + "|".join(
        re.escape(tok)
        for tok in sorted(CANONICAL_BOOLEAN_TOKENS, key=lambda s: (-len(s), s))
    )
    + r")$"
)


def _parse_boolean(value: str) -> bool | None:
    """Canonical boolean wire only: true/false/1/0/t/f.

    Informal yes/on/y must not become TRUE here. Inference, bind, and an
    unrequested boolean cast all use this parser so a text column of answers
    is not rewritten as a flag.
    """
    text = value.strip().lower()
    if text in NULL_SENTINELS:
        return None
    if text in _STRICT_BOOL_TRUE:
        return True
    if text in _STRICT_BOOL_FALSE:
        return False
    return None


def _parse_operator_boolean(value: str) -> bool | None:
    """Boolean cast the operator asked for (replay ``transform_overrides``).

    yes/y/on and no/n/off are part of that cast. They stay refused on the
    canonical parser so a guessed boolean column cannot invent TRUE.
    """
    text = value.strip().lower()
    if text in NULL_SENTINELS:
        return None
    if text in _TRANSFORM_BOOL_TRUE:
        return True
    if text in _TRANSFORM_BOOL_FALSE:
        return False
    return None


def canonical_boolean_as_number(value: str) -> int | None:
    """Canonical boolean wire → 1/0 for a numeric target, else ``None``.

    Boolean-carrying sources (SQL Server ``BIT``, PostgreSQL ``BOOLEAN``, MySQL
    ``TINYINT(1)``) serialize to ``"true"``/``"false"``, and engines without a
    boolean type (Oracle before 23ai, DB2, most warehouses) receive them as
    ``NUMBER(1)``/``SMALLINT``. That mapping is total and lossless, so refusing
    it as ``Invalid integer`` blocked every boolean column on those routes. Only
    the strict canonical wire converts — informal ``yes``/``on`` still refuses.
    """
    text = value.strip().lower()
    if text in {"true", "t"}:
        return 1
    if text in {"false", "f"}:
        return 0
    return None


def boolean_carrier_numeric_value(
    value: object, precision: int | None, scale: int | None
) -> int | None:
    """1/0 when a boolean lands on an engine's boolean carrier, else ``None``.

    Engines without a native boolean (Oracle, DB2) carry one as ``NUMBER(1)``.
    A PostgreSQL ``BOOLEAN`` that landed on an existing ``NUMBER(38,0)`` is the
    same 0/1 integer: preflight treats boolean→integer as lossless, and the
    writer must bind it. A fractional column (money, quantity) still refuses.
    """
    if precision is None or int(scale or 0) != 0:
        return None
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, str):
        return canonical_boolean_as_number(value)
    return None


def _json_reject_nonfinite(name: str) -> None:
    """Refuse NaN/Infinity → null (silent data loss on JSON/VARIANT/SUPER)."""
    raise ValueError(f"non-finite JSON constant: {name}")


def _parse_json(value: Any) -> str | None:
    """Normalize a cell into JSON-valid text for a semi-structured target.

    Valid JSON (objects, arrays, numbers, booleans, quoted strings) is preserved
    and re-serialized compactly. Native Python containers are also serialized so
    database drivers that return parsed JSON objects round-trip deterministically.
    A bare scalar that is not valid JSON on its own is losslessly wrapped as a
    JSON string literal so it still loads into a VARIANT / JSON / SUPER column.

    Non-finite constants (NaN / Infinity) are rejected — never mapped to JSON null.
    """
    if value is None:
        return None
    if isinstance(value, str):
        from services.value_serializer import compact_json_text

        try:
            # JSONDecodeError subclasses ValueError — catch it first so bare
            # scalars wrap as JSON string literals (Mongo mixed fields → VARIANT).
            # Numbers parse exactly: the stdlib routes every non-integer through
            # binary64, which silently dropped digits off a DECIMAL landing in a
            # JSON / JSONB / VARIANT / SUPER column.
            parsed = json_loads_exact(value, parse_constant=_json_reject_nonfinite)
        except json.JSONDecodeError:
            # ``{bad json`` is a broken document, not a Mongo bare scalar.
            # Wrapping it as a JSON string rewrote the quarantine ledger and
            # the next replay saw the wrapped text (R4-D04).
            stripped = value.strip()
            if stripped[:1] in "{[":
                raise ValueError(f"Invalid JSON: {stripped[:120]!r}") from None
            parsed = value  # wrap the raw scalar as a JSON string literal
        except ValueError:
            # Non-finite NaN/Infinity via parse_constant — refuse silent null.
            raise
        except TypeError:
            parsed = value
        else:
            # D74 / D192 — the document's own text is the value. A number
            # stays the exact token the source spelled: re-dumping the parse
            # kept the digits of ``12345678901234567890.1`` but rewrote
            # ``1.10`` as ``1.1`` and ``1e2`` as ``100.0``. Strings keep their
            # escapes and keys their order; only insignificant whitespace
            # goes. A native JSON column (jsonb, MySQL JSON, VARIANT, BSON)
            # may still normalise on store: docs/use/verification.md,
            # "Numbers inside JSON".
            del parsed
            return compact_json_text(value)
    elif isinstance(value, (dict, list, tuple, set, frozenset)):
        parsed = value
    else:
        parsed = value
    return json.dumps(
        parsed,
        ensure_ascii=False,
        separators=(",", ":"),
        default=json_default,
        allow_nan=False,
    )


def vector_component_carrier(value: Any) -> float | None:
    """One VECTOR / embedding component through the write-path float binder.

    ``float(text)`` invented Auto ``1.234`` and collapsed ``2**53+1``.
    Native IEEE floats pass through. Locale money still binds.
    """
    if isinstance(value, bool):
        return None
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            return None
        return value
    if isinstance(value, int):
        try:
            return float_carrier_or_refuse(Decimal(value))
        except (ValueError, Overflow, InvalidOperation):
            return None
    if isinstance(value, Decimal):
        try:
            return float_carrier_or_refuse(value)
        except (ValueError, Overflow, InvalidOperation):
            return None
    text = str(value).strip()
    if not text:
        return None
    parsed = decimal_wire_value(text)
    if parsed is None:
        return None
    try:
        return float_carrier_or_refuse(parsed)
    except (ValueError, Overflow, InvalidOperation):
        return None


def _parse_vector(value: str) -> list[float] | None:
    """Parse a vector literal into a float list; reject dim-mismatched later."""
    text = value.strip()
    if not text:
        return None
    try:
        if text.startswith("["):
            parsed = json_loads_exact(text, parse_constant=_json_reject_nonfinite)
        else:
            parsed = [x.strip() for x in text.split(",") if x.strip()]
        if not isinstance(parsed, list) or not parsed:
            return None
        out: list[float] = []
        for x in parsed:
            f = vector_component_carrier(x)
            if f is None:
                return None
            out.append(f)
        return out
    except (TypeError, ValueError, json.JSONDecodeError):
        return None


def _parse_uuid(value: str) -> str | None:
    text = value.strip()
    try:
        return str(uuid_lib.UUID(text))
    except ValueError:
        return None


#: What a tenant is told when ``hash_pii`` cannot get its key — one sentence,
#: owned by ``services.pii_hash_keys`` (Validate and the write path both say it).
PII_HASH_KEY_SETUP = KEY_UNAVAILABLE_MESSAGE


def _current_workspace() -> str:
    from services.egress_guard import current_egress_workspace
    from services.workspace_filter import current_workspace_stamp

    return current_workspace_stamp(for_write=False) or current_egress_workspace()


def pii_hash_key(workspace_id: str | None = None) -> str:
    """The ``hash_pii`` HMAC key for the workspace, or ``""`` when unavailable.

    An operator-pinned ``PII_HASH_KEY`` (or the legacy ``SECRET``) wins, so a
    deployment that configured one keeps every digest it has written.
    Otherwise each workspace has its own key, generated on first use and
    stored encrypted — deterministic within a workspace, different across them.
    """
    from services.pii_hash_keys import PiiHashKeyUnavailable, active_key, snapshot_secret

    scope = _current_workspace() if workspace_id is None else workspace_id
    # Inside a job: the key the job snapshotted once (one digest per value per
    # job, even across a rotation mid-run — QA review #7).
    snap = snapshot_secret(scope)
    if snap is not None:
        return snap
    try:
        return active_key(scope)[0]
    except PiiHashKeyUnavailable:
        return ""


def _hash_pii(value: str) -> str:
    """HMAC-SHA256 digest under the workspace's key (fails closed, never a default)."""
    secret = pii_hash_key()
    if not secret:
        # Fail closed — never hash with a shared public default (would be reversible
        # across tenants that ship the same binary).
        raise ValueError(PII_HASH_KEY_SETUP)
    digest = hmac.new(
        secret.encode("utf-8"),
        value.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()
    return digest[:32]


TIME_PATTERNS = (
    "%H:%M:%S.%f%z",
    "%H:%M:%S%z",
    "%H:%M:%S.%f",
    "%H:%M:%S",
    "%H:%M%z",
    "%H:%M",
    "%I:%M:%S %p",
    "%I:%M:%S%p",
    "%I:%M %p",
    "%I:%M%p",
)


def _parse_time(value: str) -> str | None:
    """Parse a time string and return a canonical ISO 8601 time.

    Accepts 24-hour and 12-hour forms, with optional microseconds, time-zone
    offsets, and AM/PM markers. Offset / ``Z`` polarity is preserved — never
    strip then re-invent UTC on TIMETZ binds (silent clock corruption).
    """
    from datetime import time as time_cls

    text = value.strip()
    if not text:
        return None
    # Digit-only / epoch tokens are not clock times. CPython
    # ``time.fromisoformat("1704067200")`` invents ``17:04:06.720000``.
    # A real clock always has ``:`` or an AM/PM marker.
    if ":" not in text and not re.search(r"(?i)\b(?:am|pm)\b", text):
        return None
    # Prefer fromisoformat so ``15:30:00+05:30`` keeps tzinfo.
    iso_text = text
    if iso_text.upper().endswith("Z"):
        iso_text = iso_text[:-1] + "+00:00"
    elif iso_text.upper().endswith(" UTC"):
        iso_text = iso_text[:-4].strip() + "+00:00"
    try:
        tm = time_cls.fromisoformat(iso_text)
        return tm.isoformat()
    except ValueError:
        pass
    # strptime fallback — keep tzinfo via timetz() when %z matched.
    stamped = text.upper().replace("Z", "+0000")
    # ``+05:30`` → ``+0530`` for %z on older parsers.
    if len(stamped) >= 6 and stamped[-3] == ":" and stamped[-6] in "+-":
        stamped = stamped[:-3] + stamped[-2:]
    for fmt in TIME_PATTERNS:
        try:
            parsed = datetime.strptime(stamped, fmt)
            tm = parsed.timetz() if parsed.tzinfo is not None else parsed.time()
            return tm.isoformat()
        except ValueError:
            continue
    return None


#: Write-path full redact — destination holds this token, never the source cell.
REDACTED_PLACEHOLDER = "<redacted>"

KNOWN_TRANSFORMS = frozenset({
    "decimal", "integer", "boolean", "date", "datetime", "time", "json", "binary",
    "trim", "trim_id", "uuid", "upper", "lower", "hash_pii", "mask_pii", "redact",
    "none", "identity", "omit", "vector",
    # Logical-type aliases Studio / DDL inference sometimes stamp as the transform id.
    "passthrough", "string", "varchar", "text",
    "phone", "email", "url", "iban", "currency", "percentage", "postal", "base64",
    "strip_controls", "normalize_unicode",
})

# Names plan/preflight and apply_transform both accept. One map — a synonym
# Validate allows cannot fail later as "Unknown transform" (R8-001).
_ENGINE_ALIASES = {
    "cast_decimal": "decimal",
    "cast_number": "decimal",
    "cast_integer": "integer",
    "cast_int": "integer",
    "to_integer": "integer",
    "to_int": "integer",
    "to_decimal": "decimal",
    "to_number": "decimal",
    "to_float": "decimal",
    "cast_boolean": "boolean",
    "cast_bool": "boolean",
    "to_boolean": "boolean",
    "to_bool": "boolean",
    "to_date": "date",
    "to_datetime": "datetime",
    "to_timestamp": "datetime",
    "to_time": "time",
    "to_text": "none",
    "to_string": "none",
    "hash": "hash_pii",
    "md5": "hash_pii",
    "sha256": "hash_pii",
    "parse_json": "json",
    "to_json": "json",
    "date_iso": "datetime",
    "time_iso": "time",
    # Natural-language case/whitespace names operators guess at (D6) — the
    # engine ids are the short forms, so these spellings must not be refused.
    "lowercase": "lower",
    "lower_case": "lower",
    "tolower": "lower",
    "lcase": "lower",
    "uppercase": "upper",
    "upper_case": "upper",
    "toupper": "upper",
    "ucase": "upper",
    "strip": "trim",
    "strip_whitespace": "trim",
    "trim_whitespace": "trim",
    "remove_whitespace": "trim",
    # Spellings the docs have advertised — the engine must not refuse a name
    # an operator read in the product's own docs (C05 minor).
    "normalize_email": "email",
    "date_to_iso": "date",
    "iso_date": "date",
}

_PARAMETERIZED_PREFIXES = (
    "assume_timezone:",
    "replace:",
    "concat:",
    "default:",
)


def is_parameterized_transform(name: str | None) -> bool:
    text = str(name or "").strip().lower()
    return any(text.startswith(prefix) for prefix in _PARAMETERIZED_PREFIXES)


def normalize_engine_transform(raw: str | None) -> str | None:
    """Canonical engine id, or None when neither side of the registry knows it.

    Plan, preflight dry-run, and ``apply_transform`` call this. An alias such
    as ``cast_decimal`` or ``hash`` becomes the id the writer dispatches.
    ``replace:``, ``concat:``, and ``default:`` keep their argument. Anything
    else is unknown to both validation and the write path.
    """
    text = str(raw or "").strip()
    if not text:
        return "none"
    lowered = text.lower()
    for prefix in _PARAMETERIZED_PREFIXES:
        if not lowered.startswith(prefix):
            continue
        arg = text[len(prefix):]
        # A missing zone is still this transform. The executor says
        # "needs a zone" — plan must not relabel it Unknown transform.
        if prefix == "assume_timezone:":
            return prefix + arg
        if prefix == "replace:":
            if ":" not in arg:
                return None
            # Ambiguous argument strings refuse rather than silently chain:
            # ``replace:-:_,upper`` was accepted as the literal replacement
            # ``_,upper`` — the operator meant old='-' new='_' then upper
            # (D14). When the new text ends in ``,<known transform>`` it is
            # indistinguishable from a chained op, so it is refused.
            search, _, repl = arg.partition(":")
            if "," in repl:
                tail = repl.rsplit(",", 1)[-1].strip().lower()
                if tail in KNOWN_TRANSFORMS or tail in _ENGINE_ALIASES:
                    return None
            return prefix + arg
        if arg == "":
            return None
        return prefix + arg
    try:
        from services.transform_resolver import UI_TO_ENGINE

        mapped = UI_TO_ENGINE.get(lowered, UI_TO_ENGINE.get(text))
        if mapped:
            lowered = str(mapped).strip().lower()
    except Exception:
        pass
    lowered = _ENGINE_ALIASES.get(lowered, lowered)
    if lowered in KNOWN_TRANSFORMS:
        return lowered
    return None

def transform_override_refusal(
    overrides: dict[str, str],
    mapped_sources: list[str] | None = None,
) -> str:
    """Why a replay ``transform_overrides`` map is refused; ``""`` when it is valid.

    An override the engine does not know (``"null"``), or one naming a column
    the job never mapped, was staged and then silently ignored — the replay
    re-ran the original cast (QA MX3-15). UI aliases are resolved first.
    """
    mapped = {str(c).strip().lower() for c in mapped_sources or [] if str(c).strip()}
    for column, transform in (overrides or {}).items():
        name = str(transform or "").strip()
        engine = normalize_engine_transform(name)
        if engine is None:
            hint = (
                " To write NULL, send the edited row with that cell set to null."
                if name.lower() in {"null", "none_null", "set_null", "nullify"}
                else ""
            )
            return (
                f"transform_overrides[{column!r}] = {name!r} is not a transform the "
                f"engine applies. Use one of: {', '.join(sorted(KNOWN_TRANSFORMS))}.{hint}"
            )
        if mapped and str(column).strip().lower() not in mapped:
            return (
                f"transform_overrides names column {column!r}, which this job does not "
                f"map (mapped source columns: {', '.join(sorted(mapped))}). The override "
                "would be ignored."
            )
    return ""


#: Rename-only transforms — must not mutate wire (no strip). Trim is opt-in.
_IDENTITY_TRANSFORMS = frozenset({
    "none", "identity", "passthrough", "string", "varchar", "text",
})


#: The transform contract an operator sees (C05): exact semantics, determinism
#: and lossiness per engine id. The plan, the ``describe_connector_transforms``
#: tool, and the transform proof read this one table — an op is either declared
#: here or it is not a transform the product describes.
TRANSFORM_SEMANTICS: dict[str, dict[str, Any]] = {
    "none": {"semantics": "value carried verbatim", "deterministic": True, "lossy": False},
    "identity": {"semantics": "value carried verbatim", "deterministic": True, "lossy": False},
    "passthrough": {"semantics": "value carried verbatim", "deterministic": True, "lossy": False},
    "string": {"semantics": "value carried verbatim", "deterministic": True, "lossy": False},
    "varchar": {"semantics": "value carried verbatim", "deterministic": True, "lossy": False},
    "text": {"semantics": "value carried verbatim", "deterministic": True, "lossy": False},
    "decimal": {"semantics": "parse to fixed-point decimal", "deterministic": True, "lossy": True},
    "integer": {"semantics": "parse to integer (strips leading zeros)", "deterministic": True, "lossy": True},
    "boolean": {"semantics": "parse strict boolean tokens", "deterministic": True, "lossy": True},
    "date": {"semantics": "parse to ISO date", "deterministic": True, "lossy": True},
    "datetime": {"semantics": "parse to ISO timestamp", "deterministic": True, "lossy": True},
    "time": {"semantics": "parse to time", "deterministic": True, "lossy": True},
    "json": {"semantics": "parse to JSON document", "deterministic": True, "lossy": True},
    "binary": {"semantics": "parse to bytes (base64/hex)", "deterministic": True, "lossy": True},
    "vector": {"semantics": "parse to numeric vector", "deterministic": True, "lossy": True},
    "uuid": {"semantics": "parse to canonical UUID", "deterministic": True, "lossy": True},
    "trim": {"semantics": "strip leading/trailing whitespace", "deterministic": True, "lossy": True},
    "trim_id": {"semantics": "strip identifier whitespace", "deterministic": True, "lossy": True},
    "upper": {"semantics": "uppercase per SQL UPPER: one character in, one out, ß kept (no trim)", "deterministic": True, "lossy": False},
    "lower": {"semantics": "lowercase per SQL LOWER: one character in, one out (no trim)", "deterministic": True, "lossy": False},
    "hash_pii": {"semantics": "one-way HMAC-SHA256 hash (requires key)", "deterministic": True, "lossy": True},
    "mask_pii": {"semantics": "one-way PII mask", "deterministic": True, "lossy": True},
    "redact": {"semantics": "one-way constant redaction token", "deterministic": True, "lossy": True},
    "omit": {"semantics": "column not written", "deterministic": True, "lossy": True},
    "phone": {"semantics": "normalize phone number: formatting dropped; a leading + country code is kept as E.164 (+15551234567); without one the national digits are written (no region assumed)", "deterministic": True, "lossy": True},
    "email": {"semantics": "normalize email address", "deterministic": True, "lossy": True},
    "url": {"semantics": "normalize URL", "deterministic": True, "lossy": True},
    "iban": {"semantics": "normalize IBAN", "deterministic": True, "lossy": True},
    "currency": {"semantics": "parse currency to number", "deterministic": True, "lossy": True},
    "percentage": {"semantics": "parse percentage to number", "deterministic": True, "lossy": True},
    "postal": {"semantics": "normalize postal code", "deterministic": True, "lossy": True},
    "base64": {"semantics": "normalize base64 payload", "deterministic": True, "lossy": True},
    "strip_controls": {"semantics": "remove control characters: every control character (tab, newline and carriage return included, as well as NUL, ESC, DEL) and invisible format character (zero-width space, BOM) is deleted with nothing in its place ('a<TAB>b' -> 'ab'); no other character or whitespace changes (normalize_unicode turns tabs and newlines into one space)", "deterministic": True, "lossy": True},
    "normalize_unicode": {"semantics": "NFKC normalize + collapse whitespace", "deterministic": True, "lossy": True},
    "replace:": {"semantics": "replace OLD with NEW (replace:OLD:NEW)", "deterministic": True, "lossy": True},
    "concat:": {"semantics": "append literal suffix (concat:TEXT)", "deterministic": True, "lossy": True},
    "default:": {"semantics": "use literal when cell is empty (default:TEXT)", "deterministic": True, "lossy": True},
    "assume_timezone:": {"semantics": "attach timezone to naive instants", "deterministic": True, "lossy": False},
}


def describe_transforms() -> list[dict[str, Any]]:
    """Operator-facing transform catalog for ``describe_connector_transforms``.

    Every entry is one engine id (or a parameterized family) with its exact
    semantics, a deterministic flag, and a lossy flag — the contract the plan
    shows. Aliases resolve through ``normalize_engine_transform``.
    """
    out: list[dict[str, Any]] = []
    for name in sorted(TRANSFORM_SEMANTICS):
        meta = TRANSFORM_SEMANTICS[name]
        out.append({"transform": name, **meta})
    return out


def _one_to_one_case(text: str, full: Callable[[str], str], simple: Callable[[str], str]) -> str:
    mapped = full(text)
    if len(mapped) == len(text):
        # Case mapping never shortens a character, so equal length means no
        # character expanded and the full mapping is already one-to-one.
        return mapped
    out: list[str] = []
    for ch in text:
        one = full(ch)
        if len(one) != 1:
            one = simple(ch)
        out.append(one if len(one) == 1 else ch)
    return "".join(out)


def sql_upper(text: str) -> str:
    """UPPER as PostgreSQL / MySQL / SQL Server / Oracle apply it (D13).

    Engines use the one-character (simple) Unicode mapping. Python's full
    mapping expands ß -> SS and ﬁ -> FI, which no SQL UPPER does and which can
    push a value past the VARCHAR(n) its source fitted. Where the full mapping
    expands, the single-character titlecase form is the simple mapping
    (U+1FB3 -> U+1FBC); otherwise the character is kept, as ß is.
    """
    return _one_to_one_case(text, str.upper, str.title)


def sql_lower(text: str) -> str:
    """LOWER as SQL engines apply it: İ -> i, never i + U+0307 (D13)."""
    return _one_to_one_case(text, str.lower, lambda ch: ch.lower()[:1])


def strip_control_characters(text: str) -> str:
    """``strip_controls``: delete every control (Cc — tab, newline and CR
    included) and format (Cf) character; nothing else changes (D351).

    The one implementation for the Map transform, a column_transforms
    pipeline step (shape class ``all_controls``) and the proof's recompute.
    """
    return "".join(ch for ch in text if unicodedata.category(ch) not in ("Cc", "Cf"))


def _strip_format_controls(text: str) -> str:
    """Remove format/control chars warehouses reject; keep tab/newline/carriage return."""
    cleaned: list[str] = []
    for ch in text:
        cat = unicodedata.category(ch)
        if cat == "Cf":
            continue
        if cat == "Cc" and ch not in "\t\n\r":
            continue
        cleaned.append(ch)
    return "".join(cleaned)


def _parse_binary(value: str) -> str | None:
    """Normalize binary wire to base64 text for the transform pipeline.

    Accepts already-base64 payloads and common hex carriers (Postgres ``\\x…``,
    ``0x…``). Refuse silent UTF-8→base64 invent — that mutates operator data
    (Airbyte historically did this; destinations then write wrong bytes).
    """
    text = value.strip()
    if not text:
        return None
    try:
        base64.b64decode(text, validate=True)
        return text
    except Exception:
        pass
    hex_body: str | None = None
    if text.lower().startswith("\\x"):
        hex_body = text[2:]
    elif text.lower().startswith("0x"):
        hex_body = text[2:]
    if hex_body is not None:
        try:
            raw = bytes.fromhex(hex_body)
        except ValueError:
            return None
        return base64.b64encode(raw).decode("ascii")
    return None

def infer_transform(source_col: str, target_col: str, inferred_type: str) -> str:
    return infer_transform_for_mapping(source_col, target_col, inferred_type, None)


def _samples_prefer_boolean_over_integer(samples: list[str] | None) -> bool:
    """True when samples parse as booleans but not as plain integers (true/false).

    Used when the destination DDL is INTEGER (SQLite bool affinity) so we coerce
    with the boolean transform instead of inventing a create-new text column.
    """
    if not samples:
        return False
    checked = 0
    bool_ok = 0
    int_ok = 0
    for raw in samples[:8]:
        if raw is None:
            continue
        text = str(raw).strip()
        if not text:
            continue
        checked += 1
        if _parse_boolean(text) is not None:
            bool_ok += 1
        try:
            int(text, 10)
            int_ok += 1
        except ValueError:
            pass
    if checked < 2:
        return False
    return (bool_ok / checked) >= 0.9 and (int_ok / checked) < 0.5


_CLOCK_RE = re.compile(r"\d{1,2}:\d{2}|T\d{2}|\b(?:AM|PM)\b", re.I)


def _samples_are_date_only(source_samples: list[str] | None) -> bool:
    """True when the column is date-shaped and no sampled cell carries a clock.

    Every sample is read: one ``2024-01-01 10:30:00`` past a window of clean
    dates is the cell that proves the column holds a time of day.
    """
    cells = [str(c).strip() for c in (source_samples or []) if str(c or "").strip()]
    return bool(cells) and _samples_look_temporal(cells) and not any(
        _CLOCK_RE.search(c) for c in cells
    )


def _samples_look_temporal(source_samples: list[str] | None) -> bool:
    """True when most non-empty samples look date/time-like (not status/enum text)."""
    if not source_samples:
        return False
    hits = 0
    checked = 0
    for raw in source_samples[:25]:
        text = str(raw or "").strip()
        if not text:
            continue
        checked += 1
        if _DATE_LIKE_RE.search(text):
            hits += 1
    return checked >= 2 and (hits / checked) >= 0.8


_YEAR_COLUMN_NAMES = frozenset({"year", "fiscalyear", "calendaryear", "yr"})


def _is_calendar_year_number(
    source_col: str, src_logical: str, source_samples: list[str] | None
) -> bool:
    """True for a column that *holds a year number*, not merely one named "Year".

    The name alone is not evidence. Spreadsheet exports routinely put a real
    instant (``2019-01-01T00:00:00``) in a column called ``Year``; forcing the
    integer transform there makes every row fail ``Invalid integer`` at Validate
    with no remap that can clear it, because the declared pair is already
    TIMESTAMP → TIMESTAMP. A temporal source type or temporal-looking samples
    therefore veto the heuristic.
    """
    if re.sub(r"[^a-z0-9]", "", (source_col or "").lower()) not in _YEAR_COLUMN_NAMES:
        return False
    if src_logical in {"datetime", "date", "timestamp", "time"}:
        return False
    return not _samples_look_temporal(source_samples)


def _samples_need_numeric_parse(source_samples: list[str] | None) -> bool:
    """True when declared-numeric samples still look like text that must parse."""
    if not source_samples:
        return False
    for raw in source_samples[:12]:
        text = str(raw).strip()
        if any(mark in text for mark in ("$", "€", "£", "¥", "%", ",")):
            return True
    return False


def infer_transform_for_mapping(
    source_col: str,
    target_col: str,
    source_type: str,
    target_type: str | None = None,
    source_samples: list[str] | None = None,
    destination_db_type: str = "",
) -> str:
    """Pick transform from source/target logical types, column semantics, and samples.

    ``destination_db_type`` disambiguates carriers whose name understates what
    they hold — MongoDB's BSON ``date`` is a full millisecond instant, not a
    calendar day, so a datetime source must not be truncated into it.
    """
    from services.type_system import normalize_logical_type

    from services.type_system import parse_numeric_precision_scale, temporal_carrier_holds_time

    from services.type_system import is_bitstring_carrier

    src = normalize_logical_type(source_type)
    tgt = normalize_logical_type(target_type) if target_type else None
    tgt_name = target_col.lower()
    if is_bitstring_carrier(target_type) or (
        is_bitstring_carrier(source_type) and tgt in {None, "binary"}
    ):
        # BIT / VARBIT hold 0/1 text, not bytes: the hex/base64 ``binary``
        # parse refused an odd-length ``101`` (D79). Identity carries the
        # digits; the writer's bit-string quarantine checks digits and width.
        return "none"

    semantic = detect_semantic_type(source_col, source_samples)
    samples_temporal = _samples_look_temporal(source_samples)
    src_temporal = src in {"datetime", "date", "timestamp", "time"}

    # Native numeric wire already is a number — do not invent a string parse.
    # Parse integer/decimal is reserved for text/unknown sources, or dirty
    # CSV/Excel cells that still carry currency / grouping marks.
    _native_numeric = src in {"integer", "decimal", "float"} and not _samples_need_numeric_parse(
        source_samples
    )
    if tgt == "decimal" and target_type:
        _p, _s = parse_numeric_precision_scale(target_type)
        if _s == 0 and src == "integer":
            return "none" if _native_numeric else "integer"

    # Explicit, non-generic target type wins; if the source is already numeric
    # use a direct numeric transform, otherwise apply semantic transforms.
    if tgt and tgt not in {"string", "text"}:
        if tgt == "integer":
            # SQLite/MySQL/etc. store BOOLEAN as INTEGER. Coerce boolean sources
            # (and true/false text samples) with the boolean transform so remaps
            # do not invent active_text / null out the existing flag column.
            if src == "boolean" or _samples_prefer_boolean_over_integer(source_samples):
                return "boolean"
            return "none" if _native_numeric else "integer"
        if tgt == "decimal":
            if src in {"string", "text", "unknown"} and semantic == "currency":
                return "currency"
            if src in {"string", "text", "unknown"} and semantic == "percentage":
                return "percentage"
            return "none" if _native_numeric else "decimal"
        if tgt == "float":
            # Native float/decimal/int already numeric — IEEE DDL is type_system.
            return "none" if _native_numeric else "decimal"
        if tgt == "boolean":
            return "boolean"
        if tgt in {"json", "array"}:
            # Dest-exists typed array → typed array is identity, not JSON invent.
            if src == "array" and tgt == "array":
                return "none"
            return "json"
        if tgt == "binary":
            return "binary"
        if tgt == "datetime":
            # Calendar year number columns must stay integer (FSI "Year"), not
            # invent datetime coerce that then FAIL_JOBs on blank Excel cells.
            if _is_calendar_year_number(source_col, src, source_samples):
                return "integer"
            # Never force a date cast on non-temporal VARCHAR (status → posted_date).
            # Let G3/G5 declare the type mismatch instead of lucky-parse corruption.
            if src_temporal or samples_temporal:
                return "datetime"
            return "none"
        if tgt == "date":
            if _is_calendar_year_number(source_col, src, source_samples):
                return "integer"
            # Narrowing a datetime into a date-only column drops the time of day.
            # Only do it when the destination genuinely cannot hold a time;
            # document stores map both logical types onto one instant carrier.
            if src == "datetime" and temporal_carrier_holds_time(destination_db_type):
                return "datetime"
            if src_temporal or samples_temporal:
                return "date"
            return "none"
        if tgt == "time":
            if src_temporal or samples_temporal:
                return "time"
            return "none"
        if tgt == "uuid":
            return "uuid"
        if tgt == "vector":
            return "vector"
        # Specialty types travel as identity text/binary payloads — never invent a cast.
        if tgt in {"interval", "geography"}:
            return "none"

    # Source type is the pivot when the target is generic (e.g., VARCHAR).
    # Native numerics stay identity; but a numeric-typed source whose textual
    # values still carry currency symbols / locale grouping ($1,000.00, €2.000,50)
    # must be normalised even into a text sink — otherwise the raw formatted
    # string is written verbatim and money fidelity is lost. ``_native_numeric``
    # is False exactly when the samples still need a parse.
    if src == "integer":
        return "none" if _native_numeric else "integer"
    if src == "decimal":
        return "none" if _native_numeric else "decimal"
    if src == "float":
        return "none" if _native_numeric else "decimal"
    if src == "boolean":
        return "boolean"
    if src in {"json", "array"}:
        return "json"
    if src == "binary":
        # Binary→text sinks must not force base64 rewrite as identity.
        # Keep bytes as identity payload; Map/G3 treat domain polarity via
        # Accept risk (hex/base64 mutate is not "preserve").
        if tgt in {"string", "text", "json", "unknown"} or not target_type:
            return "none"
        return "binary"
    if src == "datetime":
        return "datetime"
    if src == "date":
        return "date"
    if src == "time":
        return "time"
    if src == "uuid":
        return "uuid"
    if src == "vector":
        return "vector"
    if src in {"interval", "geography"}:
        return "none"

    # Semantic column names drive the transform for generic string targets.
    # For string/unknown targets, preserve currency/percentage/email/url/phone
    # as text to avoid data loss / false quarantine (e.g. empty image→url on
    # TEXT, '$100' stripped to 100). Typed sinks still get semantic casts below.
    if semantic in {
        "currency",
        "percentage",
        "phone",
        "email",
        "url",
        "iban",
        "postal",
        "base64",
    }:
        if tgt in {"string", "text", "unknown"} or not tgt:
            return "none"
        if semantic == "phone":
            return "phone"
        if semantic == "email":
            return "email"
        if semantic == "url":
            return "url"
        if semantic == "iban":
            return "iban"
        if semantic == "postal":
            return "postal"
        if semantic == "base64":
            return "base64"
        # currency / percentage on numeric tgt already handled above when tgt set
        return "none"
    if semantic == "timestamp":
        # Date-shaped text with no clock in any cell is a calendar day. A
        # single unparseable cell kept the profiler from settling on DATE,
        # and the datetime parse then created TIMESTAMP and landed every
        # ``2024-01-01`` as ``2024-01-01 00:00:00`` (D291).
        return "date" if _samples_are_date_only(source_samples) else "datetime"

    src_col = source_col.upper()
    # Calendar year number (FSI "Year", fiscal_year) is INTEGER — never invent
    # datetime coerce for a 4-digit year field (empty cells then FAIL_JOB).
    if _is_calendar_year_number(source_col, src, source_samples):
        if tgt in {"datetime", "timestamp", "timestamptz", "date"}:
            return "integer"
        if not tgt or tgt in {"string", "text", "unknown", "integer", "bigint"}:
            return "integer"
    # Name-heuristic decimal only when the destination is numeric — never invent
    # a cast that strips currency markers into a VARCHAR/TEXT sink.
    if tgt not in {"string", "text", "unknown", None} and (
        "amount" in tgt_name
        or "total" in tgt_name
        or "weight" in tgt_name
        or src_col in {
            "AMT", "PAY_AMT", "PAYMENT_AMT", "VALUE",
        }
    ):
        return "decimal"
    src_lower = source_col.lower()
    # Only apply date transforms when the SOURCE looks temporal — never because
    # the target name alone contains "date" (status → posted_date_estimated).
    source_looks_temporal = (
        semantic == "timestamp"
        or src in {"date", "datetime", "time"}
        or "date" in src_lower
        or "time" in src_lower
        or src_lower.endswith("_at")
        or src_lower.endswith("_dt")
        or src_col.endswith("_DT")
        or src_col in {"TXN_DT", "PAY_DT", "PAYMENT_DT", "TRANS_DT"}
    )
    if source_looks_temporal and (
        "date" in tgt_name
        or tgt_name.endswith("_dt")
        or src_col.endswith("_DT")
        or src_col in {"TXN_DT", "PAY_DT", "PAYMENT_DT", "TRANS_DT"}
    ):
        # Text sinks store the source token. Date→ISO here invents a parse,
        # fails Auto-ambiguous 01/02/2024, then frames VARCHAR→VARCHAR as
        # fidelity collapse. Existing DATE dest already returned above via
        # tgt == "date". Currency / email / phone already preserve text sinks.
        if tgt in {"string", "text", "unknown"} or not tgt:
            return "none"
        # Auto-ambiguous 01/02/2024 is not a calendar type. Inventing Date→ISO
        # from the name, then DATE dest, then a Risk Contract, is this
        # pipeline charging for its own guess.
        if samples_are_auto_ambiguous_dates(source_samples):
            return "none"
        return "datetime" if src == "datetime" or "epoch" in src_lower else "date"
    if tgt_name.endswith("_id") or tgt_name.endswith("id") or src_col.endswith("_ID"):
        # A text sink stores the source token. Trimming an id-named text column
        # rewrote a whitespace-only TINYTEXT ' ' to '' on one side of Gate-8
        # while the writer stored ' ' (QA: Rfam clan previous_id, "source=''
        # dest=' '"), and would silently change identity values. Same rule as
        # the date-named branch above; a typed id target returned earlier.
        if tgt in {"string", "text", "unknown"} or not tgt:
            return "none"
        return "trim_id"
    if "qty" in tgt_name or "quantity" in tgt_name:
        # A text plan stays text. The name alone must not cast 'bad' as an
        # integer after Map approved VARCHAR (R4-D02).
        if tgt in {"integer", "bigint"}:
            return "integer"
        if tgt in {"decimal", "float", "double"}:
            return "decimal" if src != "integer" else "integer"
        return "none"
    # Prefer preserve/identity over trim — operators who want strip choose Trim.
    return "none"


#: A zoneless source column carries wall-clock digits and no zone, so writing it
#: to an instant carrier has to pick one. Guessing UTC is what silently shifts a
#: business day; this transform is the operator supplying the fact the source
#: never recorded, so the instant is asserted rather than invented.
ASSUME_TIMEZONE_PREFIX = "assume_timezone:"


def _apply_assume_timezone(text: str, transform: str) -> tuple[Any, str | None]:
    """Attach a declared zone to a zoneless datetime.

    A value that already carries an offset is left alone: it has an instant, and
    overriding it with a declared zone would move a timestamp the source was
    explicit about.
    """
    from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

    zone_name = transform[len(ASSUME_TIMEZONE_PREFIX):].strip()
    if not zone_name:
        return None, "assume_timezone needs a zone, e.g. assume_timezone:UTC"
    try:
        zone = ZoneInfo(zone_name)
    except (ZoneInfoNotFoundError, ValueError, KeyError):
        return None, f"Unknown timezone: {zone_name!r}"

    parsed = _parse_datetime(text)
    if parsed is None:
        return None, f"Invalid datetime: {text!r}"
    try:
        moment = datetime.fromisoformat(str(parsed).replace("Z", "+00:00"))
    except ValueError:
        return None, f"Invalid datetime: {text!r}"
    attached, err = attach_timezone(moment, zone, wall_text=text, zone_name=zone_name)
    if err:
        return None, err
    return _format_datetime(attached), None


def attach_timezone(
    moment: datetime,
    zone: Any,
    *,
    wall_text: str = "",
    zone_name: str = "",
) -> tuple[datetime | None, str | None]:
    """Place a zoneless wall clock in ``zone`` — the one rule for every path.

    ``assume_timezone:`` on a Map column and a recipe's timestamp cast with a
    ``timezone`` both call this, so a chain and a single transform cannot
    disagree about a DST gap or an ambiguous fall-back hour.
    """
    zone_name = zone_name or str(getattr(zone, "key", zone))
    text = wall_text or moment.isoformat(sep=" ")
    # An offset the source stated is an instant already; a declared zone must not
    # move it.
    if moment.tzinfo is not None:
        return moment, None
    try:
        first = moment.replace(tzinfo=zone, fold=0)
        second = moment.replace(tzinfo=zone, fold=1)
        utc_first = first.astimezone(timezone.utc)
        utc_second = second.astimezone(timezone.utc)
    except (ValueError, OverflowError) as exc:
        return None, f"Could not apply zone {zone_name!r}: {exc}"

    def _round_trips(aware: datetime) -> bool:
        civil = aware.astimezone(timezone.utc).astimezone(zone).replace(tzinfo=None)
        return civil == moment.replace(fold=0)

    # A spring-forward gap does not exist. zoneinfo still attaches an offset
    # to both folds, and those offsets differ, so fold inequality is not
    # enough to tell a gap from an ambiguous fall-back. Neither fold
    # round-trips to the wall clock the operator wrote. Inventing 07:30Z
    # for 02:30 would disagree with the source database and leave no flag.
    if not _round_trips(first) and not _round_trips(second):
        return None, (
            f"Wall clock {text!r} does not exist in timezone {zone_name!r}"
        )
    # Ambiguous fall-back: both folds are real instants of the same civil
    # time. PostgreSQL ``AT TIME ZONE`` uses the later one (standard time,
    # fold=1). fold=0 is the earlier occurrence and is an hour off that.
    if utc_first != utc_second:
        chosen = second if _round_trips(second) else first
        return chosen, None
    return first, None


def _era_literal_through(text: str, transform: str) -> tuple[Any, str | None]:
    """A BC / five-digit-year literal under a date or zone transform (D65)."""
    if not transform.startswith(ASSUME_TIMEZONE_PREFIX):
        return text, None
    from connectors.sql_temporal import input_has_timezone, is_bc_temporal_literal

    if input_has_timezone(text):
        return text, None
    zone = transform[len(ASSUME_TIMEZONE_PREFIX):].strip()
    if zone.upper() in {"UTC", "ETC/UTC", "Z", "GMT", "ETC/GMT"} and ":" in text:
        # UTC has the same offset in every era, so the instant is exact.
        if is_bc_temporal_literal(text):
            body = re.sub(r"\s*\bBC\s*$", "", text, flags=re.IGNORECASE)
            return f"{body}+00 BC", None
        return f"{text}+00", None
    return None, (
        f"{text!r} is outside the years zone rules cover, so "
        f"assume_timezone:{zone} cannot place it on the UTC timeline. "
        "Map it to TEXT to keep the literal, or declare UTC"
    )


def _engine_cell_sentinel(raw: Any) -> str:
    """``missing``, ``null``, or ``""`` for a cell the reader marked specially."""
    if type(raw) is str:
        text = raw
    elif raw is None:
        return ""
    else:
        text = str(raw)
    if "_" not in text:
        return ""
    lowered = text.strip().lower()
    if lowered == "__df_missing__" or text == "__DF_MISSING__":
        return "missing"
    if lowered in {"__df_sql_null__", "__df_ddb_null__"}:
        return "null"
    return ""


def apply_transform(
    raw: str | None,
    transform: str,
    *,
    accept_informal_boolean: bool = False,
) -> tuple[Any, str | None]:
    """Returns (value, error).

    Explicit SQL/Dynamo NULL sentinels → None. Empty string is preserved for
    identity/string transforms so ``''`` ≠ SQL NULL on VARCHAR round-trips;
    typed transforms still coerce empty → None.

    A plain text cell under a canonical cast is answered by
    ``services.cell_fastpath.fast_transform`` (the same result).
    """
    canon_early = normalize_engine_transform(transform)
    if canon_early in {"integer", "decimal"} and isinstance(raw, str) and raw:
        # Most cells are ordinary digits. Only 0, a sign, or a space can be
        # '007' (D467). Skip the identifier check otherwise.
        head = raw[0]
        if head in "0+-" or head.isspace():
            from services.schema_inference import leading_zero_identifier

            if leading_zero_identifier(raw):
                # '007' and '+007' are identifiers. The fast path would store 7
                # (D467). Phrase it as a numeric cast refusal so a file load holds
                # the row out instead of aborting the mapping.
                token = raw.strip()
                return None, (
                    f"Invalid {canon_early}: {token!r} keeps a leading zero; "
                    f"a {canon_early} column would drop it"
                )
    fast = _cell_fastpath.fast_transform(raw, transform)
    if fast is not _cell_fastpath.MISS:
        return fast
    canon = normalize_engine_transform(transform)
    if str(transform or "").strip() and canon is None:
        return None, (
            f"Unknown transform: {transform!r} — valid names are listed by "
            "describe_connector_transforms / KNOWN_TRANSFORMS."
        )
    transform = canon or "none"
    transform_key = transform.lower()
    # Parameterised ops share the registry with plan. Empty is a real input
    # for default/concat/replace — not a typed-cast failure. Sentinels are
    # resolved first so default/concat/replace cannot write the sentinel text.
    if transform_key.startswith(("default:", "concat:", "replace:")):
        sentinel = _engine_cell_sentinel(raw)
        if sentinel == "missing":
            from services.value_serializer import DF_MISSING_SENTINEL

            return DF_MISSING_SENTINEL, None
        if sentinel == "null":
            raw = None
    if transform_key.startswith("default:"):
        if raw is None or str(raw).strip() == "":
            return transform.split(":", 1)[1], None
        return raw if type(raw) is str else str(raw), None
    if raw is None:
        return None, None
    if transform_key.startswith("concat:"):
        base = raw if type(raw) is str else str(raw)
        return base + transform[len("concat:"):], None
    if transform_key.startswith("replace:"):
        base = raw if type(raw) is str else str(raw)
        search, _, repl = transform[len("replace:"):].partition(":")
        return base.replace(search, repl), None
    if isinstance(raw, str):
        # ``isinstance`` (not ``type(...) is str``) keeps ``WireLiteral`` intact —
        # a decoded sentinel-spelling literal must survive to the sentinel check
        # below, where it is treated as real text rather than decoded to NULL.
        raw_s = raw
    elif isinstance(raw, (bytes, bytearray, memoryview)):
        # Bytes must serialize through the canonical wire (base64), never
        # str() — str(b'\x00') is the repr "b'\\x00'" which _parse_binary
        # then refuses (X-46 sibling). Zero-length bytes serialize to "".
        from services.value_serializer import cell_to_string

        raw_s = cell_to_string(bytes(raw))
    elif isinstance(raw, Decimal):
        # str() spells tiny/huge decimals in scientific form ('1.50E-8'), and an
        # identity/carry then binds that text verbatim (X-27). Emit the same
        # canonical wire the readers already produce via cell_to_string —
        # safe_decimal_text keeps scale-exact fixed-point (and a short exact
        # scientific form only for exponents a DECIMAL column cannot hold).
        from services.value_serializer import safe_decimal_text

        raw_s = safe_decimal_text(raw) or str(raw)
    else:
        raw_s = str(raw)
    # Every engine sentinel is underscore-delimited, so a value without an
    # underscore cannot be one. The check keeps the identity path — the most
    # common transform on the widest tables — off ``strip().lower()`` of every
    # cell it carries through unchanged.
    if "_" in raw_s:
        from services.value_serializer import WireLiteral

        if isinstance(raw_s, WireLiteral):
            # Decoded sentinel-spelling literal — real text, never absence.
            pass
        else:
            lowered = raw_s.strip().lower()
            # Sparse CDC / schemaless absent field — never coerce to SQL NULL or identity text.
            if lowered == "__df_missing__" or raw_s == "__DF_MISSING__":
                from services.value_serializer import DF_MISSING_SENTINEL

                return DF_MISSING_SENTINEL, None
            # Explicit NULL sentinels must never land as literal strings in any dest.
            if lowered in {"__df_sql_null__", "__df_ddb_null__"}:
                return None, None

    transform_l = (transform or "none").strip().lower()
    # Identity aliases preserve the exact wire, so they need nothing below.
    if transform_l in _IDENTITY_TRANSFORMS:
        return raw_s, None

    # ``__DF_ESC__``-escaped literals decode to their literal text here — a
    # user string colliding with a sentinel spells ``__DF_ESC__`` + sentinel on
    # the wire; casts and error messages belong on the literal, not the wire
    # encoding (D113/D109 sentinel layer).
    from services.value_serializer import unescape_wire_text

    unescaped = unescape_wire_text(raw_s)
    text = unescaped.strip()
    if transform_l in {"omit", "intentional_omit", "drop", "exclude"}:
        return None, "intentional omit — mapping should not project"

    # Identity / text transforms: empty string is a real value.
    if transform_l == "redact":
        # One-way: every non-null cell becomes the same token. Empty string is
        # still a cell the operator asked to redact, not a SQL NULL.
        return REDACTED_PLACEHOLDER, None

    if transform_l == "strip_controls":
        # Only control/format characters go: no trim, no whitespace collapse,
        # so the single step and a pipeline step write the same value (D351).
        return strip_control_characters(unescaped), None
    if text == "" and transform_l in _KEEP_EMPTY_TRANSFORMS:
        return "", None
    if text == "" and transform_l == "binary":
        # Zero-length binary is a real value — VARBINARY/bytea/BLOB accept it
        # and it is distinct from NULL (which arrives as the null sentinel and
        # short-circuits above). Only the truly empty wire means b'' here:
        # whitespace cannot be a base64 payload, so it still errors (X-46).
        if raw_s == "":
            return "", None
        return None, "Empty value cannot coerce to binary"
    # Typed + semantic transforms: empty/whitespace must not silently become SQL NULL.
    # That bypassed Risk Contracts (no err → no CAST/QUARANTINE path) and looked
    # like a successful write. Empty → error; continue policies may quarantine or
    # coerce_null only when the contract/job policy says so.
    if text == "" and transform_l in _TYPED_TRANSFORMS:
        return None, f"Empty value cannot coerce to {transform_l}"
    if text == "":
        return None, f"Empty value cannot coerce to {transform_l or 'transform'}"

    # Null/missing sentinels for typed transforms must surface as coerce errors
    # (Risk Contract / quarantine path) — never silent NULL invent.
    # Exception: NaN / ±Infinity are NOT SQL null for JSON/vector — reject as
    # non-finite (never invent JSON null / empty embedding).
    if transform_l in _TYPED_TRANSFORMS:
        low = text.lower()
        if low in NULL_SENTINELS:
            # JSON literal ``null`` is a value. The missing-cell sentinel
            # table must not reject it (R4-D03). NaN / Infinity stay rejected.
            if transform_l == "json" and low == "null":
                pass
            elif transform_l in {"json", "vector"} and low in _NONFINITE_TOKENS:
                pass  # fall through to typed parsers that reject non-finite
            elif transform_l == "decimal" and low in _NONFINITE_TOKENS:
                pass  # DATA-8: handled below as a value
            else:
                return None, f"Null sentinel {text!r} cannot coerce to {transform_l}"

    if transform == "decimal" and text.lower() in _NONFINITE_TOKENS:
        # DATA-8: IEEE NaN / ±Infinity are values a double, real or PostgreSQL
        # numeric holds; a carrier that can't is refused by the writer, never
        # turned into NULL or a "null sentinel" error.
        low = text.lower()
        return Decimal("NaN" if low == "nan" else ("-Infinity" if low.startswith("-") else "Infinity")), None
    if transform == "decimal":
        bool_as_number = canonical_boolean_as_number(text)
        if bool_as_number is not None:
            return Decimal(bool_as_number), None
        # Currency and percent markers are part of an explicit decimal cast.
        # Inference still refuses to call a marked token an integer (R4-D07);
        # a bare integer transform stays strict below.
        parsed = _parse_decimal(text, allow_markers=True)
        if parsed is None:
            return None, (
                strict_decimal_comma_reason(text)
                or ambiguous_grouping_reason(text)
                or f"Invalid decimal: {text!r}"
            )
        # Return Decimal so bind does not re-apply locale to the canonical
        # spelling (EU ``1,234`` → ``1.234`` must not become thousands 1234).
        # Extreme scientific stays a short string (never expand 1e1000000).
        if "e" in parsed.lower():
            return parsed, None
        try:
            return Decimal(parsed), None
        except (InvalidOperation, Overflow, ValueError):
            return parsed, None

    if transform == "integer":
        bool_as_number = canonical_boolean_as_number(text)
        if bool_as_number is not None:
            return bool_as_number, None
        parsed_int = _parse_integer(text, allow_markers=False)
        if parsed_int is None:
            return None, integer_parse_failure_reason(text)
        return parsed_int, None

    if transform == "boolean":
        parsed_bool = (
            _parse_operator_boolean(text)
            if accept_informal_boolean
            else _parse_boolean(text)
        )
        if parsed_bool is None:
            return None, f"Invalid boolean: {text!r}"
        return parsed_bool, None

    if transform in {"date", "datetime"} and text.strip().lower() in _PG_TEMPORAL_INFINITY:
        # D63 — PostgreSQL infinity is data, not a malformed date. It passes
        # through verbatim; the destination bind carries it to the PG family
        # and refuses it by name everywhere else (never a clamped 9999-12-31).
        return text.strip().lower(), None

    if (
        transform in {"date", "datetime"} or transform.startswith(ASSUME_TIMEZONE_PREFIX)
    ):
        from connectors.sql_temporal import beyond_python_calendar

        if beyond_python_calendar(text):
            # D65 — a BC date / five-digit year is the source's value, not an
            # invalid date. Same rule as infinity: the destination bind
            # (coerce_sql_temporal) keeps it or refuses it by name.
            return _era_literal_through(text.strip(), transform)

    if transform in {"date", "datetime"}:
        mixed = mixed_date_format_reason(text)
        if mixed:
            return None, f"Invalid {transform}: {mixed}"

    if transform == "date":
        if _is_ambiguous_mdy_dmy(text):
            return None, (
                f"Invalid date: {text!r} — day/month order is ambiguous; "
                "set date locale MDY or DMY"
            )
        parsed = _parse_date(text, with_time=True)
        if parsed is None:
            return None, _calendar_reason(text) or f"Invalid date: {text!r}"
        clock = _non_midnight_clock(text)
        if clock:
            # A DATE carrier cannot hold a time of day. Dropping it silently
            # turned a planned DATE into a lossy write nothing reported (D291);
            # the row is a finding the contract can hold out instead.
            return None, (
                f"Invalid date: {text!r} carries the time of day {clock}, which a "
                "DATE column cannot hold — map to a TIMESTAMP column, or hold the "
                "row out with QUARANTINE_ROW / CAST_AND_CONTINUE"
            )
        return parsed, None

    if transform == "datetime":
        parsed = _parse_datetime(text)
        if parsed is None:
            return None, _calendar_reason(text) or f"Invalid datetime: {text!r}"
        return parsed, None

    if transform.startswith(ASSUME_TIMEZONE_PREFIX):
        return _apply_assume_timezone(text, transform)

    if transform == "time":
        from services.mysql_time_text import MYSQL_TIME_TEXT_RE

        if MYSQL_TIME_TEXT_RE.match(text):
            # MySQL TIME text, kept as spelled: a signed interval
            # (-838:59:59 .. 838:59:59) is a valid TIME no wall-clock parser
            # reads, and re-rendering an in-range clock dropped TIME(6)'s
            # trailing zeros on a text carrier. A wall-clock destination
            # still refuses an out-of-range value by name at the bind.
            return text, None
        parsed = _parse_time(text)
        if parsed is None:
            return None, f"Invalid time: {text!r}"
        return parsed, None

    if transform == "json":
        json_input = raw if isinstance(raw, (dict, list, tuple, set, frozenset)) else text
        try:
            parsed_json = _parse_json(json_input)
        except ValueError as exc:
            return None, str(exc)
        if parsed_json is None:
            return None, f"Invalid JSON: {text!r}"
        return parsed_json, None

    if transform == "vector":
        parsed_vec = _parse_vector(text)
        if parsed_vec is None:
            return None, f"Invalid vector: {text!r}"
        return parsed_vec, None

    if transform == "binary":
        parsed_binary = _parse_binary(text)
        if parsed_binary is None:
            return None, f"Invalid binary: {text!r}"
        return parsed_binary, None

    if transform in {"trim", "trim_id"}:
        # Strip the ends only. Collapsing internal runs rewrote '  pad  '
        # into ' pad ' on a normal load (QA R2-019). collapse_whitespace is
        # the explicit shape operation for that.
        return text.strip(), None

    if transform == "normalize_unicode":
        cleaned = unicodedata.normalize("NFKC", _strip_format_controls(text))
        cleaned = re.sub(r"\s+", " ", cleaned).strip()
        return cleaned, None

    if transform == "uuid":
        parsed = _parse_uuid(text)
        if parsed is None:
            return None, f"Invalid UUID: {text!r}"
        return parsed, None

    if transform == "upper":
        # SQL UPPER does not trim — per-character casing only (D13).
        return sql_upper(raw_s), None

    if transform == "lower":
        # SQL LOWER does not trim — per-character casing only (D13).
        return sql_lower(raw_s), None

    if transform == "hash_pii":
        try:
            return _hash_pii(text), None
        except ValueError as exc:
            return None, str(exc)

    if transform == "mask_pii":
        # A JSON document is masked value by value, like a scalar column, not
        # only where a PII pattern matches inside its text (D355).
        return mask_pii_cell(raw, text), None

    semantic_transform_map = {
        "phone": SemanticType.PHONE,
        "email": SemanticType.EMAIL,
        "url": SemanticType.URL,
        "iban": SemanticType.IBAN,
        "currency": SemanticType.CURRENCY,
        "percentage": SemanticType.PERCENTAGE,
        "postal": SemanticType.POSTAL,
        "base64": SemanticType.BASE64,
    }
    if transform in semantic_transform_map:
        st = semantic_transform_map[transform]
        # Currency and percentage are numeric; convert to a fixed-point string so
        # destinations that serialize rows as JSON are safe. Other semantic types
        # stay string-safe.
        target_string = st not in {SemanticType.CURRENCY, SemanticType.PERCENTAGE}
        converted = normalize_value_for_target(text, st, "decimal" if not target_string else "string")
        if not target_string and not isinstance(converted, Decimal):
            # Fail-closed: never invent the raw text as a "usable" currency/percentage.
            return None, f"Invalid {transform}: {text!r}"
        if target_string:
            out = str(converted)
            # Explicit semantic transforms must fail-closed on garbage — never
            # silently "normalize" invalid email/url/iban/phone into the primary table.
            from services.semantic_types import (
                _EMAIL_RE,
                _IBAN_RE,
                _URL_RE,
                _digits_only,
            )

            if transform == "email" and not _EMAIL_RE.match(out):
                return None, f"Invalid email: {text!r}"
            if transform == "url" and not _URL_RE.match(out):
                return None, f"Invalid url: {text!r}"
            if transform == "iban":
                compact = out.upper().replace(" ", "")
                if not _IBAN_RE.match(compact):
                    return None, f"Invalid iban: {text!r}"
                return compact, None
            if transform == "phone":
                digits = _digits_only(out)
                # E.164-ish: at least 7 digits; refuse embedded letters.
                if len(digits.replace("+", "")) < 7 or digits.count("+") > 1:
                    return None, f"Invalid phone: {text!r}"
                if re.search(r"[A-Za-z]", out):
                    return None, f"Invalid phone: {text!r}"
                # ITU-T E.164: a country code (never 0) and at most 15 digits.
                if digits.startswith("+") and not re.fullmatch(r"\+[1-9]\d{6,14}", digits):
                    return None, f"Invalid phone: {text!r}"
                # Normalize, as the catalog says (D330): formatting is dropped
                # and a leading + (country code) is kept, so '+1 (555) 123-4567'
                # becomes the E.164 '+15551234567'. No region is assumed: a
                # number without one is written as its national digits.
                return digits, None
            if transform == "postal":
                compact = out.upper().replace(" ", "")
                # Accept national formats (US ZIP, CA, UK outward+inward) — refuse
                # empty / punctuation-only garbage that normalize would soft-pass.
                if not re.match(r"^[A-Z0-9]{3,12}$", compact):
                    return None, f"Invalid postal: {text!r}"
                return compact, None
            if transform == "base64":
                try:
                    import base64 as _b64

                    _b64.b64decode(out, validate=True)
                except Exception:
                    return None, (
                        f"Invalid base64: {text!r}. This transform decodes an "
                        "existing base64 or hex payload; it does not encode plain text."
                    )
                return out, None
            return out, None
        return str(converted) if isinstance(converted, Decimal) else converted, None

    if transform not in KNOWN_TRANSFORMS:
        return None, f"Unknown transform: {transform!r}"

    return text, None


def _blank_sample_cell(raw: Any) -> bool:
    if raw is None:
        return True
    return str(raw).strip() == ""


def _blank_is_nullable_absence(
    raw: Any,
    err: str | None,
    mapping: dict[str, Any],
    *,
    empty_cells_as_null: bool,
    dest_nullability: dict[str, bool] | None,
    database_extract: bool = False,
    source_type: str = "",
) -> bool:
    """Blank → SQL NULL on a nullable typed column.

    File blanks use ``empty_cells_as_null``. A database carrier that cannot
    store ``""`` is a flattened SQL NULL. A proven NOT NULL destination still
    fails. A text empty string stays stored.
    """
    from services.blank_cell_contract import blank_typed_cell_is_sql_null

    return blank_typed_cell_is_sql_null(
        raw,
        err,
        mapping,
        empty_cells_as_null=empty_cells_as_null,
        dest_nullability=dest_nullability,
        database_extract=database_extract,
        source_type=source_type,
    )


def dry_run_sample(
    *,
    headers: list[str],
    sample_rows: list[list[str]],
    mappings: list[dict],
    column_types: dict[str, str],
    sample_size: int = 100,
    max_errors_per_mapping: int = 5,
    empty_cells_as_null: bool = False,
    dest_nullability: dict[str, bool] | None = None,
    database_extract: bool = False,
    file_row_quarantine: bool = False,
    validation_mode: str | None = None,
) -> tuple[bool, list[str]]:
    """Apply write-path transforms to the sample window.

    Collects up to ``max_errors_per_mapping`` failures per column so sporadic
    bad values mid-sample cannot slip past Validate while early rows look clean.
    A file load (``file_row_quarantine``) turns a mixed column into one
    quarantine holdout: the bad rows are named and the rest of the file loads.
    An all-bad column stays a hard error. Database extracts stay fail-fast.
    """
    if not sample_rows:
        return False, ["No sample rows available for dry-run validation"]

    from services.mapping_constraints import write_mappings

    # A declared omission has no destination carrier, so there is no write-path
    # transform to dry-run. Probing it reported the omission itself as a cast
    # failure — the honest operator action was punished with a data error.
    mappings = write_mappings(mappings)

    # STRUCT flatten/explode rewrites the row matrix before the writer binds:
    # an explode mapping introduces ``<col>_elem``/``<col>_idx`` columns that do
    # not exist in the raw source headers, and the element values are what the
    # transform actually sees. Dry-run on the materialized sample or the elem
    # mapping is a false "Source column missing" and exploded children are
    # never validated (X-30).
    from services.json_intelligence import (
        materialize_struct_policies,
        struct_policies_from_mappings,
    )

    if struct_policies_from_mappings(mappings):
        headers, sample_rows = materialize_struct_policies(
            headers, sample_rows[:sample_size], mappings
        )
        sample_rows = sample_rows[:sample_size]

    dest_types = {
        str(m.get("target")): str(m.get("target_type"))
        for m in mappings
        if m.get("target") and m.get("target_type")
    }
    return _dry_run_sample_body(
        headers=headers,
        sample_rows=sample_rows,
        mappings=mappings,
        column_types=column_types,
        sample_size=sample_size,
        max_errors_per_mapping=max_errors_per_mapping,
        empty_cells_as_null=empty_cells_as_null,
        dest_nullability=dest_nullability,
        dest_types=dest_types,
        database_extract=database_extract,
        file_row_quarantine=file_row_quarantine,
        validation_mode=validation_mode,
    )


def _dry_run_sample_body(
    *,
    headers: list[str],
    sample_rows: list[list[str]],
    mappings: list[dict],
    column_types: dict[str, str],
    sample_size: int,
    max_errors_per_mapping: int,
    empty_cells_as_null: bool,
    dest_nullability: dict[str, bool] | None,
    dest_types: dict[str, str],
    database_extract: bool = False,
    file_row_quarantine: bool = False,
    validation_mode: str | None = None,
) -> tuple[bool, list[str]]:
    from services.column_case import header_index
    from services.transform_resolver import resolve_transform

    errors: list[str] = []

    for m in mappings:
        idx = header_index(headers, m["source"])
        if idx is None:
            errors.append(f"Source column missing: {m['source']}")
            continue
        # Resolve UI aliases (cast_number → decimal) before dry-run — never leave
        # Unknown transform: 'cast_number' as a false quarantine signal.
        transform = resolve_transform(m, column_types=column_types, dest_types=dest_types)
        column_values = [
            row[idx] if idx < len(row) else ""
            for row in sample_rows[:sample_size]
        ]
        column_token = bind_column_date_locale(
            column_values, str(m["source"]), transform=transform
        )
        bad: list[str] = []
        ok = 0
        try:
            for row in sample_rows[:sample_size]:
                raw = row[idx] if idx < len(row) else ""
                _, err = apply_transform(raw, transform)
                if _blank_is_nullable_absence(
                    raw,
                    err,
                    m,
                    empty_cells_as_null=empty_cells_as_null,
                    dest_nullability=dest_nullability,
                    database_extract=database_extract,
                    source_type=str(column_types.get(m["source"]) or ""),
                ):
                    err = None
                if err:
                    bad.append(err)
                else:
                    ok += 1
        finally:
            if column_token is not None:
                reset_active_date_locale(column_token)
        if not bad:
            continue
        # A file is a batch of records. One bad cell among cells that cast is
        # a quarantine holdout — position in the sample must not fail the load
        # (R4-D02). An all-bad column cannot represent the mapping, and a
        # database extract stays fail-fast, so both keep the hard error list.
        from services.validation_mode_contract import (
            CAST_SHARE_RULE,
            cast_share_holds_out,
            holdout_tally,
            mode_holdout_kind,
        )

        # The column's ONE verdict (share-bounded; strict holds nothing out).
        held, calendar = holdout_tally(
            validation_mode, bad, record_batch=bool(file_row_quarantine)
        )
        if mode_holdout_kind(
            validation_mode, failed=len(bad), held=held, cast_ok=ok,
            record_batch=bool(file_row_quarantine), calendar=calendar,
        ):
            errors.append(
                f"holdout {m['source']}→{m['target']}: "
                f"{len(bad)} sample row(s) will quarantine and the rest will load "
                f"({bad[0]})"
            )
            continue
        if held == len(bad) and ok > 0 and not cast_share_holds_out(len(bad), ok):
            errors.append(
                f"{m['source']}→{m['target']}: {len(bad)} of {len(bad) + ok} sampled "
                f"cells fail — {CAST_SHARE_RULE}"
            )
        shown = bad[:max_errors_per_mapping]
        for err in shown:
            errors.append(f"{m['source']}→{m['target']}: {err}")
        hidden = len(bad) - len(shown)
        if hidden:
            errors.append(
                f"{m['source']}→{m['target']}: "
                f"+{hidden} sample row(s) not fully reported "
                f"(stopped after {max_errors_per_mapping} errors)"
            )

    return len(errors) == 0, errors[:40]


def _width_overflow(value: Any, target_type: str, dest_db: str) -> str | None:
    if not target_type or value is None:
        return None
    from connectors.writer_quarantine_fit import varchar_overflow_reason
    from services.cdc_capability import _dialect_label

    label = f"{_dialect_label(dest_db)} VARCHAR" if dest_db else "VARCHAR"
    return varchar_overflow_reason(value, target_type, dialect_label=label)


def preview_quarantine_cells(
    *,
    headers: list[str],
    sample_rows: list[list[str]],
    mappings: list[dict],
    column_types: dict[str, str] | None = None,
    sample_size: int = 25,
    max_cells: int = 120,
    empty_cells_as_null: bool = False,
    dest_nullability: dict[str, bool] | None = None,
    database_extract: bool = False,
    dest_db: str = "",
) -> dict:
    """Cell-level preview: which sample values will quarantine / coerce before run.

    A mapping's ``target_type`` VARCHAR(n) is checked with the writer's own
    width rule, so a value Execute holds out is not previewed as OK.

    Operators use this so Validate feels trustworthy vs silent Airbyte/Fivetran loads.
    """
    column_types = column_types or {}
    cells: list[dict] = []
    quarantine_count = 0
    coerce_count = 0
    ok_count = 0

    from connectors.writer_common import fits_decimal, parse_decimal_precision_scale
    from services.column_case import header_index
    from services.mapping_constraints import write_mappings
    from services.transform_resolver import resolve_transform

    # Omitted columns are never written, so they have no cell to quarantine.
    mappings = write_mappings(mappings)
    for m in mappings:
        src = m.get("source") or ""
        tgt = m.get("target") or src
        idx = header_index(headers, src)
        if idx is None:
            continue
        transform = resolve_transform(m, column_types=column_types)
        dest_type = str(m.get("target_type") or "")
        decimal_carrier = parse_decimal_precision_scale(dest_type, dest_db=dest_db)
        column_values = [
            row[idx] if idx < len(row) else ""
            for row in sample_rows[:sample_size]
        ]
        column_token = bind_column_date_locale(
            column_values, src, transform=transform
        )
        try:
            for row_i, row in enumerate(sample_rows[:sample_size]):
                if len(cells) >= max_cells:
                    break
                raw = row[idx] if idx < len(row) else ""
                raw_s = "" if raw is None else str(raw)
                out, err = apply_transform(raw_s, transform)
                if _blank_is_nullable_absence(
                    raw,
                    err,
                    m,
                    empty_cells_as_null=empty_cells_as_null,
                    dest_nullability=dest_nullability,
                    database_extract=database_extract,
                    source_type=str((column_types or {}).get(src) or ""),
                ):
                    out, err = None, None
                if (
                    not err
                    and decimal_carrier
                    and out is not None
                    and str(out).strip() != ""
                    and not fits_decimal(
                        out, decimal_carrier[0], decimal_carrier[1], dest_db=dest_db
                    )
                ):
                    # The writer's own fit test (quarantine_unfit_decimals): a
                    # value past the column's scale is held out, never rounded.
                    err = (
                        f"decimal does not fit {dest_type} — the writer "
                        "quarantines it (never rounds/truncates on write)"
                    )
                if not err:
                    err = _width_overflow(
                        raw_s if out is None else out,
                        str(m.get("target_type") or m.get("dest_type") or ""),
                        dest_db,
                    )
                if err:
                    quarantine_count += 1
                    cells.append({
                        "row": row_i,
                        "source": src,
                        "target": tgt,
                        "raw": raw_s[:200],
                        "status": "quarantine",
                        "message": err,
                        "transform": transform,
                    })
                elif out is not None and str(out) != raw_s:
                    # Lossless datetime/date normalization (ISO Z ↔ same instant)
                    # is expected for CSV→SQL — do not flood Validate with coerce noise.
                    if transform in {"datetime", "date", "time"} and _is_lossless_temporal_normalize(
                        raw_s, str(out), transform
                    ):
                        ok_count += 1
                    else:
                        coerce_count += 1
                        ok_count += 1
                        cells.append({
                            "row": row_i,
                            "source": src,
                            "target": tgt,
                            "raw": raw_s[:200],
                            "coerced": str(out)[:200],
                            "status": "coerced",
                            "transform": transform,
                        })
                else:
                    ok_count += 1
        finally:
            if column_token is not None:
                reset_active_date_locale(column_token)
        if len(cells) >= max_cells:
            break

    # Prefer surfacing quarantine/coerced cells; drop pure-ok noise.
    interesting = [c for c in cells if c["status"] != "ok"]
    return {
        "quarantine_count": quarantine_count,
        "coerce_count": coerce_count,
        "ok_count": ok_count,
        "cells": interesting[:max_cells],
        "sample_rows_scanned": min(sample_size, len(sample_rows)),
    }
