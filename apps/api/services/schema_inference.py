"""Top-level schema intelligence engine for Datawrap.

Universal contract
------------------
Every connector path (Mongo, SQL, files, warehouses) must type columns through
this module before Map / preflight / CREATE TABLE. Rules are fail-safe:

1. **Values beat name guesses.** A typed logical type is emitted only when
   every non-empty sample parses as that type.
2. **Booleans are write-path tokens only** (true/false/t/f/1/0 — the same
   set ``transform_engine.CANONICAL_BOOLEAN_TOKENS`` binds). Informal
   yes/no/y/n/on/off stay VARCHAR: inventing BOOLEAN dest quarantines every
   informal row. Words like ``active`` / ``inactive`` / ``pending`` are
   **string enums**, never booleans.
3. **Name heuristics only disambiguate** (e.g. 0/1 on ``is_active`` → BOOLEAN;
   epoch digits on ``created_at`` → TIMESTAMP). Names never invent a type that
   samples contradict.
4. **Widen to VARCHAR/TEXT** on mixed or ambiguous columns — never invent a
   tight type that will fail dry-run on the next unseen value.

Public API: ``classify_value``, ``infer_type``, ``infer_column``,
``infer_columns_from_rows``.
"""

from __future__ import annotations

import json
import re
from collections import Counter
from contextlib import contextmanager
from datetime import datetime
from typing import Any

from services.decimal_observe import observe_source_numeric_samples
from services.type_lattice import join_logical_types
from services.transform_engine import (
    CANONICAL_BOOLEAN_TOKENS,
    NULL_SENTINELS,
    _active_date_locale,
    _parse_date,
    _parse_datetime,
    _parse_decimal,
    vector_component_carrier,
)
from services.value_serializer import (
    evidence_samples,
    is_null_evidence,
    is_reader_null_cell,
)

# Logical types emitted to mapping / preflight / DDL layers
LOGICAL_TYPES = frozenset({
    "INTEGER", "DECIMAL", "FLOAT", "BOOLEAN", "DATE", "TIMESTAMP", "TIMESTAMPTZ", "TIME",
    "VARCHAR", "TEXT", "UUID", "JSON", "ARRAY", "BINARY",
    "INTERVAL", "GEOGRAPHY", "VECTOR",
})

# Status / lifecycle vocabulary — never treat as boolean literals.
_STATUS_ENUM_TOKENS = frozenset({
    "active", "inactive", "enabled", "disabled", "pending", "invalidated",
    "approved", "rejected", "completed", "cancelled", "canceled", "draft",
    "published", "archived", "deleted", "suspended", "locked", "unlocked",
    "open", "closed", "new", "old", "success", "failure", "failed", "passed",
    "processing", "processed", "queued", "running", "stopped", "paused",
    "ok", "error", "warning", "info", "unknown", "n/a", "na", "none",
    "positive", "negative", "aye", "nope",
})


def _is_leading_zero_code_name(name: str) -> bool:
    """Zip, postal, account, routing, and SSN names stay text.

    A single ``0`` or an id sequence ``0..49`` is still an integer. This only
    matches the code-shaped names Excel coerces before the zero can be seen.
    """
    raw = (name or "").strip()
    if not raw or _is_boolean_field_name(raw):
        return False
    folded = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", raw).lower()
    return bool(
        re.search(
            r"(?:^|_)(zip_?code|postal_?code|post_?code|postcode|zip|postal|"
            r"account_?number|routing_?number|ssn)(?:_|$)",
            folded,
        )
    )


def _is_boolean_field_name(name: str) -> bool:
    """True only for flag-shaped names — not bare status/lifecycle words.

    Matches: is_active, has_flag, deviceVerified, email_verified, enabled, *_bool.
    Rejects: status, state, active, completed, approved (those are usually enums).
    """
    n = (name or "").strip()
    if not n:
        return False
    # camelCase / snake prefix flags
    if re.search(r"(?:^|_)(is|has|can|should|was|are|do|does|did)(?:[A-Z_]|_)", n):
        return True
    if re.search(r"(?:^|_)(?:is|has)_[a-z0-9]", n, re.I):
        return True
    # Explicit flag/bool suffix or enabled/disabled/verified/confirmed as the
    # whole name or trailing token (deviceVerified, email_verified).
    if re.search(r"(?:^|_|[a-z])(?:flag|bool|enabled|disabled|verified|confirmed)$", n, re.I):
        return True
    if re.fullmatch(r"(?:enabled|disabled|verified|confirmed|flag|bool)", n, re.I):
        return True
    return False


_UUID_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$",
    re.I,
)
_BASE64_RE = re.compile(r"^[A-Za-z0-9+/]+={0,2}$")
_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
_ENUM_TOKEN_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_\-./]{0,63}$")

# WKT geometry — identity payload; no invented SRID/cast.
_WKT_RE = re.compile(
    r"^\s*(?:SRID=\d+;)?\s*"
    r"(MULTI)?(POINT|LINESTRING|POLYGON|GEOMETRYCOLLECTION)\s*"
    r"(Z|M|ZM)?\s*\(",
    re.I,
)
_GEOJSON_TYPES = frozenset({
    "Point", "MultiPoint", "LineString", "MultiLineString",
    "Polygon", "MultiPolygon", "GeometryCollection", "Feature", "FeatureCollection",
})
# ISO-8601 durations (P1D, PT15M, P1Y2M3DT4H) — identity INTERVAL.
# Require at least one numeric component (reject bare "P" / "PT").
_ISO_INTERVAL_RE = re.compile(
    r"^P(?=\d|T\d)"
    r"(?:\d+Y)?(?:\d+M)?(?:\d+W)?(?:\d+D)?"
    r"(?:T(?:\d+H)?(?:\d+M)?(?:\d+(?:\.\d+)?S)?)?$",
    re.I,
)
_SQL_INTERVAL_RE = re.compile(
    r"^\d+\s+(?:year|years|month|months|day|days|hour|hours|minute|minutes|second|seconds)"
    r"(?:\s+\d+\s+(?:year|years|month|months|day|days|hour|hours|minute|minutes|second|seconds))*$",
    re.I,
)
_VECTOR_FIELD_RE = re.compile(
    r"(?:^|_)(?:embed(?:ding)?|vector|vec|latent|encoding)(?:$|_)",
    re.I,
)

# Minimum homogeneous float-array length to treat as VECTOR without a vector-ish name.
_VECTOR_MIN_DIM_DEFAULT = 8
# Absolute floor even with a vector-ish name (avoids [lat,lon] → VECTOR(2) by accident).
_VECTOR_MIN_DIM_NAMED = 3


def _is_base64(value: str) -> bool:
    s = value.strip()
    if len(s) < 12 or len(s) % 4 != 0:
        return False
    if not _BASE64_RE.match(s):
        return False
    if len(s) > 64 and len(set(s)) <= 3:
        return False
    if s.isalpha() and len(s) > 32:
        return False
    if all(c in "0123456789abcdefABCDEF" for c in s):
        return False
    return True


def _looks_like_binary_payload(value: str, *, field_name: str | None = None) -> bool:
    """Promote to BINARY only when the field name says the value is a payload.

    Letters, digits, and the base64 alphabet are ordinary text. A long note,
    a token, or a code that happens to decode is not a binary column, and
    decoding it into bytes is not a preserve. Short base64-looking tokens
    stay VARCHAR for the same reason.
    """
    if not _is_binary_field_name(field_name or ""):
        return False
    return _is_base64(value)


# Binary payloads only — not generic "data"/"key"/"token" (those are often IDs/JWTs).
_BINARY_FIELD_RE = re.compile(
    r"(?:^|_)(?:payload|binary|blob|bytea|bytes|b64|base64|image|audio|video|pdf|"
    r"attachment|thumbnail|avatar_bytes|file_bytes|raw_bytes)(?:_?\d*)?(?:$|_)",
    re.I,
)


def _is_binary_field_name(name: str) -> bool:
    return bool(_BINARY_FIELD_RE.search(name or ""))


_TIMESTAMP_FIELD_RE = re.compile(
    r"(?:^|_)(?:time|date|timestamp|datetime|epoch|unix|created|updated|modified|"
    r"logged|expires|occurred|scheduled|started|ended|birth)"
    r"\d*(?:$|_)"
    r"|(?:^|_)(?:created|updated|modified|logged|expires|occurred|started|ended)_(?:at|on)$"
    r"|_at$|_dt$",
    re.I,
)

_DATE_FIELD_RE = re.compile(
    r"(?:^|_)(?:date|day|dob|birth|yyyymmdd|txn_dt|pay_dt|trans_dt)(?:$|_)"
    r"|_date$|_dt$",
    re.I,
)


def _is_timestamp_field_name(name: str) -> bool:
    return bool(_TIMESTAMP_FIELD_RE.search(name or ""))


def _is_date_field_name(name: str) -> bool:
    return bool(_DATE_FIELD_RE.search(name or "")) or _is_timestamp_field_name(name)


def _valid_yyyymmdd(text: str) -> bool:
    if not re.fullmatch(r"\d{8}", text):
        return False
    try:
        dt = datetime.strptime(text, "%Y%m%d")
    except ValueError:
        return False
    return 1900 <= dt.year <= 2100


def _looks_like_string_enum(samples: list[str]) -> bool:
    """Low-cardinality symbolic tokens that are not strict booleans."""
    vals = [s.strip() for s in samples if s and str(s).strip()]
    if len(vals) < 1:
        return False
    distinct = {v.lower() for v in vals}
    if not distinct:
        return False
    if distinct <= CANONICAL_BOOLEAN_TOKENS:
        return False
    if len(distinct) > 32:
        return False
    if not all(_ENUM_TOKEN_RE.match(v) for v in vals):
        return False
    # Any status-vocabulary token, or >2 distinct labels → enum
    if distinct & _STATUS_ENUM_TOKENS:
        return True
    if len(distinct) >= 2 and all(not v.isdigit() for v in distinct):
        # Short alphabetic labels (pending/active/…)
        if all(len(v) <= 32 and v.replace("_", "").replace("-", "").isalpha() for v in distinct):
            return True
    return False


def _is_vector_field_name(name: str) -> bool:
    return bool(_VECTOR_FIELD_RE.search(name or ""))


def _parse_vector_array(value: str) -> list[float] | None:
    """Return float list when value is a homogeneous numeric JSON array; else None."""
    s = (value or "").strip()
    if not (s.startswith("[") and s.endswith("]")):
        return None
    try:
        from services.value_serializer import json_loads_exact

        parsed = json_loads_exact(s)
    except json.JSONDecodeError:
        return None
    if not isinstance(parsed, list) or len(parsed) < 2:
        return None
    out: list[float] = []
    for item in parsed:
        # JSON numbers only — string components are ARRAY / write-path, not
        # inferred VECTOR. bool ⊂ int must not invent a 1.0 dimension.
        if isinstance(item, bool) or not isinstance(item, (int, float)):
            return None
        bound = vector_component_carrier(item)
        if bound is None:
            return None
        out.append(bound)
    return out


def _looks_like_geojson(obj: Any) -> bool:
    if not isinstance(obj, dict):
        return False
    t = obj.get("type")
    if not isinstance(t, str) or t not in _GEOJSON_TYPES:
        return False
    if t in {"Feature", "FeatureCollection"}:
        return True
    return "coordinates" in obj or "geometries" in obj


def _looks_like_interval(value: str) -> bool:
    s = (value or "").strip()
    if not s:
        return False
    if _ISO_INTERVAL_RE.match(s) and s.upper() != "P":
        return True
    if _SQL_INTERVAL_RE.match(s):
        return True
    # Python timedelta wire from cell_to_string: "1 day, 0:00:01" / "0:00:01"
    if re.fullmatch(r"\d+:\d{2}:\d{2}(?:\.\d+)?", s):
        # Ambiguous with TIME — only treat as INTERVAL when hours can exceed 23
        # or when prefixed with day count elsewhere. Keep TIME for HH:MM:SS.
        parts = s.split(":")
        try:
            return int(parts[0]) > 23
        except ValueError:
            return False
    if " day" in s.lower() or " days" in s.lower():
        return True
    return False


def is_geography_wire(value: Any) -> bool:
    """True when a cell can travel as GEOGRAPHY/GEOMETRY without inventing a cast.

    Accepts WKT, EWKT (SRID=…;…), GeoJSON text/objects, and raw EWKB bytes.
    Rejects empty / clearly non-spatial strings so writers can quarantine fail-closed
    instead of letting the driver invent NULLs or abort mid-batch.
    """
    if is_reader_null_cell(value):
        return True
    if isinstance(value, (bytes, bytearray, memoryview)):
        return len(value) > 0
    if isinstance(value, dict):
        return _looks_like_geojson(value)
    text = str(value).strip()
    if not text:
        return False
    if _WKT_RE.match(text):
        return True
    if text[0] in "{[":
        try:
            import json

            parsed = json.loads(text)
        except Exception:
            return False
        return _looks_like_geojson(parsed)
    # Hex EWKB (PostGIS / MySQL common wire) — even-length hex, WKB byte order 0/1.
    if len(text) >= 10 and len(text) % 2 == 0 and re.fullmatch(r"[0-9a-fA-F]+", text):
        return text[:2].lower() in {"00", "01"}
    return False


def is_interval_wire(value: Any) -> bool:
    """True when a cell looks like an INTERVAL identity payload (ISO-8601 / SQL)."""
    if is_reader_null_cell(value):
        return True
    if isinstance(value, (int, float)):
        # Raw numeric seconds/days is ambiguous — refuse inventing INTERVAL.
        return False
    # datetime.timedelta travels as string via serializers; accept native too.
    try:
        from datetime import timedelta

        if isinstance(value, timedelta):
            return True
    except Exception:
        pass
    text = str(value).strip()
    if not text:
        return False
    return _looks_like_interval(text)


def is_zero_duration_interval_bind(value: Any) -> bool:
    """Dest-typed INTERVAL zero duration — not a global invent of INTERVAL.

    ``is_interval_wire`` refuses raw numeric / TIME-shaped ``00:00:00`` so a
    midnight TIME cell does not become INTERVAL. When the destination column
    is already INTERVAL, PG ``INTERVAL '0'`` / ``timedelta(0)`` serializes as
    ``0`` or ``00:00:00`` and must bind. Non-zero integers stay refused.
    """
    if is_reader_null_cell(value):
        return False
    if isinstance(value, bool):
        return False
    try:
        from datetime import timedelta

        if isinstance(value, timedelta):
            return value.total_seconds() == 0
    except Exception:
        pass
    if isinstance(value, (int, float)) and float(value) == 0:
        return True
    text = str(value).strip()
    if not text:
        return False
    folded = text.lower()
    if folded in {"0", "0.0", "+0", "-0", "pt0s", "p0d", "p0y", "p0dt0h0m0s"}:
        return True
    if folded in {"0 seconds", "0 second", "0 days", "0 day"}:
        return True
    return bool(re.fullmatch(r"[+-]?0+:0{2}:0{2}(?:\.0+)?", text))


def interval_wire_family(value: Any) -> str | None:
    """Return ``ym`` / ``ds`` when the wire payload is family-specific, else None.

    Used by write quarantine so YEAR-MONTH values never bind into DAY-SECOND DDL
    (and vice versa) — ANSI/Oracle/Snowflake family polarity.
    """
    if is_reader_null_cell(value):
        return None
    try:
        from datetime import timedelta

        if isinstance(value, timedelta):
            return "ds"
    except Exception:
        pass
    text = str(value).strip()
    if not text:
        return None
    upper = text.upper()
    # ISO-8601: P1Y2M (ym) vs P1DT2H / PT15M (ds). Mixed Y/M + T… is rare; prefer ds
    # when a time designator is present, else ym when only Y/M, else ds on D/W.
    if _ISO_INTERVAL_RE.match(text):
        has_ym = bool(re.search(r"\d+Y|\d+M", upper.split("T", 1)[0]))
        has_ds = "T" in upper or bool(re.search(r"\d+[DWS]", upper))
        if has_ym and not has_ds:
            return "ym"
        if has_ds and not has_ym:
            return "ds"
        if has_ym and has_ds:
            # Mixed calendar+time — not a pure YM bind target.
            return "ds"
        return None
    if re.search(r"\b(?:year|years|month|months)\b", text, re.I) and not re.search(
        r"\b(?:day|days|hour|hours|minute|minutes|second|seconds)\b", text, re.I
    ):
        return "ym"
    if re.search(
        r"\b(?:day|days|hour|hours|minute|minutes|second|seconds)\b", text, re.I
    ):
        return "ds"
    # Oracle / SQL literal shapes: '1-2' (YM) vs '1 02:03:04' (DS).
    if re.fullmatch(r"[+-]?\d+-\d{1,2}", text):
        return "ym"
    if re.fullmatch(r"[+-]?\d+\s+\d{1,2}:\d{2}:\d{2}(?:\.\d+)?", text):
        return "ds"
    if _looks_like_interval(text):
        return None
    return None


def geography_wire_srid(value: Any) -> int | None:
    """Extract SRID from EWKT (``SRID=4326;POINT(...)``) when present."""
    if is_reader_null_cell(value) or isinstance(
        value, (bytes, bytearray, memoryview, dict)
    ):
        return None
    text = str(value).strip()
    m = re.match(r"^\s*SRID\s*=\s*(\d+)\s*;", text, re.I)
    if m:
        return int(m.group(1))
    return None


def _classify_jsonish(value: str, *, field_name: str | None = None) -> str | None:
    """Classify JSON / array / GeoJSON / VECTOR candidates. None → not JSON-shaped."""
    s = value.strip()
    if not ((s.startswith("{") and s.endswith("}")) or (s.startswith("[") and s.endswith("]"))):
        return None
    try:
        from services.value_serializer import json_loads_exact

        parsed = json_loads_exact(s)
    except json.JSONDecodeError:
        return None

    if isinstance(parsed, dict):
        if _looks_like_geojson(parsed):
            return "GEOGRAPHY"
        return "JSON"

    if isinstance(parsed, list):
        vec = _parse_vector_array(s)
        if vec is not None:
            min_dim = _VECTOR_MIN_DIM_NAMED if _is_vector_field_name(field_name or "") else _VECTOR_MIN_DIM_DEFAULT
            if len(vec) >= min_dim:
                # Provisional — infer_column promotes to VECTOR(n) when dims agree.
                return "VECTOR"
        return "ARRAY"
    return "JSON"


def _has_explicit_timezone_suffix(value: str) -> bool:
    return bool(
        re.search(r"(Z|[+-]\d{2}:?\d{2})$", value, re.I)
        or re.search(r"\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?[+-]\d{2}$", value)
    )


def _refuses_numeric_inference(text: str) -> bool:
    """True when a token must stay text instead of INTEGER/DECIMAL.

    Leading ``+``, internal whitespace, parentheses, and currency markers are
    identity data (phone, money text). Stripping them and inferring a number
    drops the marker and then fails or corrupts the column.
    """
    if any(ch.isspace() for ch in text):
        return True
    if text[:1] in "+(":
        return True
    if "%" in text:
        return True
    from services.transform_engine import _CURRENCY_RE

    return _CURRENCY_RE.search(text) is not None


def _invalid_calendar_family(text: str) -> str:
    """``DATE`` / ``TIMESTAMP`` / ``TIMESTAMPTZ`` for a day or clock overflow, else ``""``.

    Only an ISO value whose month is real and whose day runs past that month's
    length (``2024-02-30``, ``2025-04-31``: day <= 31), or whose date is real and
    clock is not (``2024-02-10 25:61:00``), re-votes. Month 00 or over 12, day 00
    or over 31 and year 0000 are not a date with an impossible day — they are
    another layout (a YYYY-DD-MM file) or not a date at all, and voting DATE for
    them would load swapped rows silently wrong. ``classify_value`` keeps all of
    these text; only the file inference (``infer_column(...,
    invalid_calendar_votes=True)``) counts the vote. A zone suffix keeps a
    zoned stamp zoned.
    """
    import calendar

    from connectors.sql_temporal import _CLOCK_RE, _ISO_CIVIL_RE, invalid_calendar_reason

    if _CLOCK_RE.match(text) is not None or not invalid_calendar_reason(text):
        return ""
    m = _ISO_CIVIL_RE.match(text)
    if m is None:
        return ""
    year, month, day = int(m.group("y")), int(m.group("m")), int(m.group("d"))
    if year == 0 or not 1 <= month <= 12 or not 1 <= day <= 31:
        return ""
    day_overflow = day > calendar.monthrange(year, month)[1]
    if not day_overflow and not m.group("clock"):
        return ""
    if not m.group("clock"):
        return "DATE"
    return "TIMESTAMPTZ" if _has_explicit_timezone_suffix(text) or text.upper().endswith("UTC") else "TIMESTAMP"


_TEMPORAL_VOTES = ("DATE", "TIMESTAMP", "TIMESTAMPTZ")


def _count_invalid_calendar_votes(
    counts: "Counter[str]", non_empty: list[str], notes: list[str]
) -> None:
    """Re-vote a minority of impossible days in a real date column (QA browser 3).

    One ``2024-02-30`` among real dates inside a file's plan sample demoted the
    whole column to text, and the plan then refused it as VARCHAR -> DATE; the
    same cell beyond the sample is held out alone by the write path. Here such
    a cell votes for its temporal family only when every other non-blank
    sample is a real date/time, at least one is, and the impossible ones stay
    below ``INVALID_CALENDAR_MAX_SHARE`` of the samples. The cell itself is
    still refused and quarantined at write.
    """
    from connectors.sql_temporal import INVALID_CALENDAR_MAX_SHARE

    bad = [f for f in (_invalid_calendar_family(v.strip()) for v in non_empty) if f]
    real = sum(counts.get(t, 0) for t in _TEMPORAL_VOTES)
    # Explicit: every other sample is a real date/time (the non-text votes are
    # temporal only) and the text votes are exactly these overflows.
    if not bad or real == 0 or counts.get("VARCHAR", 0) != len(bad):
        return
    if not (set(counts) - {"VARCHAR"}) <= set(_TEMPORAL_VOTES):
        return
    if len(bad) >= INVALID_CALENDAR_MAX_SHARE * (len(bad) + real):
        return
    counts["VARCHAR"] -= len(bad)
    if counts["VARCHAR"] <= 0:
        del counts["VARCHAR"]
    for family in bad:
        counts[family] += 1
    notes.append(
        f"{len(bad)} sample value(s) name no real calendar day — counted as "
        "dates; each is held out at write with its reason"
    )


# One stray in a handful of rows is not evidence the column is numeric.
# 20 numbers and a share under ``INVALID_CALENDAR_MAX_SHARE`` (one in five).
MIN_STRAY_NUMERIC_SAMPLES = 20

# A decimal column keeps these as values (DATA-8). They are not quarantined.
_NONFINITE_STRAYS = frozenset({"nan", "infinity", "+infinity", "-infinity"})


def describe_numeric_strays(strays: list[str], total: int, *, kind: str) -> str:
    """What the plan tells the operator about values that are not ``kind``.

    ``NOTANUMBER``, ``N/A``, ``NULL`` and ``-`` are held out at write. ``nan``
    is written as NaN, which is what a decimal cast already does.
    """
    nonfinite = [v for v in strays if str(v).strip().lower() in _NONFINITE_STRAYS]
    held = [v for v in strays if str(v).strip().lower() not in _NONFINITE_STRAYS]
    parts: list[str] = []
    if held:
        shown = ", ".join(repr(v) for v in list(dict.fromkeys(held))[:3])
        parts.append(
            f"{len(held)} of {total} sampled values ({shown}) are not {kind}; "
            "those rows will be quarantined"
        )
    if nonfinite:
        shown = ", ".join(repr(v) for v in list(dict.fromkeys(nonfinite))[:3])
        parts.append(
            f"{len(nonfinite)} of {total} sampled values ({shown}) are not finite; "
            "those cells are written as NaN"
        )
    return "; ".join(parts)


def _leading_zero_candidate(text: str) -> bool:
    """True when the first character can still be a leading-zero identifier.

    A normal digit, letter, or decimal mark is not. Callers on the bind and
    transform hot path use this before any import or parse (D467).
    """
    if not text:
        return False
    return text[0] in "0+-" or text[0].isspace()


def leading_zero_identifier(text: str) -> bool:
    """``007``, ``+007``, ``-007``, ``00`` and ``0042`` are identifiers.

    ``0``, ``-0``, ``0.5``, ``00.5``, ``0,5``, ``0,07`` and ``0e5`` are numbers.
    A numeric column stores 7 for ``007``. Flag only when, after trim and an
    optional sign, the first character is ``0`` and the next is another digit.
    A comma or dot in that second place is a fraction (``0,5`` / ``0.5``).
    An exponent (``e`` / ``E``) is a number. A decimal token is an identifier
    only when the digits before the separator are a run of 2 or more that
    starts with ``0`` and contains a non-zero digit (``007.5``, ``01,5``).
    Storing those would drop the padding (``01,5`` → 1.5). A run of only
    zeros (``00.5``, ``00,5``) is the number zero.
    """
    if not isinstance(text, str):
        text = str(text or "")
    if not _leading_zero_candidate(text):
        return False
    token = text.strip()
    if not token or "e" in token or "E" in token:
        return False
    i = 1 if token[0] in "+-" else 0
    if i >= len(token) or token[i] != "0":
        return False
    if i + 1 >= len(token):
        return False
    nxt = token[i + 1]
    if nxt in ",.":
        return False
    if not nxt.isdigit():
        return False
    body = token[i:]
    if body.isdigit():
        return True
    sep_at = -1
    for pos, ch in enumerate(body):
        if ch in ",.":
            sep_at = pos
            break
        if not ch.isdigit():
            return False
    if sep_at < 2:
        return False
    head = body[:sep_at]
    frac = body[sep_at + 1 :]
    if not frac.isdigit() or not any(ch != "0" for ch in head):
        return False
    return True


def population_is_numbers_and_leading_zero_codes(values: Any) -> bool:
    """True when every value is a number or a leading-zero code, and both occur.

    ``007`` beside plain integers is a row quarantine into a numeric column,
    not a VARCHAR→BIGINT collapse of the whole column (D467). A word, a date,
    or an empty population is not this case.
    """
    saw_code = False
    saw_number = False
    for raw in values or []:
        text = str(raw or "").strip()
        if not text:
            continue
        if leading_zero_identifier(text):
            saw_code = True
            continue
        body = text[1:] if text[0] in "+-" else text
        if "e" in body or "E" in body:
            body = body.replace("e", "").replace("E", "").replace("+", "").replace("-", "")
        if (
            not body
            or not any(ch.isdigit() for ch in body)
            or not all(ch.isdigit() or ch in ",." for ch in body)
        ):
            return False
        saw_number = True
    return saw_code and saw_number


def profile_samples_keeping_identifier(values: Any, limit: int = 8) -> list:
    """The profile head, plus one leading-zero code if it sits past that head.

    Fidelity was judged on the first eight cells. ``007`` on a later preview
    row typed the column text and then disappeared from the sample, so
    VARCHAR→BIGINT stayed a blocking collapse (D467).
    """
    vals = list(values or [])
    head = vals[:limit]
    for extra in vals[limit:]:
        if leading_zero_identifier(str(extra or "")):
            return head + [extra]
    return head


def leading_zero_numeric_bind_error(raw: Any, mapping: Any) -> str | None:
    """Refuse a leading-zero code bound for a numeric column.

    An explicit CAST_AND_CONTINUE integer cast is the operator asking for the
    number (``001`` → ``1``). MySQL ``YEAR`` ``00`` is the year 2000. Every
    other numeric bind keeps the code out so it is not stored as 7 (D467).
    """
    if not isinstance(raw, str) or not isinstance(mapping, dict):
        return None
    if not _leading_zero_candidate(raw) or not leading_zero_identifier(raw):
        return None
    contract = mapping.get("risk_contract") or mapping.get("riskContract") or {}
    if isinstance(contract, dict):
        policy = str(contract.get("execution_policy") or "").upper()
        cast = str(contract.get("transform") or mapping.get("transform") or "").lower()
        if policy == "CAST_AND_CONTINUE" and cast in {
            "integer", "decimal", "cast_integer", "to_int", "cast_decimal",
        }:
            return None
    target = str(mapping.get("target_type") or "")
    if "YEAR" in target.upper():
        return None
    from services.decision_kernel import normalize_logical_type

    logical = normalize_logical_type(target)
    if logical not in {"integer", "decimal"}:
        return None
    kind = "integer" if logical == "integer" else "decimal"
    return (
        f"Invalid {kind}: {raw.strip()!r} keeps a leading zero; "
        f"a {kind} column would drop it"
    )


def _count_stray_numeric_votes(
    counts: "Counter[str]", non_empty: list[str], notes: list[str], field_name: str | None
) -> list[str]:
    """Keep a file column numeric when a few stray words sit among numbers (D319).

    29 integers and one ``NOTANUMBER`` stay a number, and that row is
    quarantined at write. The numbers must be at least
    ``MIN_STRAY_NUMERIC_SAMPLES`` and the strays must stay under
    ``INVALID_CALENDAR_MAX_SHARE``. A leading-zero identifier (``007``) is not
    a stray word: any one of them keeps the whole column text, because an
    integer column would drop the zero. Returns the numeric samples.
    """
    from connectors.sql_temporal import INVALID_CALENDAR_MAX_SHARE

    if any(leading_zero_identifier(v) for v in non_empty):
        notes.append(
            "a leading zero is part of the value — the column stays text"
        )
        return non_empty
    numeric = counts.get("INTEGER", 0) + counts.get("DECIMAL", 0)
    stray = counts.get("VARCHAR", 0)
    if not numeric or not stray or not set(counts) <= {"INTEGER", "DECIMAL", "VARCHAR"}:
        return non_empty
    if numeric < MIN_STRAY_NUMERIC_SAMPLES:
        return non_empty
    if stray >= INVALID_CALENDAR_MAX_SHARE * (numeric + stray):
        return non_empty
    del counts["VARCHAR"]
    kept = [v for v in non_empty if _classify_value(v, field_name=field_name) != "VARCHAR"]
    examples = [v for v in non_empty if _classify_value(v, field_name=field_name) == "VARCHAR"]
    kind = "integers" if "DECIMAL" not in counts else "numbers"
    note = describe_numeric_strays(examples, numeric + stray, kind=kind)
    if note:
        notes.append(note)
    return kept


def classify_value(value: str, *, field_name: str | None = None) -> str:
    s = value.strip()
    if not s or s.lower() in NULL_SENTINELS:
        return "VARCHAR"

    # Status vocabulary is always text — never boolean/date.
    if s.lower() in _STATUS_ENUM_TOKENS:
        return "VARCHAR"

    # Specialty identity types — detect before generic JSON / string widen.
    if _WKT_RE.match(s):
        return "GEOGRAPHY"
    if _looks_like_interval(s):
        return "INTERVAL"

    jsonish = _classify_jsonish(s, field_name=field_name)
    if jsonish:
        return jsonish

    if _UUID_RE.match(s):
        return "UUID"

    if _looks_like_binary_payload(s, field_name=field_name):
        return "BINARY"

    low = s.strip().lower()
    if low in CANONICAL_BOOLEAN_TOKENS:
        # Defer 0/1 disambiguation to infer_type (field name known).
        if low in {"0", "1"}:
            return "INTEGER"
        return "BOOLEAN"

    # YYYYMMDD only when calendar-valid and field looks temporal (avoids SKUs/zips).
    if re.fullmatch(r"\d{8}", s):
        if _valid_yyyymmdd(s) and (field_name is None or _is_date_field_name(field_name) or "yyyymmdd" in (field_name or "").lower()):
            return "DATE"
        # Without a date-ish name, keep as integer/string later
        if _valid_yyyymmdd(s) and field_name is None:
            return "DATE"

    # Honor the active transfer date_locale (DMY/MDY/Auto) so inference matches
    # the parser that will be used at write time. Without this, ambiguous dates
    # like 5/8/1967 are classified as VARCHAR even when the locale is resolved.
    active_locale = _active_date_locale()
    if _parse_date(s, date_locale=active_locale) is not None and not re.fullmatch(r"\d{8}", s):
        return "DATE"

    if _parse_datetime(s, date_locale=active_locale) is not None:
        # Preserve TZ awareness when the sample carries Z / offset — never invent SRID/cast.
        # pgoutput and some CSV exports use a hours-only offset (``+00``, ``+05``).
        # Requiring four digits classified those instants as text, and the plan
        # then blocked the real timestamptz column as a conversion to TEXT.
        if _has_explicit_timezone_suffix(s):
            return "TIMESTAMPTZ"
        # Excel stores a date-only cell as midnight and serializes it with
        # T00:00:00. That is a DATE. A SQL timestamp that happens to be
        # midnight uses a space (``2026-10-01 00:00:00``). Treating that as
        # DATE dropped the time and then blocked a later non-midnight row
        # as lossy (QA R2-018). Only the Excel ``T`` form is a date.
        if re.search(r"T00:00:00(?:\.0+)?$", s):
            return "DATE"
        return "TIMESTAMP"

    for fmt in ("%H:%M:%S", "%H:%M:%S.%f", "%H:%M:%S%z"):
        try:
            datetime.strptime(s.replace("Z", "+0000"), fmt.replace("Z", "+0000"))
            return "TIME"
        except ValueError:
            continue

    # '45%' is a percentage token. Stripping the marker and inferring INTEGER
    # then blocks the same value as a lossy cast (QA R2-017). Keep the text.
    if s.rstrip().endswith("%"):
        return "VARCHAR"

    # Phone numbers, accounting parentheses, and currency are not integers.
    # ``+1 555 010 0001`` and ``(555) 123-4567`` used to survive marker
    # stripping and land as BIGINT, which then failed the whole job (R4-D01).
    # A plain ``42`` (outer whitespace already removed) stays numeric. Long
    # prose still falls through to TEXT — whitespace only blocks the numeric
    # carrier, it does not shorten a narrative.
    if not _refuses_numeric_inference(s):
        decimal_parsed = _parse_decimal(s)
    else:
        decimal_parsed = None
    if decimal_parsed is not None:
        # "0", "0.5", "0,5" and "00.5" are numbers. "007" and "0042" are codes:
        # a numeric carrier drops the zero (D319 / D467).
        if leading_zero_identifier(s):
            return "VARCHAR"
        if "." in decimal_parsed or "e" in s.lower():
            return "DECIMAL"
        try:
            iv = int(decimal_parsed)
        except (ValueError, TypeError):
            return "VARCHAR"
        if iv > 2**63 - 1 or iv < -(2**63):
            return "VARCHAR"
        return "INTEGER"

    if len(s) > 255:
        return "TEXT"
    if _EMAIL_RE.match(s):
        return "VARCHAR"
    return "VARCHAR"


_classify_value = classify_value


@contextmanager
def _column_date_locale(samples: list[str]):
    """Resolve one date ordering for the whole column before classifying cells.

    ``12/31/2024`` is unambiguously MDY, but ``5/8/1967`` beside it is not, and a
    cell judged on its own becomes VARCHAR. One such cell made the column mixed,
    so a date column landed as text even though the write path went on to parse
    every value as MDY correctly — the type and the values disagreed.

    Reading the ordering from the column and classifying under it is what a
    reader does with a CSV: the unambiguous rows settle the ambiguous ones. An
    explicit transfer locale still wins, and a column with no unambiguous member
    resolves to nothing and stays text rather than guessing an ordering.
    """
    from services.transform_engine import (
        _active_date_locale,
        infer_date_locale,
        reset_active_date_locale,
        set_active_date_locale,
    )

    token = None
    if not _active_date_locale():
        resolved = infer_date_locale(samples)
        if resolved:
            token = set_active_date_locale(resolved)
    try:
        yield
    finally:
        if token is not None:
            reset_active_date_locale(token)


def infer_type(
    samples: list[str], *, threshold: float = 0.85, field_name: str | None = None
) -> str:
    """Infer a single logical type for a column from sample values."""
    return str(infer_column(samples, field_name=field_name)["logical_type"])


def infer_schema_map(
    samples_by_field: dict[str, list[str]],
    *,
    invalid_calendar_votes: bool = False,
) -> tuple[dict[str, str], dict[str, dict[str, Any]]]:
    """Canonical choke point: field → logical type + full intelligence records.

    All introspect paths (Mongo, SQL sample refine, files) should call this
    instead of ad-hoc ``infer_type`` loops so semantic_role / notes stay attached.
    ``invalid_calendar_votes`` only from a file's own rows (see infer_column).
    """
    schema: dict[str, str] = {}
    intel: dict[str, dict[str, Any]] = {}
    token = _settled_number_locale(samples_by_field)
    try:
        for field, samples in samples_by_field.items():
            rec = infer_column(samples, field_name=field, invalid_calendar_votes=invalid_calendar_votes)
            schema[field] = str(rec["logical_type"])
            intel[field] = rec
    finally:
        if token is not None:
            from services.transform_engine import reset_active_number_locale

            reset_active_number_locale(token)
    return schema, intel


def _settled_number_locale(samples_by_field: dict[str, list[str]]) -> Any:
    """Infer under the grouping contract the transfer itself will read under.

    Auto refuses ``10.129`` as US-decimal-vs-EU-grouping ambiguous, so the
    column inferred VARCHAR while preflight and the writer read it as US and
    landed a DECIMAL — Map then billed the difference as a VARCHAR→DECIMAL
    fidelity collapse and the route dead-ended.
    """
    from services.transform_engine import pin_settled_number_locale

    if not samples_by_field:
        return None
    columns = list(samples_by_field)
    width = max((len(v) for v in samples_by_field.values()), default=0)
    rows = [
        {c: (samples_by_field[c][i] if i < len(samples_by_field[c]) else None)
         for c in columns}
        for i in range(width)
    ]
    return pin_settled_number_locale(rows, columns)


def _samples_fit_declared_numeric(samples: list[str], logical_type: str) -> bool | None:
    """Do the samples fit a declared exact-numeric carrier?

    ``None`` when the declared type is not an exact numeric one with a known
    width, so the caller falls back to inference. Otherwise the verdict is
    arithmetic: every sample must parse and fit the declared precision/scale,
    with no rounding invented (a value needing more scale than the column keeps
    does not fit — the write path refuses to quantize silently).
    """
    from decimal import Decimal, InvalidOperation

    from services.numeric_fit import integer_storage_bounds
    from services.transform_engine import apply_transform, numeric_text_without_markers
    from services.type_system import (
        normalize_logical_type,
        parse_numeric_precision_scale,
    )

    logical = normalize_logical_type(logical_type)
    if logical not in {"integer", "decimal"}:
        return None
    precision, scale = parse_numeric_precision_scale(logical_type)
    bounds = integer_storage_bounds(logical_type) if logical == "integer" else None
    if precision is None and bounds is None:
        if logical != "decimal":
            # Unqualified INTEGER: the physical width is engine-dependent, so
            # only the destination-resolved carrier can answer.
            return None
        # Unqualified DECIMAL asks one question — are these numbers? — and
        # arithmetic answers it. Deferring to ``infer_type`` said "no" for long
        # digit runs, which is how a value the destination stores exactly ended
        # up diverted into a text column.
        precision, scale = None, None
    for raw in samples[:200]:
        text = str(raw).strip()
        if not text:
            continue
        # A leading zero is judged on the number itself, after the markers a
        # numeric read removes (percent sign, currency, accounting negative).
        # Judging the raw text called "0%" a zip code and diverted a percentage
        # column into TEXT, where the writer then stored "12.5%" verbatim.
        marked = numeric_text_without_markers(text) or text
        digits_only = marked[1:] if marked[:1] in "+-" else marked
        if len(digits_only) > 1 and digits_only[:1] == "0" and digits_only[1:2] != ".":
            # A leading zero is data (zip codes, account numbers) and no numeric
            # carrier keeps it — this is a text column, whatever it parses as.
            return False
        # The carrier decision judges the number under the marker. The write
        # path still refuses a bare decimal/integer transform on "$" or "%",
        # so a currency cell is not silently stored; it is only kept off a
        # text twin when the destination column is already numeric.
        probe = marked if marked else text
        coerced, err = apply_transform(probe, "decimal")
        if err:
            return False
        try:
            value = Decimal(str(coerced))
        except (InvalidOperation, ValueError, ArithmeticError):
            return False
        if not value.is_finite():
            return False
        if bounds is not None:
            if value != value.to_integral_value():
                return False
            if not (bounds[0] <= int(value) <= bounds[1]):
                return False
            continue
        if precision is None:
            # Width unknown — the value being a finite number is the verdict.
            continue
        exponent = value.as_tuple().exponent
        used_scale = -int(exponent) if isinstance(exponent, int) and exponent < 0 else 0
        declared_scale = int(scale or 0)
        if used_scale > declared_scale:
            return False
        digits = len(value.as_tuple().digits)
        integral_digits = max(digits - used_scale, 1)
        if integral_digits > int(precision or 0) - declared_scale:
            return False
    return True


def samples_fit_logical_type(samples: list[str], logical_type: str, *, field_name: str | None = None) -> bool:
    """True when every non-empty sample coerces cleanly to ``logical_type``."""
    from services.transform_engine import apply_transform, infer_transform_for_mapping

    non_empty = evidence_samples(samples)
    if not non_empty:
        return True
    lt = (logical_type or "VARCHAR").upper()
    if lt in {"VARCHAR", "TEXT", "STRING", "CHAR"}:
        return True
    # A declared numeric carrier is answered by arithmetic, not by inference.
    # ``infer_type`` keeps long digit runs as VARCHAR so account numbers and zip
    # codes are not turned into integers; taking that as "does not fit
    # DECIMAL(38,0)" made Map invent a shadow ``wide_num_text`` column beside a
    # destination DECIMAL(38,0) that plainly holds the value — and the real
    # column stayed NULL for every row.
    numeric_verdict = _samples_fit_declared_numeric(non_empty, lt)
    if numeric_verdict is not None:
        return numeric_verdict
    # Re-infer; if engine widens away from proposed type, samples do not fit.
    inferred = infer_type(non_empty, field_name=field_name)
    if inferred in {"VARCHAR", "TEXT"} and lt not in {"VARCHAR", "TEXT", "STRING"}:
        return False
    transform = infer_transform_for_mapping(
        field_name or "col",
        field_name or "col",
        inferred,
        lt,
    )
    typed = {"boolean", "integer", "decimal", "date", "datetime", "time", "uuid", "json", "binary"}
    if transform not in typed and lt in {"BOOLEAN", "INTEGER", "DECIMAL", "DATE", "TIMESTAMP", "TIME", "UUID", "JSON", "BINARY"}:
        # Explicit typed DDL with only trim — verify via apply_transform alias
        engine_t = {
            "BOOLEAN": "boolean",
            "INTEGER": "integer",
            "DECIMAL": "decimal",
            "DATE": "date",
            "TIMESTAMP": "datetime",
            "TIME": "time",
            "UUID": "uuid",
            "JSON": "json",
            "BINARY": "binary",
        }.get(lt)
        if not engine_t:
            return True
        transform = engine_t
    if transform not in typed:
        return True
    for raw in non_empty[:200]:
        _val, err = apply_transform(raw, transform)
        if err:
            return False
    return True


def safe_ddl_logical_type(
    proposed: str,
    samples: list[str] | None,
    *,
    field_name: str | None = None,
    source_type: str | None = None,
    honor_explicit: bool = False,
) -> str:
    """For new-table DDL: never emit a tight type samples cannot all coerce to.

    Destination-native DDL (e.g. Postgres ``TIMESTAMPTZ``, Snowflake ``TIMESTAMP_TZ``)
    is canonicalized to a logical type first. Without that, identity mappings that
    already projected ``ddl_type(dest, TIMESTAMP)`` were treated as unknown and
    wrongly widened to VARCHAR — CREATE TABLE then stored ISO strings as TEXT.

    When ``honor_explicit`` is True (operator / Map set ``target_type``), preserve
    the **physical stamp** unchanged (``TIMESTAMP_LTZ``, ``CHAR(36)``, ``INET``,
    ``BOOLEAN``, …). Migration Assurance: Map≡CREATE — never rewrite approved
    DDL from sample inference. Values that do not coerce quarantine on write;
    they must not mutate the approved schema.
    """
    from services.type_system import (
        LOGICAL_DECIMAL,
        ddl_carrier_type,
        normalize_logical_type,
        parse_numeric_precision_scale,
        parse_vector_dimension,
    )

    original = (proposed or source_type or "VARCHAR").strip() or "VARCHAR"
    proposed_u = original.upper()
    if proposed_u in {"STRING", "CHAR", "CHARACTER", "CHARACTER VARYING"}:
        proposed_u = "VARCHAR"
    # Preserve DECIMAL(p,s) / VECTOR(n) / FLOAT carriers before class-level collapse.
    carrier_src = ddl_carrier_type(proposed or source_type or "VARCHAR")
    if normalize_logical_type(carrier_src) == LOGICAL_DECIMAL:
        precision, _scale = parse_numeric_precision_scale(carrier_src)
        # Declared DECIMAL(p,s) is the carrier. A sample that does not fit
        # quarantines on write — it must not rewrite the column as text.
        if precision is not None:
            return carrier_src
    if normalize_logical_type(carrier_src) == "vector":
        dim = parse_vector_dimension(carrier_src)
        # Keep declared width even when samples are opaque float arrays as text.
        if dim is not None:
            return carrier_src
    # Float carriers: never collapse REAL / DOUBLE PRECISION / HALF → bare FLOAT
    # before honor_explicit — that destroys Map create-new stamps (writer then
    # invents DOUBLE PRECISION from FLOAT). Soften only when not honoring stamp.
    if normalize_logical_type(carrier_src) == "float" and not honor_explicit:
        if not samples or samples_fit_logical_type(samples, "FLOAT", field_name=field_name):
            return "FLOAT"

    # Explicit Map / operator target_type: Map≡CREATE. Never infer_type-replace.
    if honor_explicit:
        return original

    # Map dest-native / alias DDL → canonical logical vocabulary used by writers.
    _NORM_TO_LOGICAL = {
        "integer": "INTEGER",
        "decimal": "DECIMAL",
        "float": "FLOAT",
        "boolean": "BOOLEAN",
        "date": "DATE",
        "datetime": "TIMESTAMP",
        "time": "TIME",
        "string": "VARCHAR",
        "text": "TEXT",
        "uuid": "UUID",
        "json": "JSON",
        "array": "ARRAY",
        "binary": "BINARY",
        "interval": "INTERVAL",
        "geography": "GEOGRAPHY",
        "vector": "VECTOR",
        "timestamptz": "TIMESTAMPTZ",
    }

    canonical = _NORM_TO_LOGICAL.get(normalize_logical_type(proposed_u))
    if canonical:
        proposed_u = canonical
    if not samples:
        # Prefer source type when no samples; still avoid BOOLEAN without evidence.
        if proposed_u == "BOOLEAN" and source_type and str(source_type).upper() in {"VARCHAR", "TEXT", "STRING"}:
            return "VARCHAR"
        return proposed_u if proposed_u in LOGICAL_TYPES else "VARCHAR"
    # Loose text proposals: upgrade when every sample coerces to a tighter type.
    # Without this, CREATE TABLE stays VARCHAR and writers skip type transforms
    # (e.g. "true"/"false"/"1" never become BOOLEAN).
    if proposed_u in {"VARCHAR", "TEXT", "STRING", "CHAR"}:
        inferred = infer_type(samples, field_name=field_name)
        if inferred not in {"VARCHAR", "TEXT"} and samples_fit_logical_type(
            samples, inferred, field_name=field_name
        ):
            return inferred if inferred in LOGICAL_TYPES else "VARCHAR"
    if samples_fit_logical_type(samples, proposed_u, field_name=field_name):
        return proposed_u if proposed_u in LOGICAL_TYPES else "VARCHAR"
    # Widen using fresh inference (string enums → VARCHAR, etc.)
    return infer_type(samples, field_name=field_name)


def infer_column(
    samples: list[str],
    *,
    field_name: str | None = None,
    invalid_calendar_votes: bool = False,
    json_numbers: bool = False,
) -> dict[str, Any]:
    """Full schema-intelligence record for one column.

    Returns keys: logical_type, semantic_role, confidence, notes, samples.

    ``json_numbers`` is a JSON number (Kafka, JSON/JSONL, a document payload
    read back as text). A float-like literal is FLOAT. A written scale or a
    fraction a double cannot spell stays DECIMAL (BR-05, BR-06). CSV text
    leaves this false: the characters are the value (D161, D418). A long
    residue stays the observed decimal here; SQL create-new is what turns
    that residue into FLOAT.
    """
    non_empty = evidence_samples(samples)
    notes: list[str] = []
    if not non_empty:
        return {
            "name": field_name or "",
            "logical_type": "VARCHAR",
            "semantic_role": "unknown",
            "confidence": 0.5,
            "notes": ["no samples — default VARCHAR"],
            "samples": [],
        }

    # Explicit string-enum short-circuit (status=active/invalidated, state=pending, …)
    if _looks_like_string_enum(non_empty):
        notes.append("string enum vocabulary — VARCHAR (not BOOLEAN)")
        return {
            "name": field_name or "",
            "logical_type": "VARCHAR",
            "semantic_role": "string_enum",
            "confidence": 0.95,
            "notes": notes,
            "samples": non_empty[:8],
        }

    # Write-path tokens only. Informal yes/on mixed with true/1 must stay
    # VARCHAR — classifying them BOOLEAN invents a dest Execute cannot bind.
    # Canonical true/false mixed with 0/1 must stay BOOLEAN (classifying "1"
    # as INTEGER alone would widen and skip bool coercion).
    if all(v.lower() in CANONICAL_BOOLEAN_TOKENS for v in non_empty):
        only_01 = all(v.strip() in {"0", "1"} for v in non_empty)
        if (not only_01) or _is_boolean_field_name(field_name or ""):
            notes.append("canonical boolean wire (true/false/t/f/0/1) → BOOLEAN")
            return {
                "name": field_name or "",
                "logical_type": "BOOLEAN",
                "semantic_role": "boolean_flag",
                "confidence": 0.98,
                "notes": notes,
                "samples": non_empty[:8],
            }

    # A column the decimal write path can bind is a decimal. Every sample must
    # parse (so a stray word stays text) and at least one must carry a currency
    # or percent marker (so a plain integer column is not relabeled). A mixed
    # money column still qualifies: ``$1,000.00`` next to ``1,234,567`` and
    # ``1 000 000.89``. classify_value still reports one token as VARCHAR so a
    # phone or a stray marker is not inferred as an integer (R4-D07). A lone
    # ``1,234`` does not parse, so it cannot pull the column into DECIMAL.
    from services.transform_engine import (
        _numeric_text_has_markers,
        decimal_wire_value,
    )

    parsed_decimals = [decimal_wire_value(sample) for sample in non_empty]
    if all(value is not None for value in parsed_decimals) and any(
        _numeric_text_has_markers(sample) for sample in non_empty
    ):
        notes.append(
            "every sample is a currency or percent literal the decimal write path binds"
        )
        return {
            "name": field_name or "",
            "logical_type": "DECIMAL",
            "semantic_role": "currency",
            "confidence": 0.9,
            "notes": notes,
            "samples": non_empty[:8],
        }

    with _column_date_locale(non_empty):
        counts: Counter[str] = Counter(
            _classify_value(sample, field_name=field_name) for sample in non_empty
        )
    numeric_samples = non_empty
    if invalid_calendar_votes:
        _count_invalid_calendar_votes(counts, non_empty, notes)
        numeric_samples = _count_stray_numeric_votes(counts, non_empty, notes, field_name)
    types = set(counts.keys())

    if types <= {"INTEGER", "DECIMAL"}:
        # Sample-aware DECIMAL(p,s) / FLOAT invent — never bare DECIMAL → (38,15).
        # JSON numbers share the document lattice (DW-D451). CSV text stays on
        # the observe path unless every cell is a long float spelling.
        from services.type_lattice import classify_numeric_texts

        # JSON numbers and a long float spelling share one lattice. A written
        # scale or a fraction a double cannot spell still returns DECIMAL,
        # so CSV ``1.10`` beside a residue stays exact (D161, BR-06).
        lattice = classify_numeric_texts(numeric_samples, json_numbers=json_numbers)
        obs = observe_source_numeric_samples(numeric_samples)
        # CSV text stays on observe (D161) unless the cell is a long float
        # spelling. JSON numbers use the lattice for 1.5 as well as for
        # 0.14285714285714285 (BR-05).
        # CSV text does not become FLOAT here. A long residue is FLOAT only
        # when a SQL engine is choosing a create-new column (D418: Kafka and
        # the other text sinks keep the written spelling).
        use_lattice = bool(lattice) and json_numbers
        if use_lattice:
            inferred = lattice
            role = "numeric"
            if lattice == "FLOAT":
                notes.append(
                    "float-like number — FLOAT (a fixed decimal would quarantine "
                    "a double this column can hold; BR-05)"
                )
            elif lattice == "TEXT":
                notes.append(
                    "exact numbers do not fit a portable DECIMAL — TEXT, not a "
                    "silent float (BR-05)"
                )
            elif lattice.startswith("DECIMAL"):
                notes.append(
                    f"exact number kept as {lattice} (BR-05, BR-06); a value "
                    "that misses this scale is quarantined, not rounded"
                )
            else:
                notes.append("all integral samples")
        else:
            inferred = str(obs.get("carrier") or ("DECIMAL" if "DECIMAL" in types else "INTEGER"))
            role = "numeric"
        if use_lattice:
            pass
        elif obs.get("kind") == "ieee_float":
            from services.decimal_observe import exact_residue_carrier

            exact = exact_residue_carrier(obs)
            if exact:
                # The cells are text: ``0.30000000000000004`` is that decimal.
                # An exact DECIMAL sized from the written scale holds it as is;
                # FLOAT would re-round the ordinary cells beside it (D161).
                inferred = exact
                notes.append(
                    f"IEEE/Excel-looking residue kept exact as {exact} "
                    "(text cells are the value)"
                )
            else:
                notes.append(
                    "IEEE/Excel float residue — invent FLOAT (not fake money DECIMAL)"
                )
        elif obs.get("kind") == "fixed_decimal":
            notes.append(
                f"observed DECIMAL({obs.get('precision')},{obs.get('scale')}) "
                f"from samples (max_int={obs.get('max_int_digits')})"
            )
        elif obs.get("kind") == "integer":
            notes.append("all integral samples")
    elif types <= {"DATE", "TIMESTAMP", "TIMESTAMPTZ", "TIME"}:
        tz_count = counts.get("TIMESTAMPTZ", 0)
        # Promote to TIMESTAMPTZ only when the column is unanimously TZ-aware,
        # or when a temporal field name has at least one TZ sample.
        if tz_count > 0 and (tz_count == len(non_empty) or (field_name and _is_timestamp_field_name(field_name))):
            inferred = "TIMESTAMPTZ"
        elif counts.get("TIMESTAMP", 0) and (
            counts.get("TIMESTAMP", 0) + counts.get("DATE", 0) >= counts.get("TIME", 0)
        ):
            # DATE and TIMESTAMP join on the lattice; they are not a vote.
            # Midnight cells classify as DATE, so two of them outvoted one
            # 14:30 stamp and the column landed as DATE with the time dropped.
            inferred = join_logical_types("DATE" if counts.get("DATE") else None, "TIMESTAMP")
        elif counts.get("DATE", 0) >= counts.get("TIME", 0):
            inferred = "DATE"
        else:
            inferred = "TIME"
        role = "temporal"
    elif len(types) == 1:
        inferred = next(iter(types))
        role = {
            "BOOLEAN": "boolean_flag",
            "UUID": "identifier",
            "JSON": "semi_structured",
            "ARRAY": "semi_structured",
            "BINARY": "binary",
            "TEXT": "text",
            "VARCHAR": "text",
            "VECTOR": "embedding",
            "GEOGRAPHY": "geography",
            "INTERVAL": "duration",
            "TIMESTAMPTZ": "temporal",
        }.get(inferred, "unknown")
    else:
        # Specialty + JSON/ARRAY: prefer specialty when mixed with structural leftovers.
        specialty = types & {"VECTOR", "GEOGRAPHY", "INTERVAL"}
        if len(specialty) == 1 and types <= specialty | {"JSON", "ARRAY", "VARCHAR"}:
            inferred = next(iter(specialty))
            role = {
                "VECTOR": "embedding",
                "GEOGRAPHY": "geography",
                "INTERVAL": "duration",
            }[inferred]
            notes.append(f"majority specialty {inferred} — identity payload")
        elif types <= {"JSON", "ARRAY"}:
            inferred = "ARRAY" if counts.get("ARRAY", 0) >= counts.get("JSON", 0) else "JSON"
            role = "semi_structured"
        elif "TEXT" in counts and max(len(s) for s in non_empty if _classify_value(s, field_name=field_name) == "TEXT") > 255:
            inferred = "TEXT"
            role = "text"
            notes.append("mixed sample types — widened to lossless text")
        else:
            inferred = "VARCHAR"
            role = "text"
            notes.append("mixed sample types — widened to lossless text")

    # VECTOR: promote to VECTOR(n) only when every sample agrees on dims — never invent.
    if inferred == "VECTOR":
        dims: list[int] = []
        ok = True
        for s in non_empty:
            vec = _parse_vector_array(s)
            if vec is None:
                ok = False
                break
            dims.append(len(vec))
        if ok and dims and len(set(dims)) == 1:
            n = dims[0]
            inferred = f"VECTOR({n})"
            role = "embedding"
            notes.append(f"homogeneous float array → VECTOR({n}) (dims from samples)")
        else:
            inferred = "ARRAY"
            role = "semi_structured"
            notes.append("float arrays with disagreeing/invalid dims — ARRAY (no invented VECTOR dim)")

    # GEOGRAPHY / INTERVAL stay identity — no invented SRID or cast.
    if inferred in {"GEOGRAPHY", "INTERVAL"}:
        notes.append(f"{inferred} — identity payload (no invented cast)")

    # 0/1 → BOOLEAN only on flag-shaped names (canonical wire, not yes/no).
    if (
        inferred in {"INTEGER", "VARCHAR"}
        and field_name
        and _is_boolean_field_name(field_name)
        and all(v.strip() in {"0", "1"} for v in non_empty)
    ):
        inferred = "BOOLEAN"
        role = "boolean_flag"
        notes.append("0/1 on flag-shaped field name → BOOLEAN")

    # Excel already dropped the leading zero (2115 in a zip_code column).
    # The name is the remaining evidence. Bare id/code stay numeric.
    if (
        field_name
        and inferred != "BOOLEAN"
        and (inferred in {"INTEGER", "DECIMAL"} or str(inferred).startswith("DECIMAL"))
        and _is_leading_zero_code_name(field_name)
    ):
        inferred = "VARCHAR"
        role = "text"
        notes.append("code-shaped name keeps leading zeros — VARCHAR")

    # Never keep BOOLEAN if any sample is status vocabulary
    if inferred == "BOOLEAN" and any(v.lower() in _STATUS_ENUM_TOKENS for v in non_empty):
        inferred = "VARCHAR"
        role = "string_enum"
        notes.append("status vocabulary present — demoted BOOLEAN → VARCHAR")

    if field_name and _is_binary_field_name(field_name):
        # A name like ``payload`` is not a license to decode. Hex digests are
        # valid base64 and were written as BYTEA labelled preserve (DEF-C-033).
        # Pure hex stays text. Real base64, including a short token in the
        # same column, still promotes.
        valid = 0
        for v in non_empty:
            s = v.strip()
            if len(s) < 4 or len(s) % 4 != 0 or not _BASE64_RE.match(s):
                continue
            if all(c in "0123456789abcdefABCDEF" for c in s):
                continue
            if len(s) > 64 and len(set(s)) <= 3:
                continue
            if s.isalpha() and len(s) > 32:
                continue
            try:
                import base64

                base64.b64decode(s, validate=True)
                valid += 1
            except (ValueError, TypeError):
                continue
        if valid == len(non_empty):
            inferred = "BINARY"
            role = "binary"

    # Bare epoch-shaped digits (10 or 13 chars) classify as TIMESTAMP per value.
    # Two ways that misreads an ordinary integer column:
    #   unanimous — every sample epoch-shaped, so the column reads as TIMESTAMP;
    #   mixed     — ordinary short integers alongside 10-digit ones give
    #               {INTEGER, TIMESTAMP}, which no widening rule covers, so the
    #               column fell through to VARCHAR and an integer key landed as
    #               text on Mongo/CSV → SQL routes.
    # The unanimous case needs a name to judge (a nameless all-epoch column is
    # more likely a real timestamp); the mixed case is already self-evidently
    # not a timestamp column, so it recovers even unnamed.
    epoch_mixed = inferred == "VARCHAR" and types == {"INTEGER", "TIMESTAMP"}
    if (
        (inferred == "TIMESTAMP" and field_name) or epoch_mixed
    ) and not _is_timestamp_field_name(field_name or ""):
        if all(re.match(r"^[+\-]?\d+$", v) for v in non_empty):
            try:
                for v in non_empty:
                    int(v)
                # Re-observe so a value beyond int64 still widens to DECIMAL
                # rather than being forced into INTEGER.
                obs = observe_source_numeric_samples(non_empty)
                inferred = str(obs.get("carrier") or "INTEGER")
                role = "numeric"
                notes.append("long digits without temporal name — numeric not TIMESTAMP")
            except ValueError:
                inferred = "VARCHAR"
                role = "text"

    # YYYYMMDD without date-ish name → INTEGER/VARCHAR, not DATE
    if inferred == "DATE" and field_name and not _is_date_field_name(field_name):
        if all(re.fullmatch(r"\d{8}", v) for v in non_empty):
            inferred = "INTEGER"
            role = "numeric"
            notes.append("8-digit values without date-ish name — not DATE")

    # A present empty string is a text value. Dropping it as "no evidence"
    # left a JSON/ARRAY vote, and the write then rejected ``""`` (CSV/TSV
    # cannot spell NULL). Widen so the empty cell and the JSON text both land.
    if inferred in {"JSON", "ARRAY"} and any(
        isinstance(sample, str) and sample.strip() == "" for sample in (samples or [])
    ):
        inferred = "VARCHAR"
        role = "text"
        notes.append("empty string is a stored text value — not a JSON/ARRAY column")

    confidence = 0.99 if len(types) == 1 and not notes else 0.85
    if role == "string_enum":
        confidence = 0.95

    return {
        "name": field_name or "",
        "logical_type": inferred,
        "semantic_role": role,
        "confidence": confidence,
        "notes": notes,
        "samples": non_empty[:8],
    }


# A self-describing source (BSON, JSON on a Kafka topic, DynamoDB attribute
# values) spells numbers and booleans natively. A value it sent as a *string*
# was declared a string, so typing it INTEGER / BOOLEAN from what the text looks
# like re-types the declaration: Mongo 't'/'f' read as BOOLEAN (D194), a Kafka
# JSON "20240101" read as TIMESTAMP and then blocked as a lossy BIGINT (D190).
# CSV and other untyped text declare nothing and keep :func:`infer_column`.
_SELF_DESCRIBING_SCALARS = frozenset({
    "INTEGER", "BIGINT", "SMALLINT", "INT", "DECIMAL", "NUMERIC",
    "FLOAT", "DOUBLE", "REAL", "BOOLEAN",
})
_TEMPORAL_LOGICALS = frozenset({"DATE", "TIMESTAMP", "TIMESTAMPTZ", "TIME"})
_DIGITS_RE = re.compile(r"^[+\-]?\d+$")


def declared_string_logical_type(
    samples: list[str],
    *,
    field_name: str | None = None,
) -> str:
    """Logical type of a field whose source declared each sampled value a string.

    The declaration wins over the look of the value:

    * never a number or boolean — the source would have sent one;
    * never a temporal type from bare digits — ``20240101`` / ``1700000000``
      are text the source chose not to send as a number or a date.

    Formatted literals the value-side has always recognised (an ISO instant,
    a UUID, JSON text) are kept. Returns ``VARCHAR`` for text.
    """
    logical = str(
        infer_column(list(samples or []), field_name=field_name).get("logical_type")
        or "VARCHAR"
    )
    base = logical.split("(", 1)[0].strip().upper()
    if base in _SELF_DESCRIBING_SCALARS:
        return "VARCHAR"
    if base in _TEMPORAL_LOGICALS and any(
        _DIGITS_RE.match(str(s).strip()) for s in evidence_samples(samples)
    ):
        return "VARCHAR"
    return logical


# Engines whose every sampled value carries its own type, so a textual carrier
# is the source's declaration rather than a header placeholder. Files / CSV
# are absent on purpose: a header declares nothing.
# Stripe / Airtable / Notion answer JSON: a metadata value "3" arrives as a
# JSON string because the API only stores strings there (D272). Their
# readers keep the JSON scalar type (connectors.saas_typed_schema).
# DATA-20: a JSON file's "1" is a string the file declared, like a Kafka JSON
# message's; samples must not re-type it into a number or a boolean.
_SELF_DESCRIBING_ENGINES = frozenset({
    "mongodb", "kafka", "dynamodb", "stripe", "airtable", "notion", "json", "jsonl", "ndjson",
})
_UNTYPED_TEXT_TOKENS = frozenset({"TEXT", "VARCHAR", "STRING", "S"})


def is_self_describing_source(source_db: str) -> bool:
    """True when the engine's text carrier is a per-value string declaration."""
    return str(source_db or "").strip().lower() in _SELF_DESCRIBING_ENGINES


def honor_declared_strings(
    schema: dict[str, str],
    declared: dict[str, str] | None,
    samples_by_field: dict[str, list[Any]] | None,
    source_db: str,
) -> dict[str, str]:
    """Undo sample re-typing of fields a self-describing source declared text.

    ``merge_profiler_schema`` lets a profile replace a declared TEXT because a
    CSV header declares nothing. A Mongo / Kafka / DynamoDB text carrier is a
    per-value declaration, so the profile may only refine it as far as
    :func:`declared_string_logical_type` allows (D190 / D194).
    """
    if not is_self_describing_source(source_db) or not declared:
        return dict(schema)
    out = dict(schema)
    for col, decl in declared.items():
        decl_text = str(decl or "").strip()
        decl_base = decl_text.split("(", 1)[0].strip().upper()
        if col not in out or decl_base not in _UNTYPED_TEXT_TOKENS:
            continue
        current = str(out.get(col) or "").split("(", 1)[0].strip().upper()
        if current in _UNTYPED_TEXT_TOKENS:
            continue
        samples = [str(v) for v in ((samples_by_field or {}).get(col) or []) if v is not None]
        out[col] = declared_string_logical_type(samples, field_name=col)
        if out[col] == "VARCHAR" and decl_base in {"TEXT", "VARCHAR"}:
            # Keep the source's own text carrier: TEXT, or a documented
            # bound such as Stripe metadata's VARCHAR(500).
            out[col] = decl_text.upper() if decl_base == "TEXT" else decl_text
    return out


def infer_columns_from_rows(
    headers: list[str],
    rows: list[list[Any]],
    *,
    max_samples: int = 50,
    invalid_calendar_votes: bool = False,
) -> list[dict]:
    """Column records from rows. ``invalid_calendar_votes`` only for a file's own
    rows (uploads, object stores, SFTP) — never a database's sampled documents
    (Neo4j, Couchbase, InfluxDB), whose catalog text stays text."""
    columns = []
    sample_rows = rows[:max_samples]
    for i, name in enumerate(headers):
        samples = [str(row[i]) if i < len(row) else "" for row in sample_rows]
        intel = infer_column(samples, field_name=name, invalid_calendar_votes=invalid_calendar_votes)
        columns.append(
            {
                "name": name.strip() or f"column_{i + 1}",
                "inferred_type": intel["logical_type"],
                "semantic_role": intel["semantic_role"],
                "confidence": intel["confidence"],
                "notes": intel["notes"],
                "nullable": any(is_null_evidence(s) for s in samples),
                "samples": evidence_samples(samples[:5]),
            }
        )
    return columns
