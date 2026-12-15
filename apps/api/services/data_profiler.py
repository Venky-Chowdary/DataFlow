"""Statistical column profiling — infer types and quality from sample values."""

from __future__ import annotations

import re
from collections import Counter
from decimal import Decimal, InvalidOperation, localcontext
from typing import Any

from services.transform_engine import (
    _parse_boolean,
    _parse_date,
    _parse_datetime,
    _parse_decimal,
    _parse_integer,
    _parse_uuid,
    decimal_wire_value,
    pin_settled_number_locale,
    reset_active_number_locale,
)
from services.value_serializer import wire_cell_text

# Email is read through the gate's classifier (D94): one definition of an
# address across preflight, mapper and profiler (unicode local parts included).
from services.compliance_guard import is_email_value
UUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-5][0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{12}$"
)
PHONE_RE = re.compile(r"^\+?[\d\s().-]{7,20}$")
DATE_PATTERN_RE = re.compile(r"^\d{4}-\d{2}-\d{2}|^\d{2}/\d{2}/\d{4}|^\d{8}$")


def _as_str(value: Any) -> str | None:
    """One profiler sample. Same spelling as the transfer wire.

    ``None`` means absence (SQL NULL / Missing / reader-wired sentinel).
    An empty string ``""`` is a *stored value*: VARCHAR `''` written to the
    source is not NULL, and counting it as absent misreported null-rate and
    hid a real column population (QA T19). Empty cells carry no type
    evidence but still count as present.
    """
    from services.value_serializer import is_reader_null_cell

    if value is None or is_reader_null_cell(value):
        return None
    text = wire_cell_text(value)
    if is_reader_null_cell(text):
        return None
    return text.strip()


def _percentile(sorted_vals: list[Decimal], p: float) -> Decimal | None:
    if not sorted_vals:
        return None
    n = len(sorted_vals)
    if n == 1:
        return sorted_vals[0]
    k = Decimal(n - 1) * Decimal(str(p))
    floor = int(k)
    ceil = floor if k == floor else min(floor + 1, n - 1)
    if floor == ceil:
        return sorted_vals[floor]
    frac = k - Decimal(floor)
    return sorted_vals[floor] * (Decimal(1) - frac) + sorted_vals[ceil] * frac


def _numeric_values(values: list[str]) -> list[Decimal]:
    out: list[Decimal] = []
    for raw in values:
        parsed = decimal_wire_value(raw)
        if parsed is None:
            continue
        out.append(parsed)
    return out


def _decimal_work_prec(nums: list[Decimal]) -> int:
    """Precision wide enough for NUMERIC(38,10) under the default context of 28.

    ``quantize`` of a 38-digit coefficient raises ``InvalidOperation`` at
    precision 28 and the planner used to surface that as a raw exception.
    """
    prec = 28
    for number in nums:
        digits = number.as_tuple().digits
        prec = max(prec, len(digits) + 8)
    return prec


def _numeric_stats(values: list[str]) -> dict[str, Any]:
    nums = _numeric_values(values)
    if not nums:
        return {}
    sorted_nums = sorted(nums)
    n = len(nums)
    rate = round(n / max(len(values), 1), 4)
    try:
        with localcontext() as ctx:
            ctx.prec = _decimal_work_prec(nums)
            mean = sum(nums, Decimal(0)) / Decimal(n)
            variance = sum((x - mean) ** 2 for x in nums) / Decimal(n)
            stddev = variance.sqrt() if variance >= 0 else Decimal(0)
            quantum = Decimal("0.000001")
            return {
                "min": sorted_nums[0],
                "max": sorted_nums[-1],
                "mean": mean.quantize(quantum) if mean.is_finite() else mean,
                "stddev": stddev.quantize(quantum) if stddev.is_finite() else stddev,
                "p25": _percentile(sorted_nums, 0.25),
                "p50": _percentile(sorted_nums, 0.50),
                "p75": _percentile(sorted_nums, 0.75),
                "p95": _percentile(sorted_nums, 0.95),
                "numeric_parse_rate": rate,
            }
    except InvalidOperation:
        # Stats are not the column type. Omit them rather than crash the plan
        # or shrink a declared NUMERIC(38,10).
        return {
            "min": sorted_nums[0],
            "max": sorted_nums[-1],
            "numeric_parse_rate": rate,
        }


def _infer_pattern(values: list[str]) -> str | None:
    """Detect dominant value pattern (Great Expectations style)."""
    if not values:
        return None
    sample = values[:100]
    scores = {
        "email": sum(1 for v in sample if is_email_value(v)),
        "uuid": sum(1 for v in sample if UUID_RE.match(v)),
        "phone": sum(1 for v in sample if PHONE_RE.match(v)),
        "date": sum(1 for v in sample if DATE_PATTERN_RE.match(v) or _parse_date(v)),
        "integer": sum(1 for v in sample if _parse_integer(v) is not None),
        "boolean": sum(1 for v in sample if _parse_boolean(v) is not None),
    }
    best = max(scores.items(), key=lambda x: x[1])
    if best[1] / len(sample) >= 0.7:
        return best[0]
    return None


def _histogram(values: list[Decimal], buckets: int = 10) -> list[dict[str, Any]]:
    if not values:
        return []
    try:
        with localcontext() as ctx:
            ctx.prec = _decimal_work_prec(values)
            lo, hi = min(values), max(values)
            if lo == hi:
                return [{"bucket": 0, "low": lo, "high": hi, "count": len(values)}]
            width = (hi - lo) / buckets
            counts = [0] * buckets
            for v in values:
                idx = min(buckets - 1, int((v - lo) / width))
                counts[idx] += 1
            quantum = Decimal("0.0001")
            return [
                {
                    "bucket": i,
                    "low": (lo + i * width).quantize(quantum),
                    "high": (lo + (i + 1) * width).quantize(quantum),
                    "count": c,
                }
                for i, c in enumerate(counts)
            ]
    except InvalidOperation:
        return []


def _type_scores(values: list[str]) -> dict[str, float]:
    if not values:
        return {"VARCHAR": 1.0}
    scores = {
        "BOOLEAN": 0.0,
        "INTEGER": 0.0,
        "DECIMAL": 0.0,
        "DATE": 0.0,
        "TIMESTAMP": 0.0,
        "UUID": 0.0,
        "JSON": 0.0,
        "VARCHAR": 0.0,
    }
    for raw in values:
        if not raw:
            continue
        if _parse_boolean(raw) is not None:
            scores["BOOLEAN"] += 1
        if _parse_integer(raw) is not None:
            scores["INTEGER"] += 1
        if _parse_decimal(raw) is not None:
            scores["DECIMAL"] += 1
        if _parse_date(raw):
            scores["DATE"] += 1
        if _parse_datetime(raw):
            scores["TIMESTAMP"] += 1
        if _parse_uuid(raw):
            scores["UUID"] += 1
        if raw.startswith("{") or raw.startswith("["):
            scores["JSON"] += 0.5
        if is_email_value(raw):
            scores["VARCHAR"] += 0.3
    non_empty = sum(1 for v in values if v) or 1
    return {k: round(v / non_empty, 3) for k, v in scores.items()}


# Identity-shaped names by token, not substring: "paid", "valid", "provider" are not ids.
_KEY_NAME_RE = re.compile(r"(^|_)(id|uuid|guid|key|code|pk)$")


def _snake_name(name: str) -> str:
    return re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", str(name)).lower()


def profile_column(
    name: str,
    values: list[Any],
    *,
    sample_limit: int = 200,
    invalid_calendar_votes: bool = False,
) -> dict[str, Any]:
    """Profile one column: type inference, statistics, patterns, quality signals."""
    strings = [_as_str(v) for v in values[:sample_limit]]
    # Absence (None) vs presence-without-evidence (""): only the former is a
    # null. Empty strings contribute to distinct/top-values as real data.
    present = [s for s in strings if s is not None]
    non_empty = [s for s in present if s]
    null_rate = 1.0 - (len(present) / max(len(strings), 1))
    distinct = len(set(non_empty))
    distinct_ratio = distinct / max(len(non_empty), 1)

    scores = _type_scores(non_empty)
    from services.schema_inference import infer_column

    intel = infer_column(
        non_empty, field_name=name, invalid_calendar_votes=invalid_calendar_votes
    )
    best_type = str(intel["logical_type"])
    if best_type in scores:
        best_score = max(0.5, scores[best_type])
    else:
        best_score = max(0.75, float(intel.get("confidence") or 0.75), 1.0 - null_rate)

    # Top-K value frequencies (cardinality analysis)
    freq = Counter(non_empty).most_common(10)
    top_values = [{"value": v[:60], "count": c, "pct": round(c / max(len(non_empty), 1), 4)} for v, c in freq]

    stats: dict[str, Any] = {}
    histogram: list[dict[str, Any]] = []
    from services.type_system import normalize_logical_type as _nlt_prof

    numeric_logical = _nlt_prof(best_type) in {"integer", "decimal", "float"}
    if numeric_logical or best_type in {"INTEGER", "DECIMAL", "NUMERIC", "FLOAT"}:
        stats = _numeric_stats(non_empty)
        if stats:
            histogram = _histogram(_numeric_values(non_empty))
        # Sample-aware DECIMAL(p,s) / IEEE kind for Map profiling strip.
        from services.decimal_observe import observe_source_numeric_samples

        obs = observe_source_numeric_samples(non_empty)
        if obs.get("kind") not in {None, "empty"}:
            stats = {
                **stats,
                "observed_precision": obs.get("precision"),
                "observed_scale": obs.get("scale"),
                "numeric_kind": obs.get("kind"),
                "ieee_signals": obs.get("ieee_signals") or [],
                "suggested_carrier": obs.get("carrier"),
            }

    pattern = _infer_pattern(non_empty)
    pii = bool(re.search(r"email|phone|ssn|password|secret|name|address", name, re.I))
    if pii and best_type in {"VARCHAR", "TEXT"} and any(bool(is_email_value(s)) for s in non_empty[:8]):
        pii = True

    # Uniqueness estimate — high distinct ratio on id-like columns
    is_likely_key = bool(distinct_ratio > 0.95 and distinct >= 5 and _KEY_NAME_RE.search(_snake_name(name)))

    return {
        "name": name,
        "inferred_type": best_type,
        "semantic_role": intel.get("semantic_role"),
        "confidence": round(min(0.99, best_score), 3),
        "null_rate": round(null_rate, 3),
        "distinct_count": distinct,
        "distinct_ratio": round(distinct_ratio, 3),
        "likely_primary_key": is_likely_key,
        "sample_count": len(strings),
        "non_empty_count": len(non_empty),
        # Present = not SQL NULL. A stored '' is present but empty (QA T19).
        "present_count": len(present),
        "empty_string_count": len(present) - len(non_empty),
        "likely_pii": pii,
        "detected_pattern": pattern,
        "type_scores": scores,
        "statistics": stats,
        "histogram": histogram,
        "top_values": top_values,
        "notes": intel.get("notes") or [],
    }


def _settled_number_locale(columns: list[str], sample: list[dict[str, Any]]):
    """Read the profile under the contract the transfer will read under.

    A column of ``10.129`` is Auto-ambiguous, so profiling it under Auto types
    it VARCHAR — and Map then bills a VARCHAR→DECIMAL fidelity collapse for a
    column preflight and the writer read as US. The profile has to settle the
    same way they do: evidence first, the reported US assumption last.
    """
    if not columns or not sample:
        return None
    return pin_settled_number_locale(sample, columns)


def profile_dataset(
    columns: list[str],
    rows: list[dict[str, Any]],
    *,
    sample_limit: int = 500,
    invalid_calendar_votes: bool = False,
) -> dict[str, Any]:
    """Profile all columns; returns schema map + per-column stats."""
    sample = rows[:sample_limit]
    profiles: dict[str, dict[str, Any]] = {}
    schema: dict[str, str] = {}
    primary_key_candidates: list[str] = []

    token = _settled_number_locale(columns, sample)
    try:
        for col in columns:
            col_values = [row.get(col) for row in sample]
            prof = profile_column(
                col, col_values, invalid_calendar_votes=invalid_calendar_votes
            )
            profiles[col] = prof
            schema[col] = prof["inferred_type"]
            if prof.get("likely_primary_key"):
                primary_key_candidates.append(col)
    finally:
        if token is not None:
            reset_active_number_locale(token)

    quality_score = 0.0
    if profiles:
        quality_score = sum(p["confidence"] for p in profiles.values()) / len(profiles) * 100

    return {
        "schema": schema,
        "columns": profiles,
        "quality_score": round(quality_score, 1),
        "row_sample_size": len(sample),
        "primary_key_candidates": primary_key_candidates,
    }


# Types a naive header scan emits when it does not really know. Only these may
# be replaced by statistical inference.
_WEAK_DECLARED_TYPES = frozenset({
    "", "VARCHAR", "TEXT", "STRING", "CHAR", "UNKNOWN", "OBJECT", "ANY",
})


def _is_weak_declared(declared: str) -> bool:
    """True when the declared type is a placeholder rather than real evidence."""
    t = (declared or "").strip().upper()
    if "(" in t:
        # Parameterised types (DECIMAL(12,2), VARCHAR(50)) carry real precision.
        return False
    return t in _WEAK_DECLARED_TYPES


#: Engines whose drivers declare a query result's column types in
#: ``cursor.description`` (``decimal_observe.cursor_declared_carriers``: MySQL /
#: PostgreSQL type codes, pymssql codes, oracledb DbType names). Other engines'
#: query results are typed from samples.
_CURSOR_TYPED_FAMILIES = frozenset({"mysql", "postgresql", "sqlserver", "oracle"})


def source_types_are_authoritative_for(source_kind: str, source_format: str, source: Any) -> bool:
    """The one plan-time decision, MCP and REST alike, given the source endpoint.

    A table is decided by :func:`source_types_are_authoritative`. A SQL query
    result is declared evidence when the driver types it (``_CURSOR_TYPED_FAMILIES``)
    — profiling it instead re-typed ``JSON_UNQUOTE`` text BIGINT (QA MySQL D5).
    A procedure result is declared only when the operator declared
    ``procedure_result_schema``; otherwise it is a sample (a procedure may not
    run before confirm, and its peek is not a catalog).
    """
    from services.procedure_source import (
        MODE_PROCEDURE,
        MODE_QUERY,
        procedure_result_schema_of,
        source_read_mode_of,
    )

    base = source_types_are_authoritative(source_kind, source_format)
    mode = source_read_mode_of(source) if source is not None else ""
    if not base or mode not in {MODE_QUERY, MODE_PROCEDURE}:
        return base
    if mode == MODE_PROCEDURE:
        try:
            return bool(procedure_result_schema_of(source))
        except ValueError:
            return False
    from src.transfer.engine_family import family_or_kind

    return family_or_kind(source_format or "") in _CURSOR_TYPED_FAMILIES


def source_types_are_authoritative(source_kind: str, source_format: str = "") -> bool:
    """True when the source declared its own types and inference must defer.

    A relational or warehouse source hands us real DDL. A CSV hands us a header
    row, and a document store hands us types that were themselves inferred from
    sampled documents — in both of those cases inference is the better evidence,
    not the worse one. Callers used to decide this ad hoc, which is why the same
    Postgres table produced ``DECIMAL(12,2)`` through one route and a re-inferred
    bare ``DECIMAL`` through another.

    ``source_format`` is overloaded across the codebase: ``csv``/``parquet`` for
    uploads, ``postgresql``/``mongodb`` for connectors. Both are resolved through
    the capability registry's ``requires_schema`` flag rather than a second
    hand-maintained list.
    """
    kind = (source_kind or "").strip().lower()
    if not kind or kind in {"file", "file_export", "upload", "object_store"}:
        return False
    fmt = (source_format or "").strip().lower()
    if not fmt:
        return True
    try:
        from services.connector_capability_registry import is_schemaless

        return not is_schemaless(fmt)
    except Exception:
        # Unknown engine: prefer inference over a type we cannot vouch for.
        return False


def source_numbers_are_typed(source_db_type: str) -> bool:
    """True when the source hands over numbers already typed, not as text.

    The question the IEEE/Excel-float chip asks ("was this FLOAT invented
    from text like ``111.89999999999999``?") has the answer No for a source
    that declares DDL, and also for one whose wire format tags every value
    with its type: a BSON double, or a Kafka message's JSON/Avro number. Those
    are IEEE doubles already. The long fraction is the value itself. The rule
    used to live inline at the risk stamp as "relational, or MongoDB", so
    every Kafka DOUBLE was blocked at G4 (D161).
    """
    fmt = (source_db_type or "").strip().lower()
    if not fmt:
        return False
    if source_types_are_authoritative("database", fmt):
        return True
    from services.copy_elasticsearch_common import elasticsearch_family_name
    from services.copy_kafka_common import kafka_family_name
    from services.copy_qdrant_common import qdrant_family_name

    # An Elasticsearch ``double`` and a Qdrant payload number are JSON numbers
    # under a declared mapping, the same as a Kafka JSON number (D161).
    return (
        fmt == "mongodb"
        or kafka_family_name(fmt) == "kafka"
        or elasticsearch_family_name(fmt) == "elasticsearch"
        or qdrant_family_name(fmt) == "qdrant"
    )


# Carriers a schemaless/text source declares for *every* column (CSV header,
# Parquet string, thin SaaS describe). Profiling off one of these is evidence;
# profiling *onto* one is a loss of evidence.
UNTYPED_TEXT_LOGICALS = frozenset({"string", "text", "varchar", "unknown"})

# Families whose *declared* form carries a domain even with no parameters:
# ``NUMERIC`` / Dynamo ``N`` / BSON ``Decimal128`` accept values no sample bounds.
_NUMERIC_DOMAIN_LOGICALS = frozenset({"decimal", "integer", "float"})


def _inference_would_invent_boolean(declared: str, inferred: str) -> bool:
    """True when samples would relabel a declared number as BOOLEAN.

    ``is_active`` holding ``0``/``1`` is a boolean on a file. Oracle
    ``NUMBER(1,0)`` and ``DECIMAL(5,0)`` declared that domain; copying the
    sample guess onto the destination then blocked ``DECIMAL → BOOLEAN``.
    """
    if not declared or not inferred:
        return False
    from services.type_system import normalize_logical_type

    try:
        return (
            normalize_logical_type(declared) in {"integer", "decimal", "float"}
            and normalize_logical_type(inferred) == "boolean"
        )
    except Exception:  # noqa: BLE001 — an unreadable type token is not a boolean invent
        return False


def _inference_would_demote_to_text(declared: str, inferred: str) -> bool:
    """True when profiling stringified samples would erase a typed declaration.

    Profiling reads ``cell_to_string`` output, so a Mongo ``ObjectId`` arrives as
    ``"6991173f8d64fcf16f3a0805"`` and a ``Decimal128`` as ``"12.34"``. Those look
    like text, but the declaration came from the BSON type itself — strictly
    stronger evidence than the string that was rendered from it. Letting the
    profile win typed ``OBJECTID`` down to ``VARCHAR`` made the engine invent a
    ``TEXT`` destination column and then report its own invent as an
    ``OBJECTID → TEXT`` fidelity collapse, blocking every Mongo→SQL create-new
    route. Upgrades off an untyped carrier (``VARCHAR`` → ``DECIMAL``) and
    same-family widening (``INTEGER`` → ``BIGINT``) are unaffected.
    """
    if not declared or not inferred:
        return False
    from services.type_system import normalize_logical_type

    try:
        declared_logical = normalize_logical_type(declared)
        inferred_logical = normalize_logical_type(inferred)
    except Exception:
        return False
    if declared_logical == inferred_logical:
        return False
    return (
        declared_logical not in UNTYPED_TEXT_LOGICALS
        and inferred_logical in UNTYPED_TEXT_LOGICALS
    )


def _inference_would_narrow_numeric_domain(declared: str, inferred: str) -> bool:
    """True when profiling would collapse an unbounded Number to a sample integer.

    DynamoDB ``N`` / BSON ``Decimal128`` / bare ``DECIMAL`` accept values no
    Validate page bounds. Integer-looking samples (``1``, ``2``) profile as
    ``INTEGER``, Map invents ``BIGINT``, and Execute rematerializes the
    catalog ``DECIMAL`` → dest ``NUMERIC``/``DECIMAL`` — a Map→DDL identity
    mismatch on every DynamoDB ``N`` HASH key. The declaration owns the
    family; samples do not invent a 64-bit cliff.
    """
    if not declared or not inferred:
        return False
    from services.type_system import normalize_logical_type

    try:
        declared_logical = normalize_logical_type(declared)
        inferred_logical = normalize_logical_type(inferred)
    except Exception:
        return False
    if declared_logical not in {"decimal", "float"}:
        return False
    return inferred_logical == "integer"


def _inference_would_invent_fixed_point(declared: str, inferred: str) -> bool:
    """True when profiling would turn a declared float into a sized decimal.

    Profiling reads ``cell_to_string`` output, so an IEEE double arrives as
    ``"0.025"`` and is indistinguishable from a fixed-point cell. Sizing it that
    way invents a domain the source never declared *and* bounds it to the sample:
    a Mongo collection whose ``amount`` starts near zero profiled as
    ``DECIMAL(3,2)``, create-new built that PostgreSQL column, and a 100k CDC
    snapshot landed 999 rows with the rest quarantined at ``10.00``. A declared
    float keeps its inexact carrier; the destination can still hold every value.
    """
    if not declared or not inferred:
        return False
    from services.type_system import normalize_logical_type

    try:
        return (
            normalize_logical_type(declared) == "float"
            and normalize_logical_type(inferred) == "decimal"
        )
    except Exception:
        return False


def _inference_would_drop_zone(declared: str, inferred: str) -> bool:
    """A zone-aware declaration must not be re-typed zoneless by its samples.

    An instant renders without an offset (a MySQL ``DATETIME`` read under a
    declared ``source_timezone``, a PostgreSQL ``timestamptz`` printed in the
    session zone), so its samples always profile as a zoneless ``TIMESTAMP``.
    Letting that win on a non-authoritative source (a query or procedure
    extract) typed the destination column ``TIMESTAMP`` while the mapping kept
    the declared ``TIMESTAMPTZ`` source, and preflight then blocked its own
    plan as a lossy ``TIMESTAMPTZ -> TIMESTAMP`` collapse that table mode, with
    the same declaration, never saw (QA round 12).
    """
    from services.type_system import datetime_timezone_polarity

    if not declared or not inferred:
        return False
    return datetime_timezone_polarity(declared) in {"tz", "ltz"} and (
        datetime_timezone_polarity(inferred) == "ntz"
    )


def merge_profiler_schema(
    existing: dict[str, str],
    profiled: dict[str, str],
    *,
    authoritative_existing: bool = False,
    source_carriers_sampled: bool = False,
) -> dict[str, str]:
    """Combine declared column types with statistical inference from samples.

    Statistical inference exists for sources that declare nothing useful — a
    CSV header scan calls every column VARCHAR. It must not outrank a type the
    source actually declared. Overwriting unconditionally meant an introspected
    ``DECIMAL(12,2)`` was re-inferred as bare ``DECIMAL`` and then created as
    ``DECIMAL(38,15)`` downstream, a ``DOUBLE PRECISION`` became ``DECIMAL``
    (different rounding semantics), and ``JSONB`` degraded to ``VARCHAR``.

    Precedence:

    * ``authoritative_existing`` (database introspection): the declared type
      always wins; inference only fills columns that declared nothing.
    * Otherwise (files): inference wins, except that a parameterised declared
      type keeps its precision when inference agrees on the same logical family
      but drops the parameters, and except that inference may never demote a
      typed declaration to text (see :func:`_inference_would_demote_to_text`)
      nor invent fixed point off a declared float (see
      :func:`_inference_would_invent_fixed_point`).

    ``source_carriers_sampled`` marks a source that declares no width at all —
    a document or keyspace store, where every page is a new sample of an
    unbounded family. A file's measured ``DECIMAL(8,6)`` is a fact about a
    finite object; the same number read from Redis is a fact about the 200 keys
    the probe happened to scan, and stamping it created a destination column the
    *next* value could not enter. Such a numeric profile keeps its family and
    loses its bound, so create-new invents the platform floor instead.
    """
    from services.type_system import (
        normalize_logical_type,
        unbound_sampled_numeric_carrier,
    )

    merged = dict(existing)
    for col, inferred in profiled.items():
        declared = str(existing.get(col) or "").strip()
        if not inferred:
            continue
        if source_carriers_sampled:
            inferred = unbound_sampled_numeric_carrier(str(inferred))
        if authoritative_existing:
            # The source declared this column. Even a bare TEXT is a fact here
            # (Postgres TEXT is unbounded), not the placeholder a header scan
            # would emit, so inference only fills genuine gaps.
            if declared:
                continue
            merged[col] = inferred
            continue
        if _inference_would_invent_boolean(declared, str(inferred)):
            # Flag-shaped 0/1 samples promote to BOOLEAN. A declared
            # NUMBER/DECIMAL is still a number (DEF-B-011).
            continue
        if _inference_would_demote_to_text(declared, str(inferred)):
            continue
        if _inference_would_invent_fixed_point(declared, str(inferred)):
            continue
        if _inference_would_drop_zone(declared, str(inferred)):
            continue
        if _inference_would_narrow_numeric_domain(declared, str(inferred)):
            continue
        if "(" not in declared and "(" in str(inferred):
            try:
                declared_logical = normalize_logical_type(declared)
                same_family = declared_logical == normalize_logical_type(inferred)
            except Exception:
                declared_logical, same_family = "", False
            if same_family and declared_logical in _NUMERIC_DOMAIN_LOGICALS:
                # The source declared the family and declared no bound: a Dynamo
                # ``N`` or a Mongo ``Decimal128`` accepts values the sample never
                # showed. Sizing that declaration down to the sample's
                # ``DECIMAL(9,6)`` invents a domain the source does not have, and
                # the create-new carrier (``DECIMAL(38,15)``) then reads as a
                # narrowing of the profile rather than a widening of the
                # declaration. Inference types the untyped; it does not bound the
                # unbounded.
                continue
        if "(" in declared and "(" not in str(inferred):
            try:
                same_family = normalize_logical_type(declared) == normalize_logical_type(inferred)
            except Exception:
                same_family = False
            if same_family:
                # Keep DECIMAL(12,2) rather than widening to a bare DECIMAL.
                continue
        merged[col] = inferred
    return merged
