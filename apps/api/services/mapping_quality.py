"""Cross-field mapping quality analysis — statistical and semantic consistency."""

from __future__ import annotations

import re
from typing import Any

# Email / phone values are read by the one PII classifier the preflight gate
# uses (D94): the mapper must never say "email-like" where the gate sees none.
from services.compliance_guard import is_email_value, is_phone_value
from services.transform_engine import CANONICAL_BOOLEAN_TOKENS, apply_transform, decimal_wire_value
from services.value_serializer import is_null_evidence

UUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-5][0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}$"
)
# Write-path tokens only — informal yes/on must not score as boolean dest.
BOOL_VALUES = set(CANONICAL_BOOLEAN_TOKENS)

# Create-new identity is "ready to CREATE", not proven against an existing dest.
IDENTITY_PASSTHROUGH_CONF_CAP = 0.93

# Evidence-class anchors — calibrated bands so scores do not cluster on one formula.
# Create-new stays capped; match-existing varies by evidence strength.
CONFIDENCE_CLASS_ANCHORS: dict[str, float] = {
    "exact_name_type": 0.99,
    "safe_type_promotion": 0.97,
    "structural_json": 0.91,
    "semantic_inference": 0.78,
    "custom_transform_sparse": 0.66,
    "create_new_projected": IDENTITY_PASSTHROUGH_CONF_CAP,
    "weak_or_conflicted": 0.55,
}

CONFIDENCE_CLASS_LABELS: dict[str, str] = {
    "exact_name_type": "Exact name + compatible type",
    "safe_type_promotion": "Deterministic type promotion",
    "structural_json": "Structured data → JSON/VARIANT",
    "semantic_inference": "Semantic name inference",
    "custom_transform_sparse": "Custom transform · sparse sample",
    "create_new_projected": "Projected CREATE · not dest-proven",
    "weak_or_conflicted": "Weak or conflicted evidence",
}

# Pairs are in the *logical* vocabulary ``_logical_type`` returns
# (``normalize_logical_type``): BIGINT/SMALLINT collapse to ``integer``,
# DOUBLE/REAL to ``float``, NUMBER to ``decimal``, and TIMESTAMP/DATETIME to
# ``datetime``. Physical spellings here are unreachable — ``("date",
# "timestamp")`` never matched, so every DATE → TIMESTAMP widening (the shape
# of a re-run against a destination DataFlow itself created) was classed
# "weak or conflicted" and held for review.
_SAFE_PROMOTIONS = frozenset({
    ("integer", "decimal"),
    ("integer", "float"),
    # float→decimal is IEEE→fixed-point invent — not a safe promotion (lossy).
    ("date", "datetime"),
    ("boolean", "integer"),
    ("string", "text"),
    ("text", "string"),
})

_TEXT_TARGET_LOGICALS = frozenset({"string", "text", "varchar"})

_IDENTITY_TRANSFORMS = frozenset({"", "none", "identity", "cast", "auto", "passthrough"})

# Typed parse guards quarantine unparseable cells; within one family they do not
# change a parseable value.
_PARSE_GUARD_FAMILIES: tuple[frozenset[str], ...] = (
    frozenset({"decimal", "numeric", "number", "integer", "int", "bigint", "float", "double"}),
    frozenset({"date", "datetime", "timestamp", "time"}),
    frozenset({"json", "array", "struct", "map"}),
    frozenset({"string", "text", "varchar"}),
)


def _is_passthrough_transform(transform: str, src_logical: str, tgt_logical: str) -> bool:
    """True when the transform does not change the value.

    ``generate_transforms`` labels every mapping with its logical type, so an
    untouched INTEGER→INTEGER column arrives carrying ``transform="integer"``.
    Read literally that looks like a custom transform, which pushed exact
    name+type matches into ``semantic_inference`` and stamped
    ``requires_review`` on them — making ``exact_name_type`` unreachable in
    practice and blocking G4 on transfers between *identical* schemas. A
    transform that merely names the logical type both sides already share is a
    passthrough cast, not a value change.
    """
    xf = (transform or "").strip().lower()
    if xf in _IDENTITY_TRANSFORMS:
        return True
    if bool(src_logical) and xf == src_logical == tgt_logical:
        return True
    # The guard is also a passthrough when it names the *family* both sides
    # share: DOUBLE→DOUBLE arrives labelled ``decimal`` because the numeric
    # parse guard is family-wide, and reading that as a custom transform
    # demoted identical-schema columns to semantic_inference (0.78) — below the
    # G4 floor, on a column whose fidelity verdict is ``preserve``.
    for family in _PARSE_GUARD_FAMILIES:
        if xf in family and src_logical in family and tgt_logical in family:
            return True
    return False


_STRUCTURAL_LOGICALS = frozenset({"json", "array", "struct", "map"})

_TEMPORAL_NAME_TERMS = frozenset({"date", "time", "dt", "timestamp", "created", "updated"})
_TEMPORAL_TYPE_TOKENS = (
    "DATE",
    "TIME",
    "TIMESTAMP",
    "DATETIME",
    "TIMESTAMPTZ",
    "TIMESTAMP_TZ",
    "TIMESTAMP_NTZ",
    "TIMESTAMP_LTZ",
)
_STRING_TYPE_TOKENS = (
    "VARCHAR",
    "CHAR",
    "TEXT",
    "STRING",
    "CLOB",
    "NVARCHAR",
    "NCHAR",
)


def _non_empty(samples: list[Any]) -> list[str]:
    """Present samples only. Reader-wired SQL NULL is not a VARCHAR token."""
    out: list[str] = []
    for raw in samples:
        if is_null_evidence(raw):
            continue
        text = raw.strip() if isinstance(raw, str) else str(raw).strip()
        if text and not is_null_evidence(text):
            out.append(text)
    return out


def _null_rate(samples: list[Any]) -> float:
    if not samples:
        return 0.0
    empty = sum(1 for raw in samples if is_null_evidence(raw))
    return empty / len(samples)


def _contains_term(name: str, terms: set[str] | frozenset[str]) -> bool:
    lowered = name.lower()
    return any(term in lowered for term in terms)


def _unique_ratio(values: list[str]) -> float:
    if not values:
        return 0.0
    return len(set(values)) / len(values)


def _pattern_rate(values: list[str], pattern: re.Pattern[str]) -> float:
    if not values:
        return 0.0
    return sum(1 for v in values if pattern.match(v)) / len(values)


def _predicate_rate(values: list[str], predicate) -> float:
    if not values:
        return 0.0
    return sum(1 for v in values if predicate(v)) / len(values)


def _is_temporal_type(type_str: str) -> bool:
    t = str(type_str or "").upper()
    return any(tok in t for tok in _TEMPORAL_TYPE_TOKENS)


def _is_string_type(type_str: str) -> bool:
    t = str(type_str or "").upper()
    if not t:
        return False
    return any(tok in t for tok in _STRING_TYPE_TOKENS)


def _target_is_temporal(target_name: str, target_type: str) -> bool:
    """True when dest type family is temporal OR name tokens clearly say so."""
    if _is_temporal_type(target_type):
        return True
    return _contains_term(target_name, _TEMPORAL_NAME_TERMS)


def _sample_binds_temporal(value: str) -> bool:
    """True when the write path can bind this cell as date or datetime."""
    text = (value or "").strip()
    if not text:
        return False
    parsed, err = apply_transform(text, "date")
    if parsed is not None and not err:
        return True
    parsed, err = apply_transform(text, "datetime")
    return parsed is not None and not err


def analyze_column_profile(name: str, samples: list[str]) -> dict[str, Any]:
    """Infer column profile from sample values for mapping quality scoring."""
    vals = _non_empty(samples[:24])
    profile: dict[str, Any] = {
        "name": name,
        "sample_count": len(samples),
        "non_empty_count": len(vals),
        "null_rate": round(_null_rate(samples), 3),
        "unique_ratio": round(_unique_ratio(vals), 3),
        "samples": vals[:12],
        "likely_identifier": False,
        "likely_email": False,
        "likely_phone": False,
        "likely_uuid": False,
        "likely_numeric": False,
        "likely_date": False,
        "likely_boolean": False,
        "semantic_pattern_score": 0.0,
    }
    if len(vals) >= 2:
        email_ratio = _predicate_rate(vals, is_email_value)
        phone_ratio = _predicate_rate(vals, is_phone_value)
        uuid_ratio = _pattern_rate(vals, UUID_RE)
        date_hits = sum(1 for v in vals if _sample_binds_temporal(v))
        date_ratio = date_hits / len(vals)
        bool_hits = sum(1 for v in vals if v.lower() in BOOL_VALUES)

        numeric = 0
        for v in vals:
            if decimal_wire_value(v) is not None:
                numeric += 1

        numeric_ratio = numeric / len(vals)
        bool_ratio = bool_hits / len(vals)
        best_ratio = max(email_ratio, phone_ratio, uuid_ratio, date_ratio, numeric_ratio, bool_ratio)
        profile["semantic_pattern_score"] = round(best_ratio, 3)

        profile["likely_identifier"] = profile["unique_ratio"] >= 0.95 or uuid_ratio >= 0.5
        # Name may disambiguate only when samples already match. A column named
        # email/phone/uuid whose values are plain text must not invent a type.
        profile["likely_email"] = email_ratio >= 0.75 or (
            email_ratio >= 0.5 and _contains_term(name, {"email", "mail"})
        )
        profile["likely_phone"] = phone_ratio >= 0.75 or (
            phone_ratio >= 0.5 and _contains_term(name, {"phone", "mobile", "tel"})
        )
        profile["likely_uuid"] = uuid_ratio >= 0.75 or (
            uuid_ratio >= 0.5 and _contains_term(name, {"uuid", "guid"})
        )
        # Name may disambiguate only when samples already bind. Auto-ambiguous
        # 1,234 must not score as numeric — the write path refuses them.
        profile["likely_numeric"] = numeric_ratio >= 0.75 or (
            numeric_ratio >= 0.5
            and _contains_term(name, {"amount", "qty", "total", "balance", "price"})
        )
        # Name may disambiguate only when samples already bind. Auto-ambiguous
        # 01/02/2024 must not score as date-like — the write path refuses them.
        profile["likely_date"] = date_ratio >= 0.7 or (
            date_ratio >= 0.5
            and _contains_term(name, {"date", "time", "dt", "timestamp", "created", "updated"})
        )
        # Name alone is not enough for "status" — that is usually a string enum.
        profile["likely_boolean"] = bool_ratio >= 0.7 or (
            bool_ratio >= 0.5 and _contains_term(name, {"flag", "is_", "has_", "active", "enabled", "verified"})
        )

        # Sample-aware DECIMAL(p,s) / IEEE kind for Map profiling strip.
        if numeric_ratio >= 0.5 or profile["likely_numeric"]:
            try:
                from services.decimal_observe import observe_source_numeric_samples

                obs = observe_source_numeric_samples(vals)
                if obs.get("kind") not in {None, "empty"}:
                    profile["observed_precision"] = obs.get("precision")
                    profile["observed_scale"] = obs.get("scale")
                    profile["numeric_kind"] = obs.get("kind")
                    profile["suggested_carrier"] = obs.get("carrier")
                    profile["ieee_signals"] = obs.get("ieee_signals") or []
            except Exception:
                pass
            nums = []
            for v in vals:
                parsed = decimal_wire_value(v)
                if parsed is not None:
                    nums.append(parsed)
            if nums:
                profile["min"] = min(nums)
                profile["max"] = max(nums)

    return profile


def merge_column_profile(
    base: dict[str, Any],
    *,
    schema_row: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Merge analyzer profile with data_profiler statistics for Map strip SSOT."""
    out = dict(base or {})
    src = schema_row or {}
    schema_rate = src.get("null_rate")
    if schema_rate is not None:
        # A stripped sample list analyzes as 0.0 and must not erase a rate
        # counted while the SQL NULLs were still in the sample.
        try:
            analyzed = float(out.get("null_rate") or 0)
            declared = float(schema_rate)
        except (TypeError, ValueError):
            out["null_rate"] = schema_rate
        else:
            if declared == 0.0 and analyzed > 0:
                out["null_rate"] = round(analyzed, 3)
            else:
                out["null_rate"] = schema_rate
    if src.get("distinct_ratio") is not None:
        out["unique_ratio"] = src.get("distinct_ratio")
    stats = src.get("statistics") if isinstance(src.get("statistics"), dict) else {}
    for key in (
        "min",
        "max",
        "mean",
        "observed_precision",
        "observed_scale",
        "numeric_kind",
        "suggested_carrier",
        "ieee_signals",
    ):
        if stats.get(key) is not None and out.get(key) is None:
            out[key] = stats.get(key)
    return out


def column_profile_for_map(profile: dict[str, Any] | None) -> dict[str, Any]:
    """Compact column_profile stamped onto mappings for Map / Validate."""
    p = profile or {}
    keys = (
        "null_rate",
        "unique_ratio",
        "min",
        "max",
        "observed_precision",
        "observed_scale",
        "numeric_kind",
        "suggested_carrier",
        "ieee_signals",
        "likely_identifier",
        "likely_email",
        "likely_uuid",
        "likely_date",
        "likely_boolean",
        "semantic_pattern_score",
    )
    return {k: p[k] for k in keys if k in p and p[k] is not None}


def _logical_type(type_str: str) -> str:
    try:
        from services.type_system import normalize_logical_type

        return str(normalize_logical_type(type_str) or "string").lower()
    except Exception:
        t = str(type_str or "").upper()
        if any(x in t for x in ("INT", "NUMBER", "DECIMAL", "NUMERIC", "FLOAT", "DOUBLE")):
            return "integer" if "INT" in t or t == "NUMBER" else "decimal"
        if any(x in t for x in ("JSON", "JSONB", "VARIANT", "ARRAY")):
            return "json"
        if any(x in t for x in ("DATE", "TIME", "TIMESTAMP")):
            # Same vocabulary as ``normalize_logical_type`` above.
            return "datetime" if "TIME" in t else "date"
        if "BOOL" in t:
            return "boolean"
        return "string"


def is_exact_value_carrier(source_type: str, target_type: str, dest_db: str = "") -> bool:
    """True when every source value lands as exactly one target value and back.

    A different type *name* is not a weaker pairing when the target is the
    exact canonical wire: ``uuid`` → Snowflake ``VARCHAR(36)``, MySQL
    ``CHAR(36)``, SQL Server ``UNIQUEIDENTIFIER``, or a native ``uuid``.
    Create-new scores that wire at 1.0, the same as ``uuid`` → ``uuid``,
    not under it (D72). A wider text carrier (``VARCHAR(255)``) or a bare
    ``STRING`` is not exact: it drops the 36-character contract.
    """
    if not source_type or not target_type:
        return False
    from services.type_system import (
        LOGICAL_UUID,
        normalize_logical_type,
        uuid_exact_wire_carrier,
    )

    if normalize_logical_type(source_type) != LOGICAL_UUID:
        return False
    return uuid_exact_wire_carrier(target_type)


def _is_dialect_sanctioned_carrier(
    source_type: str, target_type: str, dest_db: str
) -> bool:
    """True when the destination column is exactly the carrier our DDL would create.

    A cross-family pair is normally weak evidence, but ``DECIMAL(12,2) → TEXT``
    on SQLite is the exact-digit carrier :func:`materialize_dest_ddl` itself
    picks — re-running a migration into a table DataFlow created must not score
    its own DDL as an incompatible-type conflict. A carrier never excuses a
    lossy source-to-target conversion.
    """
    if not dest_db or not source_type or not target_type:
        return False
    from services.dest_schema_authority import destination_schema_is_sampled
    from services.type_system import is_lossy_coercion, materialize_dest_ddl

    from services.decision_kernel import InventContext, invent_dest_type

    try:
        if is_lossy_coercion(source_type, target_type, dest_db=dest_db):
            return False
        # Create-new's own carrier. The SQL materializer echoes a bare
        # ARRAY/STRUCT/MAP back (no such SQL Server/MySQL/Oracle type), so
        # alone it graded run 1's NVARCHAR(MAX)/JSON/CLOB a custom transform
        # and a sparse rerun stalled at 0.70 (D255).
        expected = {
            str(
                invent_dest_type(source_type, dest_db=dest_db, context=InventContext.CREATE_NEW)
                or ""
            ).strip()
        }
        if not destination_schema_is_sampled(dest_db):
            # Sampled engines have no DDL: the SQL materializer only echoes
            # the source type back there (Redis stores DECIMAL as JSON text).
            expected.add(str(materialize_dest_ddl(dest_db, source_type) or "").strip())
    except Exception:
        return False
    target_logical = _logical_type(target_type)
    if any(e and _logical_type(e) == target_logical for e in expected):
        return True
    if target_logical in {"string", "text"} and any(e and _logical_type(e) == "decimal" for e in expected):
        # Kafka writes its decimal carrier as the exact JSON text and samples
        # it back as VARCHAR: that is run 1's own field, not a cross-family
        # guess (D418). Only that wire: a text field elsewhere (SaaS, object
        # stores, graph, time-series) keeps its review.
        from services.numeric_fit import _EXACT_TEXT_DECIMAL_WIRES
        from services.type_system import _normalize_dest_db

        return _normalize_dest_db(dest_db or "") in _EXACT_TEXT_DECIMAL_WIRES
    return False


#: Engines whose existing-table column types are catalog DDL, not a profile.
_DECLARED_COLUMN_ENGINES = frozenset({
    "postgresql", "mysql", "mariadb", "sqlserver", "oracle", "sqlite",
    "snowflake", "bigquery", "redshift", "duckdb",
    # A Weaviate class declares its property dataTypes (GET /v1/schema): an
    # integer onto the class's text property is stored as its exact text (D285).
    "weaviate",
})


def _is_lossless_text_or_numeric_widening(
    source_type: str, target_type: str, dest_db: str
) -> bool:
    """True for a file/typed value landing on a text or wider numeric column.

    A CSV digit column profiled INTEGER onto an existing TEXT column (zip,
    code, sku), or BOOLEAN onto a numeric one, is the type pair the fidelity
    SSOT already grades ``preserve``. Scoring it "weak or conflicted" (0.55)
    held every exact-name column of such a table for review, so a fresh load
    into an existing table was refused while a rerun of the stored mapping
    passed (D159). The lossy checks still decide: nothing lossy is promoted.
    """
    if not source_type or not target_type:
        return False
    from services.type_system import _normalize_dest_db, is_lossy_coercion

    if _logical_type(target_type) not in {"string", "text", "decimal", "float"}:
        return False
    if _normalize_dest_db(dest_db or "") not in _DECLARED_COLUMN_ENGINES:
        # A document / keyspace sink reports a placeholder ``string`` per
        # column; that is no declared carrier to be confident about.
        return False
    try:
        return not is_lossy_coercion(
            source_type, target_type, dest_db=dest_db, dest_table_exists=True
        )
    except Exception:
        return False


def _json_text_into_json_column(src_logical: str, tgt_logical: str, samples: list[str]) -> bool:
    """Text whose every sampled value parses as JSON, onto a JSON/JSONB column.

    That is the document load itself (``payload`` text onto an existing
    JSONB), not a cross-family guess; text that does not parse stays weak.
    """
    if src_logical not in {"string", "text"} or tgt_logical != "json" or not samples:
        return False
    import json

    try:
        for raw in samples:
            json.loads(raw)
    except (TypeError, ValueError):
        return False
    return True


def own_generated_identifier(source: str, target: str) -> bool:
    """True when ``target`` is the identifier create-new would write for ``source``.

    The same normalizer (``create_new_target_name``): accents transliterated,
    spaces and dashes become underscores, and the name is cut at the engine
    limit. A later run onto that column is the *name* identity, not a fuzzy
    rename (D55). Only when the normalizer changed the name: an identical or
    case-only pair says nothing about who created the table and keeps its
    ordinary scoring. It says nothing about the types either: the pair's type
    path, its carrier and every create-new cap still decide the overall score.
    """
    from services.semantic_mapper import create_new_target_name

    src = (source or "").strip()
    tgt = (target or "").strip()
    generated = create_new_target_name(src)
    if not generated or not tgt or generated == src or tgt.casefold() == src.casefold():
        return False
    return generated.casefold() == tgt.casefold()


def classify_mapping_confidence(
    mapping: dict,
    *,
    source_profile: dict[str, Any] | None = None,
    destination_db_type: str = "",
) -> dict[str, Any]:
    """Return evidence class + calibrated axes (not a single opaque %).

    Axes are independent signals so operators can see *why* the score is high
    or low — mapping fit, transform safety, semantic classification, sample DQ.
    """
    profile = source_profile or {}
    is_identity = bool(
        mapping.get("assignment_strategy") == "identity_passthrough" or mapping.get("create_new")
    )
    src = str(mapping.get("source") or "")
    tgt = str(mapping.get("target") or "")
    src_l = src.lower()
    tgt_l = tgt.lower()
    src_logical = _logical_type(
        str(mapping.get("source_type") or mapping.get("inferred_type") or "")
    )
    tgt_logical = _logical_type(
        str(mapping.get("target_type") or mapping.get("dest_type") or mapping.get("source_type") or "")
    )
    transform = str(mapping.get("transform") or "").strip().lower()
    sanctioned_carrier = _is_dialect_sanctioned_carrier(
        str(mapping.get("source_type") or mapping.get("inferred_type") or ""),
        str(mapping.get("target_type") or mapping.get("dest_type") or ""),
        destination_db_type,
    )
    # The cast onto the carrier DataFlow's own DDL creates (SQLite BOOLEAN →
    # INTEGER) is the create-new write path, not an operator's custom
    # transform. Grading it "custom · sparse" (0.70) blocked run 2 into the
    # table run 1 created at 0.95 (D78).
    has_custom_xf = not sanctioned_carrier and not _is_passthrough_transform(
        transform, src_logical, tgt_logical
    )
    samples = [str(x) for x in (profile.get("samples") or []) if str(x).strip()]
    if not samples and mapping.get("samples"):
        samples = [str(x) for x in mapping["samples"] if str(x).strip()]
    sparse = len(samples) < 3
    # A table DataFlow created holds the *sanitised* names (``First Name`` ->
    # ``First_Name``, ``Café`` -> ``Caf_``). Judging those against the original
    # spelling by underscores alone demoted every such rerun below the
    # confidence floor (D55); the sanitiser's own mapping is the identity.
    from connectors.sql_identifiers import sanitized_spellings

    own_generated = own_generated_identifier(src, tgt)
    name_exact = (
        src_l == tgt_l
        or src_l.replace("_", "") == tgt_l.replace("_", "")
        or tgt_l in sanitized_spellings(src)
        or own_generated
    )
    # VARCHAR onto an unbounded TEXT column is the same text carrier, not a
    # promotion: exact name + compatible type is the exact band (D159).
    src_type_text = str(mapping.get("source_type") or mapping.get("inferred_type") or "")
    tgt_type_text = str(mapping.get("target_type") or mapping.get("dest_type") or "")
    exact_carrier = is_exact_value_carrier(
        src_type_text,
        tgt_type_text,
        destination_db_type,
    ) and transform in {"", "none", "identity", "passthrough"}
    from services.dest_dialect_facts import dest_has_no_uuid_type

    lossless_uuid_wire = bool(
        exact_carrier and dest_has_no_uuid_type(destination_db_type)
    )
    type_same = (
        src_logical == tgt_logical
        or (src_logical, tgt_logical) == ("string", "text")
        or exact_carrier
    )
    safe_promo = (
        (src_logical, tgt_logical) in _SAFE_PROMOTIONS
        or sanctioned_carrier
        or _json_text_into_json_column(src_logical, tgt_logical, samples)
        or (
            not is_identity
            and not type_same
            and _is_lossless_text_or_numeric_widening(
                str(mapping.get("source_type") or mapping.get("inferred_type") or ""),
                str(mapping.get("target_type") or mapping.get("dest_type") or ""),
                destination_db_type,
            )
        )
    )
    structural = src_logical in _STRUCTURAL_LOGICALS and tgt_logical in _STRUCTURAL_LOGICALS
    pattern = float(profile.get("semantic_pattern_score") or 0.0)
    null_rate = float(profile.get("null_rate") or 0.0)

    if is_identity:
        cls = "create_new_projected"
    elif has_custom_xf and sparse:
        cls = "custom_transform_sparse"
    elif structural and not has_custom_xf:
        cls = "structural_json"
    elif name_exact and type_same and not has_custom_xf:
        cls = "exact_name_type"
    elif name_exact and (type_same or safe_promo) and not has_custom_xf:
        cls = "safe_type_promotion"
    elif name_exact and not type_same and not safe_promo and not structural:
        # Exact name but incompatible types — do not look like 99%.
        cls = "weak_or_conflicted"
    elif not name_exact and pattern < 0.5:
        cls = "semantic_inference"
    elif not name_exact:
        cls = "semantic_inference"
    else:
        cls = "safe_type_promotion" if safe_promo else "semantic_inference"

    # Wrong-role demotion: numeric-looking name on text-heavy country/currency fields, etc.
    # Not for an exact-name pair onto a text carrier: whatever the sampled values
    # look like, they land byte for byte in the column of the same name (D159).
    exact_text_pair = name_exact and tgt_logical in _TEXT_TARGET_LOGICALS and (
        type_same or safe_promo
    )
    if not exact_text_pair and profile.get("likely_numeric") and any(
        t in tgt_l for t in ("country", "currency", "status", "state", "city", "email")
    ):
        if cls in {"exact_name_type", "safe_type_promotion"}:
            cls = "weak_or_conflicted"

    anchor = CONFIDENCE_CLASS_ANCHORS[cls]
    # Axes (0–1): independent of the single display percentage.
    mapping_axis = 0.99 if name_exact and (type_same or safe_promo) else (
        0.72 if name_exact else (0.55 if pattern >= 0.5 else 0.40)
    )
    transform_axis = (
        0.95 if structural and not has_custom_xf
        else 0.88 if not has_custom_xf
        else (0.55 if sparse else 0.72)
    )
    # D55: only the name axis knows the destination column is the identifier
    # create-new generated for this source. Mapping, transform and the overall
    # score stay with the type path (a lossy pair onto its own name is still
    # held for review; a create-new projection keeps its cap). Sampled values
    # outrank any name: with pattern evidence the axis is that evidence.
    name_axis = 1.0 if own_generated else (0.85 if name_exact else 0.45)
    semantic_axis = min(1.0, max(0.15, pattern if pattern > 0 else name_axis))
    dq_axis = 0.5 if not samples else max(0.2, min(1.0, 1.0 - null_rate) * min(1.0, len(samples) / 8.0))

    return {
        "confidence_class": cls,
        "confidence_class_label": CONFIDENCE_CLASS_LABELS[cls],
        "type_path_class": str(mapping.get("conversion_class") or ""),
        "exact_carrier": exact_carrier,
        "lossless_uuid_wire": lossless_uuid_wire,
        "type_same_declared": bool(
            str(mapping.get("source_type") or mapping.get("inferred_type") or "").strip()
            and str(mapping.get("target_type") or mapping.get("dest_type") or "").strip()
            and type_same
        ),
        "source_expr": src,
        "semantic_role": str(
            mapping.get("semantic_role")
            or profile.get("semantic_role")
            or ""
        ),
        "anchor": anchor,
        "own_generated_identifier": own_generated,
        "axes": {
            "mapping": round(mapping_axis, 3),
            "transform_safety": round(transform_axis, 3),
            "semantic": round(semantic_axis, 3),
            "data_quality": round(dq_axis, 3),
        },
    }


def apply_confidence_class(
    confidence: float,
    classification: dict[str, Any],
) -> float:
    """Blend raw confidence toward the evidence-class anchor (calibrated bands)."""
    anchor = float(classification.get("anchor") or confidence)
    cls = str(classification.get("confidence_class") or "")
    conf = float(confidence)
    if cls == "create_new_projected":
        conv = str(classification.get("type_path_class") or "").lower()
        expression = "(" in str(classification.get("source_expr") or "")
        same_declared = bool(classification.get("type_same_declared"))
        hard_loss = conv in {"narrowing", "lossy", "incompatible"}
        if classification.get("exact_carrier") and not hard_loss:
            # Native uuid and the 36-char wire are one identity. The old
            # 0.91/0.93 cap left the string carrier above the native type.
            return 1.0
        # Widening is a real capacity change. same_declared must not lift it
        # into the identity band or every create-new score collapses to 0.93.
        if conv in {"widening", "lossless"} and not hard_loss:
            return round(min(0.90, max(conf, 0.86)), 3)
        # round(x*1.18, 2) is a SQL expression classified as a cast and sat
        # under the 0.85 floor (R3-M3). A declared same-type projection is
        # the same case. A real text→numeric cast is not lifted.
        if not hard_loss and (
            conv in {"equivalent", "identity"} or expression or same_declared
        ):
            role = str(classification.get("semantic_role") or "").lower()
            if role in {"categorical", "market_segment"}:
                return round(min(0.88, max(conf, 0.82)), 3)
            return round(min(IDENTITY_PASSTHROUGH_CONF_CAP, max(conf, 0.91)), 3)
        if conv in {"representation", "normalization"}:
            return round(min(0.89, max(conf, 0.82)), 3)
        return round(min(conf, IDENTITY_PASSTHROUGH_CONF_CAP), 3)
    if cls == "exact_name_type":
        # Exact proven pairs should read near-certain, not 0.93.
        return round(min(0.99, max(conf, 0.97, anchor - 0.02)), 3)
    if cls == "safe_type_promotion":
        return round(min(0.98, max(min(conf, 0.97), 0.94)), 3)
    if cls == "structural_json":
        return round(min(0.94, max(min(conf, 0.93), 0.88)), 3)
    if cls == "semantic_inference":
        return round(min(0.82, max(0.55, min(conf, anchor + 0.04))), 3)
    if cls == "custom_transform_sparse":
        return round(min(0.72, max(0.50, min(conf, anchor + 0.04))), 3)
    if cls == "weak_or_conflicted":
        return round(min(0.70, max(0.40, min(conf, anchor + 0.08))), 3)
    return round(min(0.99, max(0.0, conf)), 3)


def score_mapping_pair(
    mapping: dict,
    *,
    source_profile: dict[str, Any] | None = None,
    target_name: str = "",
) -> tuple[float, list[str]]:
    """
    Adjust mapping confidence using cross-field heuristics.
    Returns (delta, notes).
    """
    delta = 0.0
    notes: list[str] = []
    src = mapping.get("source", "")
    tgt = (target_name or mapping.get("target", "")).lower()
    src_lower = src.lower()
    profile = source_profile or {}
    is_identity = mapping.get("assignment_strategy") == "identity_passthrough" or mapping.get("create_new")
    tgt_type = str(mapping.get("target_type") or mapping.get("dest_type") or "").upper()
    src_type = str(mapping.get("source_type") or mapping.get("inferred_type") or "").upper()

    # Semantic role alignment boosts
    if profile.get("likely_email") and ("email" in tgt or "mail" in tgt):
        delta += 0.05
        notes.append("email pattern aligned")
    elif profile.get("likely_email") and "email" not in tgt and "mail" not in tgt:
        # VARCHAR/STRING is a valid physical home for email on Snowflake etc.
        # Frame as PII/semantic classification, not a type-mismatch defect.
        if _is_string_type(tgt_type):
            notes.append(
                "email-like values (PII) — choose Mask / hash / tokenize / preserve; "
                "VARCHAR is a valid physical type"
            )
        else:
            delta -= 0.08
            notes.append("email-like source mapped to non-string target")

    if profile.get("likely_uuid") and ("uuid" in tgt or tgt.endswith("_id") or tgt == "id"):
        delta += 0.04
        notes.append("uuid pattern aligned")
    elif profile.get("likely_uuid") and not (tgt.endswith("_id") or tgt == "id"):
        delta -= 0.06
        notes.append("uuid-like values on non-id target")

    if profile.get("likely_identifier") and (tgt.endswith("_id") or tgt == "id" or "key" in tgt):
        delta += 0.04
        notes.append("high-cardinality identifier aligned")

    if profile.get("likely_numeric") and any(k in tgt for k in ("amount", "qty", "count", "total", "price")):
        delta += 0.03
        notes.append("numeric samples on numeric target")

    if profile.get("likely_phone") and ("phone" in tgt or "mobile" in tgt or "tel" in tgt):
        delta += 0.04
        notes.append("phone pattern aligned")

    # Temporal gate is type-aware: TIMESTAMP→TIMESTAMP must not warn even when
    # the target name lacks date/time tokens (e.g. last_login TIMESTAMP).
    if profile.get("likely_date"):
        if _target_is_temporal(tgt, tgt_type):
            delta += 0.04
            notes.append("date-like source aligned to temporal target")
        else:
            delta -= 0.03
            notes.append("date-like source mapped to non-temporal target")

    if profile.get("likely_boolean") and any(k in tgt for k in ("flag", "is_", "active", "enabled", "verified")):
        delta += 0.03
        notes.append("boolean pattern aligned")

    # Name token overlap without full semantic match
    src_tokens = set(re.split(r"[_\s-]+", src_lower))
    tgt_tokens = set(re.split(r"[_\s-]+", tgt))
    overlap = src_tokens & tgt_tokens - {"", "id", "code", "num", "no", "number"}
    if overlap and float(mapping.get("confidence", 0)) < 0.8:
        delta += min(0.03 * len(overlap), 0.06)

    # Strong exact / normalized-name match boost — skip for create-new identity
    # passthrough so we do not inflate "will CREATE" into 0.99.
    if not is_identity:
        if src_lower == tgt:
            delta += 0.75
        elif src_lower in tgt or tgt in src_lower:
            delta += 0.45
        elif overlap and float(mapping.get("confidence", 0)) < 0.7:
            delta += 0.25

    # String enum → BOOLEAN is a common false positive (status=active/invalidated).
    # Apply AFTER name boost so exact-name matches cannot hide the type conflict.
    samples = [str(x).strip() for x in (profile.get("samples") or []) if str(x).strip()]
    if not samples and profile.get("sample_values"):
        samples = [str(x).strip() for x in profile["sample_values"] if str(x).strip()]
    distinct = {s.lower() for s in samples}
    looks_enum = len(distinct) > 2 or any(
        s not in CANONICAL_BOOLEAN_TOKENS for s in distinct
    )
    if looks_enum and ("BOOL" in tgt_type or tgt_type == "BOOLEAN" or "bool" in tgt):
        delta -= 0.85
        notes.append(
            "string enum cannot map cleanly to BOOLEAN — use VARCHAR on new tables; "
            "for existing BOOLEAN columns remap or ALTER (mapping Widen is not DDL)"
        )
    elif looks_enum and "BOOL" in src_type:
        delta -= 0.5
        notes.append("source typed BOOLEAN but samples look like a string enum — widen to VARCHAR")

    return delta, notes


def refine_mappings_with_quality(
    mappings: list[dict],
    *,
    source_schemas: list[dict] | None = None,
    destination_db_type: str = "",
) -> list[dict]:
    """Apply cross-field quality scoring to each mapping."""
    src_by_name = {s["name"]: s for s in (source_schemas or [])}
    profile_cache: dict[str, dict[str, Any]] = {}
    refined: list[dict] = []
    for m in mappings:
        src_name = m["source"]
        if src_name not in profile_cache:
            src = src_by_name.get(src_name, {})
            samples = [str(x) for x in (src.get("samples") or [])]
            profile_cache[src_name] = merge_column_profile(
                analyze_column_profile(src_name, samples),
                schema_row=src,
            )
        profile = profile_cache[src_name]

        delta, notes = score_mapping_pair(m, source_profile=profile)
        out = dict(m)
        if not out.get("semantic_role"):
            from services.semantic_analyzer import analyze_column

            schema_row = src_by_name.get(src_name, {})
            analyzed = analyze_column(
                src_name,
                str(out.get("source_type") or schema_row.get("inferred_type") or "VARCHAR"),
                [str(x) for x in (schema_row.get("samples") or [])],
            )
            out["semantic_role"] = analyzed.get("semantic_role")
        if not out.get("conversion_class") and out.get("source_type") and (
            out.get("target_type") or out.get("dest_type")
        ):
            from services.conversion_contract import classify_conversion

            out["conversion_class"] = classify_conversion(
                str(out.get("source_type") or out.get("inferred_type") or ""),
                str(out.get("target_type") or out.get("dest_type") or ""),
                dest_db=destination_db_type,
                transform=str(out.get("transform") or "none"),
            ).get("conversion_class")
        conf = min(0.99, max(0.0, float(m.get("confidence", 0.0)) + delta))
        classification = classify_mapping_confidence(
            out,
            source_profile=profile,
            destination_db_type=destination_db_type,
        )
        conf = apply_confidence_class(conf, classification)
        out["confidence"] = round(conf, 3)
        out["confidence_class"] = classification["confidence_class"]
        out["confidence_class_label"] = classification["confidence_class_label"]
        out["confidence_axes"] = classification["axes"]
        if notes:
            reason = m.get("reasoning", "")
            tag = f"quality: {', '.join(notes[:2])}"
            if tag.lower() not in reason.lower():
                out["reasoning"] = f"{reason} · {tag}".strip(" ·")
        if delta < -0.05 or classification["confidence_class"] in {
            "weak_or_conflicted",
            "custom_transform_sparse",
            "semantic_inference",
        }:
            if classification["confidence_class"] != "create_new_projected":
                out["requires_review"] = True
        if classification["confidence_class"] in {"weak_or_conflicted", "custom_transform_sparse"}:
            out["requires_review"] = True
        out["column_profile"] = column_profile_for_map(profile)
        refined.append(out)
    return refined


def detect_cross_field_issues(
    mappings: list[dict],
    source_schemas: list[dict] | None = None,
) -> list[str]:
    """Flag inconsistent mapping sets (e.g. two sources → same id target with different profiles)."""
    issues: list[str] = []
    src_by_name = {s["name"]: s for s in (source_schemas or [])}
    profile_cache: dict[str, dict[str, Any]] = {}
    by_target: dict[str, list[dict]] = {}
    for m in mappings:
        by_target.setdefault(m["target"].lower(), []).append(m)

    for tgt, group in by_target.items():
        if len(group) < 2:
            continue
        id_like = []
        for m in group:
            src_name = m["source"]
            if src_name not in profile_cache:
                src = src_by_name.get(src_name, {})
                profile_cache[src_name] = analyze_column_profile(
                    src_name,
                    [str(x) for x in (src.get("samples") or [])],
                )
            prof = profile_cache[src_name]
            if prof.get("likely_identifier"):
                id_like.append(src_name)
        if len(id_like) >= 2:
            issues.append(
                f"Multiple identifier-like sources mapped to '{tgt}': {', '.join(id_like)}"
            )

    emails = [m for m in mappings if "email" in m["target"].lower()]
    if len(emails) > 1:
        issues.append(f"Multiple sources mapped to email fields: {', '.join(m['source'] for m in emails)}")

    for m in mappings:
        src_name = m.get("source") or ""
        if src_name not in profile_cache:
            src = src_by_name.get(src_name, {})
            profile_cache[src_name] = analyze_column_profile(
                src_name,
                [str(x) for x in (src.get("samples") or [])],
            )
        prof = profile_cache[src_name]
        samples = [str(x).strip().lower() for x in (prof.get("samples") or []) if str(x).strip()]
        tgt_type = str(m.get("target_type") or "").upper()
        if not samples:
            continue
        if any(s not in CANONICAL_BOOLEAN_TOKENS for s in samples) and (
            "BOOL" in tgt_type or "bool" in (m.get("target") or "").lower()
        ):
            issues.append(
                f"'{src_name}' looks like a string enum (e.g. {', '.join(sorted(set(samples))[:4])}) "
                f"but target '{m.get('target')}' is BOOLEAN — for a new table use VARCHAR; "
                f"for an existing table remap or widen the column."
            )

    return issues
