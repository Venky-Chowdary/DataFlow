"""Multi-agent mapping pipeline — plan Part 0A agent architecture."""

from __future__ import annotations

import logging
import re

from services.data_profiler import UNTYPED_TEXT_LOGICALS as _UNTYPED_TEXT_LOGICALS
from services.semantic_mapper import map_columns
from services.shape_contract import (
    DEST_TYPE_UNREAD_REASON,
    FIDELITY_DEST_TYPE_UNREAD,
)
from services.transform_engine import (
    infer_transform_for_mapping,
    samples_are_auto_ambiguous_dates,
)
from services.decision_kernel import (
    create_new_mapping_target_type,
    ddl_type,
    materialize_dest_ddl,
    normalize_logical_type,
    refuse_create_new_numeric_collapse,
)
from services.type_system import ddl_carrier_type, destination_carriers_are_inferred

logger = logging.getLogger("datawrap.mapping")

CONFIDENCE_FLOOR = 0.72
# Untyped VARCHAR with no samples — refuse inflated confidence (thin SaaS / failed introspect).
_UNTYPED_VARCHAR_CONF_CAP = 0.78

# Lattice temporal aliases Map must not ship as dest ``target_type`` when a
# dialect spells a different catalog DDL (MySQL DATETIME(6), SQL Server
# DATETIME2(6)). VARCHAR COLLATE / INT4 are not in this set on purpose.
_LATTICE_TEMPORAL_MARKERS = (
    "TIMESTAMP_NTZ",
    "TIMESTAMPTZ",
    "TIMESTAMP_TZ",
    "TIMESTAMP_LTZ",
    "TIMESTAMP_WITH_TIME_ZONE",
    "TIMESTAMP_WITHOUT_TIME_ZONE",
)


def _legalize_existing_timestamp_target_type(dest_db: str, tgt_type: str) -> str:
    """Existing dest: lattice temporal aliases become catalog DDL.

    Destination introspect already restores BigQuery ``DATETIME`` via
    ``declared_type`` + ``logical_translated``. Match-existing Map must do the
    same when Studio still hands the pipeline a lattice ``TIMESTAMP_NTZ(6)``
    inferred type — otherwise ``stamp_additive_mapping_types`` rebinds
    ``target_type`` to the lattice live carrier and the API disagrees with UI.
    """
    token = str(tgt_type or "").strip()
    if not dest_db or not token:
        return token
    compact = token.upper().replace(" ", "_")
    if not any(marker in compact for marker in _LATTICE_TEMPORAL_MARKERS):
        return token
    physical = materialize_dest_ddl(dest_db, token)
    return str(physical).strip() if physical else token


def _dest_schema_physical_type(schema_row: dict, dest_db: str) -> str:
    """Catalog DDL for a dest column: declared/native first, then legalized lattice."""
    raw = str(
        schema_row.get("declared_type")
        or schema_row.get("native_type")
        or schema_row.get("inferred_type")
        or ""
    ).strip()
    return _legalize_existing_timestamp_target_type(dest_db, raw)


# When the destination schema is generic or unknown, create-new columns should
# inherit the typed transform's logical type instead of staying as VARCHAR/text.
_TYPED_TRANSFORM_TARGET_TYPE: dict[str, str] = {
    "integer": "INTEGER",
    "decimal": "DECIMAL",
    "boolean": "BOOLEAN",
    "date": "DATE",
    "datetime": "DATETIME",
    "time": "TIME",
    "json": "JSON",
    "binary": "BINARY",
    "uuid": "UUID",
    "currency": "DECIMAL",
    "percentage": "DECIMAL",
}


def _canonicalize_schema_rows(schemas: list[dict] | None) -> list[dict] | None:
    """Prefer native_type / parametric carriers over collapsed VARCHAR labels.

    Also drops NULL wire sentinels from the sample evidence: an all-NULL
    ``DECIMAL(7,3)`` column arrived carrying ``__DF_SQL_NULL__`` strings, which
    read as non-numeric text and made Map invent a lossy ``<col>_text``
    LONGTEXT destination instead of honouring the declared numeric type.
    """
    from services.value_serializer import evidence_samples, is_null_evidence

    if not schemas:
        return schemas
    out: list[dict] = []
    for s in schemas:
        raw_samples = list(s.get("samples") or [])
        observed = None
        if raw_samples:
            nulls = sum(1 for value in raw_samples if is_null_evidence(value))
            observed = round(nulls / len(raw_samples), 3)
        raw = s.get("native_type") or s.get("inferred_type") or "VARCHAR"
        # ddl_carrier_type answers the CREATE question (INTEGER → BIGINT).
        # Mapping / lossy-check must keep the source's own carrier — otherwise
        # INTEGER → existing INT4 is billed as a BIGINT narrowing and G4 blocks
        # a path stamp_mapping_fidelity later grades preserve.
        carrier = _reported_source_carrier(str(raw), ddl_carrier_type(str(raw)))
        stamped = s.get("null_rate")
        # A later profiler pass sees only the non-null evidence and reports
        # 0.0. Keep the rate counted before that strip when the schema row
        # has not already recorded a higher one.
        if observed is not None and (stamped is None or float(stamped or 0) == 0.0):
            stamped = observed
        out.append({
            **s,
            "inferred_type": carrier,
            "samples": evidence_samples(s.get("samples")),
            **({} if stamped is None else {"null_rate": stamped}),
        })
    return out


def _stamp_create_new_type_risks(
    mappings: list[dict],
    *,
    destination_db_type: str = "",
    dest_table_exists: bool | None = None,
    source_db_type: str = "",
    source_samples: dict[str, list] | None = None,
) -> list[dict]:
    """Annotate create-new mappings with cross-dialect precision/width risk.

    Competitors often hide create-new type loss until write time. We surface it
    on the mapping so Map / Validate / Pilot all see the same risk chip. The
    samples are the population the risk is judged on, as G3 judges it.
    """
    from services.create_new_risk_stamp import apply_create_new_risk_stamps

    return apply_create_new_risk_stamps(
        mappings,
        destination_db_type,
        source_samples=source_samples,
        dest_table_exists=dest_table_exists,
        source_db_type=source_db_type,
    )


def _connector_declared_columns(source_db_type: str) -> frozenset[str]:
    """Columns a schemaless connector types itself (Kafka's broker envelope)."""
    from services.copy_kafka_common import kafka_family_name

    if kafka_family_name(source_db_type or "") != "kafka":
        return frozenset()
    from connectors.kafka_debezium_bridge import KAFKA_ENVELOPE_TYPES

    return frozenset(KAFKA_ENVELOPE_TYPES)


def _observed_all_null(schema_row: dict) -> bool:
    """The column was sampled and every sampled value was NULL."""
    try:
        return float(schema_row.get("null_rate")) >= 1.0
    except (TypeError, ValueError):
        return False


def _same_named(mapping: dict) -> bool:
    """Source and target are the same column name (as DataFlow's DDL spells it)."""
    from connectors.sql_identifiers import sanitize_identifier

    src = str(mapping.get("source") or "").strip()
    tgt = str(mapping.get("target") or "").strip()
    if not src or not tgt:
        return False
    return src.casefold() == tgt.casefold() or sanitize_identifier(src).casefold() == tgt.casefold()


def _demote_untyped_varchar_confidence(
    mappings: list[dict],
    *,
    source_schemas: list[dict] | None,
    source_types_authoritative: bool = False,
    declared_columns: frozenset[str] = frozenset(),
) -> list[dict]:
    """Cap confidence when Map only has bare VARCHAR and zero samples.

    A catalog-declared type is evidence in its own right: an all-NULL
    ``TEXT`` column matched by name onto a text destination column was capped
    to 0.78 and blocked Execute at the confidence floor, while the identical
    column on a create-new route mapped at 0.95. The cap is for sources whose
    VARCHAR is a placeholder (thin SaaS / failed introspect), so it only
    applies when the declared type is unproven or the target is not text.
    ``declared_columns`` are columns the connector types itself even though
    the source is schemaless (a Kafka message without a key is an all-NULL
    ``_kafka_key``, not an unknown one — D151).

    A column that was sampled and held NULL in every sampled row is not an
    unknown placeholder either: it was observed, and NULL onto a text target
    loses nothing whatever the type turns out to be. An incremental Kafka run
    maps on the few messages it reads; one whose field was ``null`` in all of
    them was capped under the Map floor and the run loaded 0 rows (D151, the
    cap the envelope exemption above had answered only for ``_kafka_key``).
    """
    by_name = {s["name"]: s for s in (source_schemas or [])}
    text_logicals = {"string", "text", "varchar", "unknown"}
    refined: list[dict] = []
    for m in mappings:
        out = dict(m)
        src = by_name.get(m.get("source") or "", {})
        src_type = str(out.get("source_type") or src.get("inferred_type") or "VARCHAR")
        samples = src.get("samples") or []
        logical = normalize_logical_type(src_type)
        target_logical = normalize_logical_type(str(out.get("target_type") or ""))
        catalog_typed = (
            source_types_authoritative or str(m.get("source") or "") in declared_columns
        ) and logical != "unknown"
        if catalog_typed and target_logical in text_logicals:
            refined.append(out)
            continue
        if target_logical in {"string", "text", "varchar"} and (
            _observed_all_null(src) or _same_named(out)
        ):
            # NULL onto text loses nothing; nor does any value onto a text
            # column of the same name: missing samples say nothing about the
            # pair (D159, "ambiguous mapping name->name (gap 0.94)").
            refined.append(out)
            continue
        if logical in text_logicals and not samples:
            conf = min(float(out.get("confidence") or 0), _UNTYPED_VARCHAR_CONF_CAP)
            out["confidence"] = round(conf, 3)
            out["requires_review"] = True
            reason = str(out.get("reasoning") or "")
            note = "weak type evidence (VARCHAR, no samples)"
            if note not in reason.lower():
                out["reasoning"] = f"{reason} · {note}".strip(" ·")
        refined.append(out)
    return refined


_VALUE_REWRITING_TRANSFORMS = frozenset({"trim", "trim_id", "upper", "lower", "uuid"})

# One text family. ``normalize_logical_type`` answers VARCHAR → "string" and
# TEXT → "text", which is the right distinction for width contracts and the
# wrong one for "is this the same carrier": a VARCHAR source landing in the
# TEXT column this run CREATEs for it is a byte copy, not a family change.
_TEXT_CARRIER_LOGICALS = frozenset({"string", "text", "varchar", "char"})


def _passthrough_identity_transform(
    transform: str,
    *,
    strategy: str,
    create_new: bool,
    user_override: bool,
    src_type: str,
    tgt_type: str,
    source: str = "",
    target: str = "",
) -> str:
    """Drop name-triggered value rewrites on identity create-new mappings.

    ``infer_transform_for_mapping`` stamps ``trim_id`` for any target whose name
    ends in ``id``, so copying a table into a table DataFlow itself creates
    rewrote every ``_id`` / ``uid`` / ``userId`` value. That is a mutation the
    operator never asked for: it marks the mapping fidelity ``mutate``, drops
    confidence to 0.70 and blocks G4 — a create-new identity column is a
    byte-exact copy. Type-driven transforms (decimal, date, json) are untouched;
    an operator who wants Trim still chooses it explicitly.

    Same-name pairs on an *existing* destination are identity too: run 2 of a
    route the first run created flips strategy to match-existing, and a
    name-triggered rewrite on PK / cursor / FK columns silently mutates
    identity values and the checkpoint contract (QA T10).
    """
    if (
        transform in {"datetime", "date", "time"}
        and not user_override
        and not create_new
        and strategy not in {"identity_passthrough", "create_compatible_new"}
    ):
        # Date-looking text in a text column of an existing table (``note``,
        # ``long_txt``) stays text: the sample-inferred datetime parse made a
        # "custom transform" and held the exact-name column at G4 (D159).
        try:
            if (
                normalize_logical_type(src_type) in _TEXT_CARRIER_LOGICALS
                and normalize_logical_type(tgt_type) in _TEXT_CARRIER_LOGICALS
            ):
                return "none"
        except Exception:
            return transform
    if user_override or transform not in _VALUE_REWRITING_TRANSFORMS:
        return transform
    identity_named = bool(source) and bool(target) and (
        _normalize_col_token(source) == _normalize_col_token(target)
    )
    if not (
        create_new
        or strategy in {"identity_passthrough", "create_compatible_new"}
        or identity_named
    ):
        return transform
    try:
        src_logical = normalize_logical_type(src_type)
        tgt_logical = normalize_logical_type(tgt_type)
    except Exception:
        return transform
    same_family = src_logical == tgt_logical or (
        src_logical in _TEXT_CARRIER_LOGICALS and tgt_logical in _TEXT_CARRIER_LOGICALS
    )
    if not same_family and src_logical == "objectid":
        # An ObjectId's defined text carrier is its 24 hex characters
        # (VARCHAR(24) / CHAR(24) / TEXT). Landing ``_id`` there is a byte copy,
        # not a family change: keeping ``trim_id`` graded it ``mutate`` at 0.70
        # and held every Mongo collection at G4 (D197).
        from services.type_system import specialty_wire_preserves_value

        same_family = tgt_logical in _TEXT_CARRIER_LOGICALS and bool(
            specialty_wire_preserves_value("OBJECTID", tgt_type)
        )
    if not same_family and src_logical == "uuid":
        # A UUID's defined text carrier is its canonical 36 characters
        # (CHAR(36) on MySQL/MariaDB, VARCHAR2(36) on Oracle). The driver
        # already renders that text, so the name-triggered ``uuid`` rewrite on
        # a byte copy graded it ``mutate`` at 0.70 and held every PostgreSQL
        # UUID -> MySQL create-new at G4 (QA MySQL D6).
        from services.type_system import uuid_capacity_string_carrier

        same_family = tgt_logical in _TEXT_CARRIER_LOGICALS and bool(
            uuid_capacity_string_carrier(tgt_type)
        )
    return "none" if same_family else transform


def _reported_source_carrier(declared: str, invent_carrier: str) -> str:
    """The source's own carrier, not the create-new invent widened from it.

    ``ddl_carrier_type`` answers the CREATE question — "which carrier is never
    narrower than this one?" — so an ambiguous ``INTEGER`` / ``INT`` widens to
    ``BIGINT``. That is the right invent and the wrong *report*: Map recomputes
    carrier fidelity client-side from ``source_type``, so an INTEGER source
    landing in an existing ``INT4`` column read back as a ``BIGINT → INT4``
    narrowing and demanded a Risk Contract for a path this same engine graded
    ``preserve``. Only the ambiguous-width integer widening is undone; every
    other carrier (DECIMAL(p,s), specialty, temporal) keeps its canonical form.
    """
    from services.type_system import (
        integer_bit_width,
        is_bitstring_carrier,
        strip_identity_qualifier,
    )

    if not declared or not invent_carrier:
        return invent_carrier
    if is_bitstring_carrier(declared) and not is_bitstring_carrier(invent_carrier):
        # BIT(8) canonicalises to bare BINARY, but the writer creates the
        # bitstring's own text carrier (SQLite VARCHAR(8)). Reporting BINARY
        # graded run 2's BINARY → VARCHAR(8) on DataFlow's own column as a lossy
        # pair (D78).
        return strip_identity_qualifier(declared).strip() or invent_carrier
    if normalize_logical_type(declared) != normalize_logical_type(invent_carrier):
        return invent_carrier
    if normalize_logical_type(declared) != "integer":
        return invent_carrier
    if integer_bit_width(declared) is not None:
        # The source named its own width (INT4 / SMALLINT / BIGINT) — canonical.
        return invent_carrier
    return strip_identity_qualifier(declared).strip() or invent_carrier


#: Parses that accept any scalar by wrapping it: a 100% sample parse rate
#: through them proves nothing about fit (``json`` makes "alpha" the JSON
#: string "alpha").
_WRAPPING_PARSES = frozenset({"json"})


def _parse_proves_the_pair(row: dict) -> bool:
    """True when the measured values prove a same-name cross-type pair fits.

    Either the quality class already reads the pair as exact / a safe
    promotion (JSON documents onto JSONB), or the write goes through a strict
    typed parse (``decimal``, ``integer``, ``date``, ...) that every sampled
    value passed. Plain words onto an existing JSONB column pass the ``json``
    parse only because it wraps them; that pair stays under the floor for the
    operator to confirm (D159).
    """
    if str(row.get("confidence_class") or "") in {"exact_name_type", "safe_type_promotion"}:
        return True
    transform = str(row.get("transform") or "none").strip().lower()
    if transform in _WRAPPING_PARSES or transform not in _TYPED_TRANSFORM_TARGET_TYPE:
        return False
    try:
        return float(row.get("sample_parse_rate") or 0.0) >= 0.9
    except (TypeError, ValueError):
        return False


def _reconcile_preserve_lossy_review(mappings: list[dict]) -> list[dict]:
    """A preserve verdict is not a lossy type pair.

    The mapper used to stamp ``requires_review`` from a CREATE-widened
    INTEGER→BIGINT vs existing INT4, then the fidelity owner graded the
    reported INTEGER→INT4 path ``preserve``. Validate G4 then blocked
    first-pass Studio (no ``user_override``) on a pair Approve eligible
    only existed to click through. Fidelity is the type-path SSOT: drop
    the leftover lossy review when the verdict says the write is lossless.
    False-friend / create-new / score-gap review kinds are untouched.
    """
    from services.semantic_mapper import (
        REVIEW_KIND_LOSSY,
        _stamp_review_kinds,
        name_identical,
    )

    out: list[dict] = []
    for m in mappings:
        row = dict(m)
        fid = str(row.get("fidelity") or "").strip().lower()
        reason = str(row.get("reasoning") or "")
        if (
            fid in {"preserve", "lossless", "normalizing"}
            and not row.get("type_narrowing")
            and row.get("requires_review")
            and "lossy type pair" in reason.lower()
            and str(row.get("review_kind") or "") in {"", REVIEW_KIND_LOSSY}
        ):
            row["requires_review"] = False
            cleaned = (
                reason.replace(" · lossy type pair", "")
                .replace("lossy type pair · ", "")
                .replace("lossy type pair", "")
                .strip(" ·")
            )
            row["reasoning"] = cleaned
            row.pop("review_kind", None)
            if name_identical(
                str(row.get("source") or ""), str(row.get("target") or "")
            ) and _parse_proves_the_pair(row):
                # The lossy-pair demotion that capped this same-name mapping at
                # 0.63 was graded on the declared types alone; the fidelity
                # owner just measured the values and found the write lossless.
                # Identity is not in doubt, so the demotion goes with the
                # review. Leaving it parked TEXT -> NUMERIC amt/qty under the
                # floor after every signed contract and in lenient mode (D26).
                exact_type = normalize_logical_type(
                    str(row.get("source_type") or "")
                ) == normalize_logical_type(str(row.get("target_type") or ""))
                row["confidence"] = max(
                    float(row.get("confidence") or 0.0), 0.99 if exact_type else 0.97
                )
                from services.mapping_quality import CONFIDENCE_CLASS_LABELS

                row["confidence_class"] = (
                    "exact_name_type" if exact_type else "safe_type_promotion"
                )
                row["confidence_class_label"] = CONFIDENCE_CLASS_LABELS[
                    row["confidence_class"]
                ]
        out.append(row)
    return _stamp_review_kinds(out)


def classify_format(source_columns: list[str], file_format: str | None = None) -> dict:
    from services.domain_profiles import detect_data_domain
    from services.semantic_analyzer import analyze_column

    domain_profile = detect_data_domain(source_columns)

    semantic_hits = 0
    for col in source_columns[:12]:
        analyzed = analyze_column(col, "VARCHAR", [])
        if analyzed.get("detection_source") != "unknown":
            semantic_hits += 1

    hints = [c.upper() for c in source_columns[:8]]
    payment_tokens = {
        "AMT", "PAY_AMT", "PAY_AMOUNT", "PAYMENT_AMOUNT",
        "PAYMENT", "PAY", "PMT", "PYMT",
        "TXN_AMT", "TRANSACTION_AMOUNT",
        "TXN_DT", "TRANSACTION_DATE", "PAY_DATE", "PAYMENT_DATE",
        "PAY_DT", "VALUE_DATE", "DTPMT",
        "CUST_ID", "ACCT_NO", "REF_NO", "CCY", "CURRENCY", "CURRENCY_CODE",
        "PAYMENT_ID", "MERCHANT_ID", "PAYER_ID", "BENEFICIARY_ACCOUNT",
    }
    overlap = len(set(hints) & payment_tokens)

    if overlap >= 2:
        fmt = "payment_feed"
        confidence = min(0.95, 0.75 + overlap * 0.05)
    elif domain_profile["domain"] != "general" and domain_profile["confidence"] >= 0.4:
        fmt = f"{domain_profile['domain']}_feed"
        confidence = domain_profile["confidence"]
    elif semantic_hits >= max(2, len(source_columns[:8]) // 2):
        fmt = "semantic_tabular"
        confidence = min(0.92, 0.7 + semantic_hits * 0.04)
    elif file_format:
        fmt = file_format
        confidence = 0.78
    else:
        fmt = "generic_tabular"
        confidence = 0.72

    return {
        "format": fmt,
        "confidence": confidence,
        "agent": "FormatClassifierAgent",
        "semantic_hits": semantic_hits,
        "domain": domain_profile,
    }


def enrich_columns(source_columns: list[str], source_schemas: list[dict] | None = None) -> dict[str, str]:
    from services.semantic_analyzer import analyze_column

    enrichments: dict[str, str] = {}
    schema_by_name = {s["name"]: s for s in (source_schemas or [])}

    for col in source_columns:
        schema = schema_by_name.get(col, {"name": col, "inferred_type": "VARCHAR", "samples": []})
        analyzed = analyze_column(schema["name"], schema.get("inferred_type", "VARCHAR"), schema.get("samples", []))
        enrichments[col] = analyzed["description"]
    return enrichments


def generate_transforms(
    mappings: list[dict],
    *,
    schema_by_name: dict | None = None,
    target_by_name: dict | None = None,
) -> list[dict]:
    """TransformCodegenAgent — logical transform hints aligned with dry-run engine."""
    schema_by_name = schema_by_name or {}
    target_by_name = target_by_name or {}
    transforms: list[dict] = []
    for m in mappings:
        src_type = schema_by_name.get(m["source"], {}).get("inferred_type", "VARCHAR")
        tgt_type = target_by_name.get(m["target"], {}).get("inferred_type")
        logical = m.get("transform") or infer_transform_for_mapping(
            m["source"], m["target"], src_type, tgt_type
        )
        transforms.append(
            {
                "source": m["source"],
                "target": m["target"],
                "transform": logical,
                "agent": "TransformCodegenAgent",
            }
        )
    return transforms


def _normalize_col_token(name: str) -> str:
    # Preserve leading/trailing underscores so columns like `id` and `_id`
    # are not entailed to the same target column.
    return re.sub(r"[\s-]+", "_", name.strip().lower()).strip()


def _column_entailed(candidate: str, target: str) -> bool:
    """True when candidate target plausibly maps to a known destination column."""
    c = _normalize_col_token(candidate)
    t = _normalize_col_token(target)
    if c == t:
        return True
    c_parts = [p for p in c.split("_") if p]
    t_parts = [p for p in t.split("_") if p]
    if not c_parts or not t_parts:
        return False
    if len(c_parts) == 1 and len(t_parts) > 1:
        return False
    if len(t_parts) == 1 and len(c_parts) > 1:
        return t_parts[0] in c_parts
    return set(c_parts) == set(t_parts)


def _is_create_new_mapping(m: dict) -> bool:
    if m.get("create_new"):
        return True
    strategy = str(m.get("assignment_strategy") or "")
    return strategy in {"create_compatible_new", "identity_passthrough"}


def _repair_unparseable_numeric_targets(
    mappings: list[dict],
    *,
    source_schemas: list[dict] | None,
    target_schemas: list[dict] | None,
    destination_db_type: str = "",
    destination_table_exists: bool | None = None,
    source_db_type: str = "",
) -> list[dict]:
    """Rewrite hex/ObjectId → NUMBER/INTEGER mappings to create-new VARCHAR.

    Studio was proposing ``_id`` → ``id`` NUMBER(38,0) when Mongo introspect
    lacked samples; Validate then correctly blocked. Even with a typed dest
    ``id``, non-numeric samples must never stay on that column.
    """
    from services.semantic_mapper import name_identical

    from services.schema_inference import samples_fit_logical_type

    # Typed database extracts render numbers in wire form (``150.345``), which
    # Auto's lone-3-digit-group ambiguity refuses — the same pin the profile
    # pass above already takes for ``renders_typed_wire_values`` sources. A
    # CSV's ``1.234`` stays ambiguous; a NUMERIC(10,3) cell never is.
    wire_token = None
    if source_db_type:
        from src.transfer.connector_capabilities import renders_typed_wire_values
        from services.transform_engine import (
            NUMBER_LOCALE_WIRE,
            _active_number_locale,
            reset_active_number_locale,
            set_active_number_locale,
        )

        if renders_typed_wire_values(source_db_type) and not _active_number_locale():
            wire_token = set_active_number_locale(NUMBER_LOCALE_WIRE)

    from services.value_serializer import evidence_text

    def _fits(samples: list[str], lt: str, field_name: str) -> bool:
        return samples_fit_logical_type(samples, lt, field_name=field_name)

    src_by = {s["name"]: s for s in (source_schemas or [])}
    tgt_by = {s["name"]: s for s in (target_schemas or [])}
    taken = {str(m.get("target") or "").lower() for m in mappings}
    for t in tgt_by:
        taken.add(t.lower())
    out: list[dict] = []
    try:
        for m in mappings:
            src = str(m.get("source") or "")
            tgt = str(m.get("target") or "")
            samples = [
                evidence_text(x)
                for x in (src_by.get(src, {}).get("samples") or [])[:8]
                if str(x).strip()
            ]
            tgt_type = str(
                m.get("target_type")
                or tgt_by.get(tgt, {}).get("inferred_type")
                or ""
            )
            logical = normalize_logical_type(tgt_type)
            src_logical = normalize_logical_type(
                src_by.get(src, {}).get("inferred_type") or m.get("source_type") or ""
            )
            if (
                samples
                and len(samples) >= 2
                and logical in {"integer", "decimal"}
                # A column declared numeric by the source catalog (or inferred so)
                # can only render numeric samples — a wire-shaped scale-3 fraction
                # like ``150.345`` reads Auto-ambiguous to the fit check and was
                # diverted into a TEXT carrier (DEF-C-009 / ACC-03), producing a
                # self-inflicted DECIMAL→TEXT fidelity-collapse block. Non-numeric
                # sample evidence only exists on untyped / file columns.
                and src_logical not in {"integer", "decimal", "float"}
                and not _fits(samples, tgt_type or "INTEGER", src)
                # Only values that are not numbers at all belong in a text column.
                # Values that are numeric but exceed the declared width are a widen /
                # fidelity decision owned by schema drift and preflight — inventing a
                # text twin there left the destination's real numeric column NULL for
                # every row.
                and not _fits(samples, "DECIMAL", src)
            ):
                dest_db = (destination_db_type or "").strip().lower()
                dest_native = ddl_type(dest_db, "VARCHAR") if dest_db else "VARCHAR"
                candidate = src.strip() or tgt
                # A create-new proposal's target is not a column that exists on the
                # destination, even when Map lists it in ``target_schemas``.
                existing_dest_column = (
                    destination_table_exists is not False
                    and not _is_create_new_mapping(m)
                    and tgt.lower() in {t.lower() for t in tgt_by}
                )
                if existing_dest_column and name_identical(src, tgt):
                    # The destination already has this column. A non-numeric
                    # sample is a row to quarantine, not a reason to ADD a
                    # ``qty_text`` twin beside ``qty INTEGER`` (R4-D08).
                    out.append(m)
                    continue
                if not existing_dest_column:
                    # Nothing to sit beside: the column is created by this run, so
                    # widen its own type instead of inventing a ``*_text`` twin the
                    # operator never named.
                    candidate = tgt or candidate
                elif candidate.lower() in taken and candidate.lower() == tgt.lower():
                    # Keep source name when inventing beside an incompatible dest.
                    base = candidate
                    candidate = f"{base}_text" if f"{base}_text".lower() not in taken else f"src_{base}"
                elif candidate.lower() in taken:
                    base = candidate
                    candidate = f"{base}_text" if f"{base}_text".lower() not in taken else f"src_{base}"
                taken.add(candidate.lower())
                repaired = {
                    **m,
                    "target": candidate,
                    "target_type": dest_native,
                    "source_type": src_by.get(src, {}).get("inferred_type") or m.get("source_type") or "VARCHAR",
                    "create_new": True,
                    "assignment_strategy": "create_compatible_new",
                    "transform": "none",
                    "requires_review": True,
                    "confidence": min(float(m.get("confidence") or 0.92), 0.92),
                    "reasoning": (
                        f"{m.get('reasoning', '')} · samples are not numeric — "
                        f"CREATE/ADD '{candidate}' as {dest_native} instead of "
                        f"lossy {tgt} ({tgt_type or logical})"
                    ).strip(" ·"),
                }
                out.append(repaired)
                continue
            out.append(m)
    finally:
        if wire_token is not None:
            reset_active_number_locale(wire_token)
    return out


def entailment_prune(mappings: list[dict], target_columns: list[str]) -> tuple[list[dict], list[str]]:
    """Drop mappings whose target is not entailed by any known target column.

    Create-new / ADD COLUMN proposals are kept — they intentionally name a
    column that does not exist yet (e.g. ObjectId → `_id_text` beside DECIMAL `id`).
    """
    if not target_columns:
        return mappings, []
    kept: list[dict] = []
    pruned: list[str] = []
    for m in mappings:
        if _is_create_new_mapping(m):
            kept.append(m)
            continue
        tgt = m["target"]
        if any(_column_entailed(tgt, known) for known in target_columns):
            kept.append(m)
        else:
            pruned.append(m["source"])
    return kept, pruned


def validate_mappings(mappings: list[dict], *, confidence_threshold: float = 0.85) -> dict:
    """ValidationCriticAgent — flag low-confidence or duplicate targets."""
    issues: list[str] = []
    seen_targets: set[str] = set()
    for m in mappings:
        if m["confidence"] < confidence_threshold:
            issues.append(f"Low confidence: {m['source']} → {m['target']} ({m['confidence']:.0%})")
        if m.get("requires_review"):
            gap = float(m.get("score_gap", 0.0))
            issues.append(
                f"Ambiguous mapping: {m['source']} → {m['target']} "
                f"(winner gap {gap:.0%}; review required)"
            )
        tgt = m["target"].lower()
        if tgt in seen_targets:
            issues.append(f"Duplicate target column: {m['target']}")
        seen_targets.add(tgt)
    return {
        "passed": len(issues) == 0,
        "issues": issues,
        "agent": "ValidationCriticAgent",
        "requires_reflexion": any(("Low confidence" in i or "Ambiguous mapping" in i) for i in issues),
    }


def assert_mappings_executable(
    mappings: list[dict] | None, *, review: bool = True
) -> None:
    """Hard-block Execute when any mapping still requires operator review.

    ``user_override`` / ``approved`` clear the block after an explicit Studio
    confirmation. ``skip_preflight`` must never bypass this gate.

    Enterprise GA: boolean ``risk_acknowledged`` alone never unlocks a lossy
    write — lossy mappings must carry a verified continue-policy Risk Contract.

    Unsigned Map drafts are signed here (same hydrate Validate uses) so a green
    Validate cannot fail Execute solely because the FE still held drafts.
    When ``mappings`` is a list, it is updated in place with signed contracts.
    """
    from preflight.risk_contract import (
        mapping_is_structural_review,
        mapping_requires_risk_contract,
        mapping_review_cleared,
    )
    from services.migration_risk_contract import (
        hydrate_mappings_risk_contracts,
        lossy_mappings_missing_risk_contracts,
    )

    hydrated = hydrate_mappings_risk_contracts(list(mappings or []))
    if isinstance(mappings, list):
        mappings[:] = hydrated
    if not review:
        # Signed above; the caller reviews the plan this run will write.
        return
    work = hydrated

    from services.mapping_constraints import write_mappings

    pending: list[str] = []
    needs_contract = False
    # An omitted column is not written: its review cannot apply (D418), the
    # same scope G4 reads.
    for m in write_mappings(work):
        if not m.get("requires_review"):
            continue
        # Same clearance owner G4 uses, so a green Validate cannot fail here.
        if mapping_review_cleared(m):
            continue
        src = str(m.get("source") or "?")
        tgt = str(m.get("target") or "?")
        pending.append(f"{src} → {tgt}")
        needs_contract = needs_contract or (
            mapping_requires_risk_contract(m) or mapping_is_structural_review(m)
        )
    refused = [str(m.get("source") or "?") for m in work
               if isinstance(m, dict) and m.get("risk_contract_refused")]
    reapprove = (
        f" The contract on {', '.join(refused[:8])} was not signed by this server: "
        "re-approve this risk." if refused else ""
    )
    if pending:
        sample = "; ".join(pending[:8])
        more = f" (+{len(pending) - 8} more)" if len(pending) > 8 else ""
        # D416: name the override that clears a fidelity review. user_override
        # clears an ambiguous match only; a lossy or narrowing one needs a
        # signed contract, and saying nothing left the operator retrying it.
        remedy = (
            " A lossy or narrowing mapping is cleared by a signed Migration Risk "
            "Contract (risk_acceptance on plan_transfer / start_transfer / "
            "retry_job), not by user_override alone; or remap the column to a "
            "type that keeps its values."
            if needs_contract
            else ""
        )
        raise ValueError(
            f"{len(pending)} mapping(s) require review before Execute: {sample}{more}"
            f"{remedy}{reapprove}"
        )

    missing_contracts = lossy_mappings_missing_risk_contracts(work)
    if missing_contracts:
        # Name both types and a reachable way out, not only the jargon (D334).
        typed = {
            str(m.get("source") or "").lower(): (
                f"{m.get('source')} ({m.get('source_type') or '?'} → "
                f"{m.get('target_type') or m.get('dest_type') or '?'})"
            )
            for m in work
            if isinstance(m, dict) and (m.get("source_type") or m.get("target_type"))
        }
        named = [typed.get(str(c).lower(), c) for c in missing_contracts]
        sample = "; ".join(named[:8])
        more = (
            f" (+{len(missing_contracts) - 8} more)"
            if len(missing_contracts) > 8
            else ""
        )
        raise ValueError(
            f"{len(missing_contracts)} lossy mapping(s) lack a verified Migration "
            f"Risk Contract (execution policy): {sample}{more}. The source value may "
            "not survive the destination column as declared. Widen the destination "
            "column to the source type (schema_policy=propagate_columns widens a "
            "same-family column itself), or accept the loss with a signed contract: "
            "risk_acceptance on plan_transfer / start_transfer / retry_job, or a "
            "risk_contract on the schedule's mapping row (PATCH /api/v1/schedules/{id})."
            + reapprove
        )


def _sqlite_affinity_text(source_db: str, declared: str) -> bool:
    """Bare SQLite TEXT is affinity, not a domain the catalog declared.

    Postgres TEXT is unbounded text and stays text. SQLite ``TEXT`` / bare
    ``VARCHAR`` is where an offset timestamp is stored (QA R2-014). A length
    such as ``VARCHAR(64)`` is a real width and is not promoted.
    """
    db = (source_db or "").strip().lower()
    if db != "sqlite":
        return False
    token = (declared or "").strip().upper()
    if not token or "(" in token:
        return False
    return token in {"TEXT", "VARCHAR", "STRING", "CHAR", "CLOB"}


def _offset_aware_profile(upgraded: str) -> bool:
    """True when a profiled carrier carries an offset the text did not drop."""
    from services.type_system import (
        datetime_timezone_polarity,
        time_timezone_polarity,
    )

    return datetime_timezone_polarity(upgraded) in {"tz", "ltz"} or (
        time_timezone_polarity(upgraded) == "tz"
    )


def _existing_open_text_column(
    name: str,
    declared_target_types: dict[str, str],
    destination_table_exists: bool | None,
) -> bool:
    """True when this destination column already exists as open text."""
    if destination_table_exists is not True:
        return False
    declared = str(declared_target_types.get(name) or "").strip()
    if not declared:
        return False
    return normalize_logical_type(declared) in _UNTYPED_TEXT_LOGICALS


def _with_declared_zones(
    source_schemas: list[dict] | None, prior_mappings: list[dict] | None
) -> list[dict] | None:
    """Source schemas as the operator's zone declarations make them true.

    A kept ``assume_timezone:`` transform turns a naive column into an instant,
    but the create-new stamps below are invented from the schema types, so a
    schema still saying TIMESTAMP stamped TIMESTAMP_NTZ and the gates then
    blocked the very declaration the operator had made (D11). Projected once
    here so the mapper and this pipeline read the same type.
    """
    if not source_schemas or not prior_mappings:
        return source_schemas
    from services.timezone_policy import declared_source_column_types

    out: list[dict] = []
    for schema in source_schemas:
        entry = dict(schema)
        name = str(entry.get("name") or "")
        for key in ("inferred_type", "native_type"):
            if entry.get(key):
                entry[key] = declared_source_column_types(
                    {name: str(entry[key])}, prior_mappings
                )[name]
        out.append(entry)
    return out


def fold_identity_targets_for_create_new(
    mappings: list[dict],
    *,
    source_db_type: str,
    destination_db_type: str,
    destination_table_exists: bool | None,
) -> list[dict]:
    """A Snowflake-folded ``ID`` lands as PostgreSQL's ``id`` on a new table (QA r12 SF D3).

    Snowflake stores an unquoted name UPPER; PostgreSQL stores it lower. Copied
    verbatim, every new PostgreSQL table had quoted ``"ID"``/``"AMOUNT"``
    columns no unquoted query can reach. On a table proven absent, an identity
    mapping of an all-upper name targets the lower-case name; a mixed-case name
    was quoted on purpose and keeps its case. An existing table keeps the live
    spelling (its columns are the contract). One seam for the plan
    (``plan_transfer`` / Validate) and Execute, so Validate ≡ Execute.
    """
    if destination_table_exists is not False:
        return mappings
    from services.dialect_profiles import dialect_profile

    src = str(source_db_type or "").strip().lower()
    if src != "snowflake" or dialect_profile(destination_db_type).fold != "lower":
        return mappings
    out: list[dict] = []
    for m in mappings:
        if isinstance(m, dict):
            tgt = str(m.get("target") or "")
            if (
                tgt
                and tgt == str(m.get("source") or "")
                and tgt == tgt.upper()
                and tgt != tgt.lower()
            ):
                m = {**m, "target": tgt.lower()}
        out.append(m)
    return out


def run_mapping_pipeline(
    source_columns: list[str],
    target_columns: list[str],
    *,
    source_schemas: list[dict] | None = None,
    target_schemas: list[dict] | None = None,
    file_format: str | None = None,
    confidence_threshold: float = 0.85,
    use_llm: bool = True,
    source_samples: dict[str, list[str]] | None = None,
    validation_mode: str = "strict",
    destination_db_type: str = "",
    source_db_type: str = "",
    schema_policy: str = "manual_review",
    sync_mode: str = "",
    destination_table_exists: bool | None = None,
    source_types_authoritative: bool = False,
    prior_mappings: list[dict] | None = None,
    target_type_authority: dict[str, str] | None = None,
    job_id: str = "",
) -> dict:
    from services.source_engine_scope import active_source_engine, bind_source_engine

    # Create-new DDL and the lossy gate read the source engine from this
    # scope. An unbound call treated PostgreSQL VARCHAR → SQL Server NVARCHAR
    # as an invent, and a MySQL TIMESTAMP source as DATETIME(6).
    # file_format covers the Excel/CSV drop, which has no database engine id.
    # Leaving it unbound graded Latin-1 VARCHAR as lossless on the plan while
    # Validate, which binds the file format, blocked the same column.
    scoped_engine = (source_db_type or file_format or "").strip()
    if scoped_engine and not active_source_engine():
        with bind_source_engine(scoped_engine):
            return run_mapping_pipeline(
                source_columns,
                target_columns,
                source_schemas=source_schemas,
                target_schemas=target_schemas,
                file_format=file_format,
                confidence_threshold=confidence_threshold,
                use_llm=use_llm,
                source_samples=source_samples,
                validation_mode=validation_mode,
                destination_db_type=destination_db_type,
                source_db_type=source_db_type,
                schema_policy=schema_policy,
                sync_mode=sync_mode,
                destination_table_exists=destination_table_exists,
                source_types_authoritative=source_types_authoritative,
                prior_mappings=prior_mappings,
                target_type_authority=target_type_authority,
                job_id=job_id,
            )
    from services.semantic_analyzer import analyze_schema

    source_schemas = _with_declared_zones(source_schemas, prior_mappings)
    classification = classify_format(source_columns, file_format)
    # Capture what the schema actually declared before canonicalization collapses
    # VARCHAR(500) to VARCHAR. Without this the fidelity verdict cannot see a
    # 500→40 truncation, which is precisely the loss no transform announces.
    declared_source_types = {
        str(s.get("name") or ""): str(s.get("native_type") or s.get("inferred_type") or "")
        for s in (source_schemas or [])
    }
    # Only a table that exists can declare a type. For a proven-absent table the
    # request's target schema is a proposal, and treating it as declared made the
    # verdict grade the source against a type this pipeline projected itself.
    declared_target_types = (
        {}
        if destination_table_exists is False
        else {
            str(s.get("name") or ""): _dest_schema_physical_type(
                s, destination_db_type
            )
            for s in (target_schemas or [])
        }
    )
    from services.dest_schema_authority import (
        CARRIER_DECLARED,
        CARRIER_SAMPLED,
        ORIGIN_CATALOG,
        ORIGIN_SAMPLED,
        column_carrier_authority,
        default_column_authority,
        overwrite_replaces_sampled_profile,
        widen_sampled_dest_carrier,
    )

    authority_by_col = {
        str(k): str(v)
        for k, v in dict(target_type_authority or {}).items()
        if k and str(v or "").strip()
    }
    if not authority_by_col and destination_db_type:
        engine_default = default_column_authority(destination_db_type)
        for name in declared_target_types:
            authority_by_col[name] = engine_default
    source_schemas = _canonicalize_schema_rows(source_schemas)
    target_schemas = _canonicalize_schema_rows(target_schemas)
    enrichments = enrich_columns(source_columns, source_schemas)

    if source_schemas is None and source_columns:
        source_schemas = [{"name": c, "inferred_type": "VARCHAR", "samples": []} for c in source_columns]
    if target_schemas is None and target_columns and destination_table_exists is not False:
        target_schemas = [{"name": c, "inferred_type": "VARCHAR", "samples": []} for c in target_columns]

    # Carriers that actually exist in the destination. Identity targets derived
    # below for a create-new table are proposals, not live columns, and must
    # never grant bind-existing authority to the Decision Kernel.
    # A table the catalog proved absent has no live carriers at all: the target
    # schema on the request is the *proposal* Studio is holding (usually this
    # pipeline's own earlier projection), so granting it bind-existing authority
    # let a guessed DATETIME(6) come back as the destination's declared type and
    # bill the operator a Risk Contract for casting into it.
    introspected_target_schemas: list[dict] | None = (
        None if destination_table_exists is False else target_schemas
    )

    present_empty_text: set[str] = set()
    if source_samples and source_columns:
        from services.data_profiler import merge_profiler_schema, profile_dataset
        from services.value_serializer import (
            SQL_NULL_SENTINEL,
            evidence_samples,
            is_null_evidence,
        )

        # Type evidence must drop NULL (a sentinel is not a VARCHAR token).
        # The column profile must not: stripping first reported null_rate=0.0
        # on a column that held seven SQL NULLs.
        observed_null_rate: dict[str, float] = {}
        for col, vals in source_samples.items():
            seq = list(vals or [])
            if not seq:
                continue
            empty = sum(1 for v in seq if is_null_evidence(v))
            observed_null_rate[col] = round(empty / len(seq), 3)
        # A present ``""`` is text, not missing evidence. Stripping it before
        # the profiler let a JSON-looking column forget the empty cell and
        # then reject that cell at write time. The SQL-null sentinel is not
        # that cell: JSON ``null`` must stay a JSON column.
        present_empty_text = {
            col
            for col, vals in source_samples.items()
            if any(
                isinstance(v, str) and v != SQL_NULL_SENTINEL and not str(v).strip()
                for v in (vals or [])
            )
        }
        source_samples = {
            col: evidence_samples(vals) for col, vals in source_samples.items()
        }

        max_len = max((len(v) for v in source_samples.values()), default=0)
        profile_rows: list[dict] = []
        for i in range(min(max_len, 500)):
            profile_rows.append({
                col: (vals[i] if i < len(vals) else None)
                for col, vals in source_samples.items()
            })
        if profile_rows:
            wire_token = None
            if source_db_type:
                from services.transform_engine import (
                    NUMBER_LOCALE_WIRE,
                    _active_number_locale,
                    reset_active_number_locale,
                    set_active_number_locale,
                )
                from src.transfer.connector_capabilities import (
                    renders_typed_wire_values,
                )

                # Postgres NUMERIC(12,3) arrives as ``1.234``. Auto reads that
                # as a thousands group and the column is inferred TEXT, then
                # the plan blocks. A typed database extract is WIRE.
                if renders_typed_wire_values(source_db_type) and not _active_number_locale():
                    wire_token = set_active_number_locale(NUMBER_LOCALE_WIRE)
            try:
                from services.preflight_source_kind import source_is_record_batch

                # A file column of 29 integers and one stray word stays a number.
                # The stray row is quarantined at write (D319). A declared
                # database text column is not re-voted.
                file_votes = source_is_record_batch(
                    "file" if str(file_format or "").strip() else "",
                    source_db_type or file_format or "",
                )
                profiled = profile_dataset(
                    source_columns,
                    profile_rows,
                    invalid_calendar_votes=file_votes,
                )
            finally:
                if wire_token is not None:
                    reset_active_number_locale(wire_token)
            merged_schema = merge_profiler_schema(
                {s["name"]: s.get("inferred_type", "VARCHAR") for s in (source_schemas or [])},
                profiled.get("schema", {}),
                # A database source declares its own types; sampling must not
                # re-guess them and lose precision or the numeric class.
                authoritative_existing=source_types_authoritative,
                # A keyspace / document store declares no numeric width: this
                # page's DECIMAL(p,s) describes the sample, so stamping it would
                # create a destination column the next wider value cannot enter.
                source_carriers_sampled=destination_carriers_are_inferred(
                    source_db_type
                ),
            )
            # A BSON / Kafka JSON / DynamoDB S string is declared text — the
            # profile of its rendered value must not re-type it (D190 / D194).
            from services.schema_inference import honor_declared_strings

            merged_schema = honor_declared_strings(
                merged_schema,
                {s["name"]: s.get("inferred_type", "VARCHAR") for s in (source_schemas or [])},
                source_samples,
                source_db_type,
            )
            # profile_dataset returns columns as name→profile dict — attach for
            # Map strip (null%/min/max/observed DECIMAL scale), not type invent only.
            col_profiles = profiled.get("columns") or {}
            # One source-type SSOT: when profiling upgrades an untyped text
            # carrier (CSV/Parquet strings) to a proven numeric/temporal type,
            # the fidelity verdict must judge that same type. Otherwise Map
            # invents NUMBER from the profile and then calls its own invent a
            # lossy VARCHAR→NUMBER cast, blocking every file→warehouse route.
            profiled_schema = {
                str(name): str(token or "")
                for name, token in (profiled.get("schema") or {}).items()
            }
            for name, upgraded in list(merged_schema.items()):
                declared = declared_source_types.get(name, "")
                profiled_type = profiled_schema.get(name, "")
                # Authoritative SQLite keeps TEXT even when every sample is an
                # offset instant, and Map then blocks its own VARCHAR→TIMESTAMPTZ
                # invent (QA R2-014). Promote only that affinity, and only when
                # the destination is not already an open text column.
                if (
                    _sqlite_affinity_text(source_db_type, declared)
                    and _offset_aware_profile(profiled_type)
                    and not _existing_open_text_column(
                        name,
                        declared_target_types,
                        destination_table_exists,
                    )
                ):
                    merged_schema[name] = profiled_type
                    declared_source_types[name] = profiled_type
                    continue
                if not upgraded or not declared:
                    continue
                if normalize_logical_type(declared) in _UNTYPED_TEXT_LOGICALS and (
                    normalize_logical_type(upgraded)
                    != normalize_logical_type(declared)
                ):
                    # A declared text column whose samples carry an offset is
                    # still text when the destination column is already text.
                    # That is the ``::text`` cast: both sides store the offset
                    # in the string. Promoting the source to TIMESTAMPTZ made
                    # the cast demand a contract for TIMESTAMPTZ → TEXT.
                    # A catalog TIMESTAMPTZ is not an untyped text declaration,
                    # so that pair stays a contract.
                    if _offset_aware_profile(str(upgraded)) and _existing_open_text_column(
                        name,
                        declared_target_types,
                        destination_table_exists,
                    ):
                        merged_schema[name] = declared
                        continue
                    from services.decimal_observe import profiled_text_decimal_type

                    upgraded = profiled_text_decimal_type(str(upgraded), source_db_type)
                    merged_schema[name] = upgraded
                    declared_source_types[name] = str(upgraded)
            for name in present_empty_text:
                if normalize_logical_type(merged_schema.get(name)) in {"json", "array"}:
                    merged_schema[name] = "VARCHAR"
                    declared_source_types[name] = "VARCHAR"
            if file_votes:
                # A file schema that already says INTEGER (the first rows, or a
                # typed declaration that must not become text) still drops a
                # leading zero. On a file or object that identifier wins (D319).
                from services.schema_inference import leading_zero_identifier

                for name, vals in (source_samples or {}).items():
                    if any(
                        leading_zero_identifier(str(v))
                        for v in vals
                        if v is not None and str(v).strip()
                    ):
                        merged_schema[name] = "VARCHAR"
                        declared_source_types[name] = "VARCHAR"
            from services.schema_inference import profile_samples_keeping_identifier

            source_schemas = [
                {
                    **s,
                    "inferred_type": merged_schema.get(s["name"], s.get("inferred_type", "VARCHAR")),
                    "samples": profile_samples_keeping_identifier(
                        source_samples.get(s["name"], s.get("samples", []))
                    ),
                    "null_rate": observed_null_rate.get(
                        s["name"],
                        (col_profiles.get(s["name"]) or {}).get("null_rate"),
                    ),
                    "distinct_ratio": (col_profiles.get(s["name"]) or {}).get("distinct_ratio"),
                    "statistics": (col_profiles.get(s["name"]) or {}).get("statistics") or {},
                }
                for s in (source_schemas or [{"name": c, "inferred_type": "VARCHAR", "samples": []} for c in source_columns])
            ]
        elif observed_null_rate and source_schemas:
            # Every sampled cell was NULL. There is no type evidence, but the
            # profile must still say the column is entirely null.
            source_schemas = [
                {**s, "null_rate": observed_null_rate.get(s["name"], s.get("null_rate"))}
                for s in source_schemas
            ]

    semantic_analysis = analyze_schema(source_schemas or [])

    base_mappings = map_columns(
        source_columns,
        target_columns,
        source_schemas=source_schemas,
        target_schemas=target_schemas,
        destination_db_type=destination_db_type,
        destination_table_exists=destination_table_exists,
        source_db_type=source_db_type,
    )

    if target_schemas is None and target_columns and base_mappings:
        # A table proved absent declares no types: the carriers are the ones the
        # mapper just projected for these very sources. Standing in "VARCHAR"
        # here made every later stage judge a cast into a string column the run
        # never creates.
        by_target = {m.get("target"): m for m in base_mappings if m.get("target")}
        target_schemas = [
            {
                "name": c,
                "inferred_type": str(
                    (by_target.get(c) or {}).get("target_type") or "VARCHAR"
                ),
                "samples": [],
            }
            for c in target_columns
        ]

    # If the destination schema is unknown AND confirmed create-new, derive
    # targets from identity mapping. Never invent targets when the table exists
    # (or existence is unknown) but columns failed to load.
    pending_schema = any(
        (m.get("assignment_strategy") == "pending_dest_schema") for m in (base_mappings or [])
    )
    if (
        not target_columns
        and not target_schemas
        and base_mappings
        and not pending_schema
        and destination_table_exists is False
    ):
        target_columns = [m["target"] for m in base_mappings]
        introspected_target_schemas = None
        target_schemas = [
            {
                "name": m["target"],
                "inferred_type": m.get("target_type", "VARCHAR"),
                "samples": [],
            }
            for m in base_mappings
        ]

    pruned, dropped = entailment_prune(base_mappings, target_columns)
    unmapped_after_prune = [s for s in source_columns if s not in {m["source"] for m in pruned}]

    from services.llm_mapping import refine_mappings_with_llm

    llm_samples = source_samples
    if not llm_samples and source_schemas:
        llm_samples = {
            s["name"]: [str(x) for x in (s.get("samples") or [])[:5]]
            for s in source_schemas
            if s.get("samples")
        }
    llm_types = {
        str(s.get("name") or ""): str(s.get("inferred_type") or s.get("native_type") or "")
        for s in (source_schemas or [])
        if s.get("name")
    }
    pruned, llm_meta = refine_mappings_with_llm(
        pruned,
        source_columns,
        target_columns,
        source_samples=llm_samples,
        source_types=llm_types,
        enabled=use_llm,
        job_id=job_id,
    )
    # The model can propose a non-_id source onto _id. Rule 4 blocks that
    # here, and the constraint pass below blocks it again (D369).
    from services.mapping_engine_contract import waives_key_rule
    from services.semantic_mapper import mapping_violates_key_rule

    _target_schema_by_name = {
        str(s.get("name") or ""): s for s in (target_schemas or []) if isinstance(s, dict)
    }
    pruned = [
        m
        for m in pruned
        if not mapping_violates_key_rule(
            str(m.get("source") or ""),
            str(m.get("target") or ""),
            _target_schema_by_name.get(str(m.get("target") or "")),
            operator_locked=waives_key_rule(m),
        )
    ]

    # Module 13 — re-apply operator-locked priors before constraints / proof.
    override_report: dict = {}
    if prior_mappings:
        from services.mapping_engine_contract import merge_mappings_preserve_overrides

        pruned, override_report = merge_mappings_preserve_overrides(
            prior_mappings,
            pruned,
        )

    from services.mapping_constraints import (
        enforce_destination_constraints,
        mapping_plan_summary,
    )

    pruned, constraint_dropped, invented_blocked = enforce_destination_constraints(
        pruned,
        target_columns,
        confidence_floor=max(0.55, confidence_threshold - 0.35),
        target_schemas=target_schemas,
    )
    dropped = list(dict.fromkeys([*dropped, *constraint_dropped]))

    schema_by_name = {s["name"]: s for s in (source_schemas or [])}
    target_by_name = {s["name"]: s for s in (target_schemas or [])}
    # A text carrier is the source's own declaration on a catalog engine and on
    # a self-describing one (BSON / Kafka JSON / DynamoDB S strings); only a
    # file header's VARCHAR is a placeholder samples may type (D190 / D194).
    from services.schema_inference import is_self_describing_source

    self_describing_source = is_self_describing_source(source_db_type or "")
    text_declared_by_source = source_types_authoritative or self_describing_source

    # D434: an overwrite that replaces the profiled object (a CSV on SFTP/S3,
    # a collection renamed aside) types its columns from the source.
    replaces_sampled_profile = overwrite_replaces_sampled_profile(
        destination_db_type, sync_mode
    )

    enriched_mappings = []
    for m in pruned:
        enrichment = enrichments.get(m["source"], "")
        # An operator's stored row need not carry the engine's explanation.
        reasoning = str(m.get("reasoning") or "")
        if enrichment and enrichment not in reasoning.lower():
            reasoning = f"{reasoning} · enriched: {enrichment}"
        destination_note = str(
            target_by_name.get(m["target"], {}).get("collation_note") or ""
        )
        if destination_note and destination_note not in reasoning:
            reasoning = f"{reasoning} · {destination_note}"
        # What the source *declared*, captured before canonicalization widened
        # ambiguous spellings for the CREATE question. Only the report reads it;
        # every invent below still uses the never-narrower carrier.
        declared_src_type = str(
            declared_source_types.get(m["source"])
            or schema_by_name.get(m["source"], {}).get("inferred_type", "VARCHAR")
        )
        src_type = ddl_carrier_type(declared_src_type)
        tgt_type = _dest_schema_physical_type(
            target_by_name.get(m["target"], {}), destination_db_type
        )
        # DATA-25: bytes into a text-valued store land base64-encoded; say so.
        from services.binary_text_carrier import base64_text_note

        carrier_note = base64_text_note(declared_src_type, destination_db_type or "")
        if carrier_note and carrier_note not in reasoning:
            reasoning = f"{reasoning} · {carrier_note}"
        # Provenance, not just a value: a stamp read out of the destination
        # catalog records what exists today, while an operator stamp records an
        # approved ceiling. Writers must be able to tell them apart — otherwise
        # today's narrow carrier freezes the column and every drifted row
        # quarantines under backfill instead of widening the destination.
        # A table that does not exist has no catalog: stamping its projected type
        # as catalog provenance let a previous Map's own guess come back as the
        # destination's declared truth, and the fidelity gate then charged the
        # operator for the cast into it.
        strategy = str(m.get("assignment_strategy") or "")
        intentional_create = (
            strategy in {"identity_passthrough", "create_compatible_new"}
            or destination_table_exists is False
            or bool(m.get("create_new"))
        )
        operator_stamp = bool(m.get("user_override") or m.get("userOverride"))
        col_auth = column_carrier_authority(
            destination_db_type,
            str(m.get("target") or ""),
            authority_map=authority_by_col,
        )
        catalog_stamp = (
            bool(tgt_type)
            and not operator_stamp
            and destination_table_exists is not False
            and col_auth == CARRIER_DECLARED
        )
        sampled_stamp = (
            bool(tgt_type)
            and not operator_stamp
            and destination_table_exists is True
            and col_auth == CARRIER_SAMPLED
        )
        replaced_profile = sampled_stamp and replaces_sampled_profile
        if replaced_profile:
            # The overwrite replaces the object these types were read back
            # from (usually run 1's own CSV). They are not the destination
            # this run writes, so the column is typed as run 1 typed it.
            tgt_type = ""
            sampled_stamp = False
            intentional_create = True
        elif sampled_stamp and src_type and tgt_type:
            tgt_type = widen_sampled_dest_carrier(
                src_type, str(tgt_type), destination_db_type or ""
            )
            tgt_name = str(m.get("target") or "")
            if tgt_name:
                declared_target_types[tgt_name] = str(tgt_type)
        # Partial Studio: never invent dest types from source — Map/Validate must
        # stay pending until live schema loads (false-green preserve cliff).
        pending_dest = strategy == "pending_dest_schema"
        # Create-new / missing dest type: auto-widen unsigned widths.
        # Preserve DECIMAL(p,s) / VECTOR(n) / TIMESTAMPTZ carriers — never strip params.
        col_samples = [
            str(x) for x in (schema_by_name.get(m["source"], {}).get("samples") or [])[:8]
        ] or None
        # A payload scroll is a page, not the population. Re-stamping bare
        # DECIMAL from those cells put NUMERIC(4,2) on Postgres and blocked
        # every later price that needed another integer digit.
        from services.schema_introspect import sample_page_is_not_a_precision_contract

        invent_samples = (
            None
            if sample_page_is_not_a_precision_contract(source_db_type)
            else col_samples
        )

        if pending_dest:
            tgt_type = ""
            catalog_stamp = False
            sampled_stamp = False
        elif not tgt_type:
            src_l = str(src_type).lower()
            if intentional_create and "unsigned" in src_l and (
                "bigint" in src_l or normalize_logical_type(src_type) == "decimal"
            ):
                # Still sample-observe when possible — bare DECIMAL → (38,15) cliff.
                tgt_type = create_new_mapping_target_type(
                    "DECIMAL",
                    destination_db_type or "",
                    samples=invent_samples,
                    source_db=source_db_type,
                ) if destination_db_type or invent_samples else "DECIMAL"
            elif intentional_create and "unsigned" in src_l:
                # INT/MEDIUMINT/SMALLINT UNSIGNED → BIGINT create-new (signed INT overflows).
                tgt_type = "BIGINT"
            elif destination_db_type and intentional_create:
                # Intentional create-new / ADD COLUMN — Decision Kernel invent.
                # Distinct from pending_dest_schema (Studio names-only refuse).
                tgt_type = create_new_mapping_target_type(
                    src_type,
                    destination_db_type,
                    samples=invent_samples,
                    source_db=source_db_type,
                )
            elif destination_db_type and destination_table_exists is True:
                # Existing table, column missing from Studio, not create-new —
                # refuse invent (partial Studio honesty). Backfill + create_new
                # paths stamp above / via stamp_additive_mapping_types.
                tgt_type = ""
            elif destination_db_type and destination_table_exists is None:
                # Existence unproven — refuse invent. inventing create-new widths
                # before the destination catalog loads is a false-green cliff.
                tgt_type = ""
            elif destination_db_type:
                # Exhaustive: create-new / exists=False handled above; refuse.
                tgt_type = ""
            else:
                # No dest dialect — still stamp observed DECIMAL(p,s) for Map honesty.
                if invent_samples and normalize_logical_type(src_type) in {"decimal", "float"}:
                    tgt_type = create_new_mapping_target_type(
                        src_type, "", samples=invent_samples
                    )
                else:
                    tgt_type = src_type
        else:
            tgt_type = _legalize_existing_timestamp_target_type(
                destination_db_type, ddl_carrier_type(str(tgt_type))
            )
            if (
                destination_table_exists is True
                and src_type
                and tgt_type
                and not (m.get("user_override") or m.get("userOverride"))
            ):
                from services.document_instant import (
                    promote_document_instant_existing_target,
                )

                promoted = promote_document_instant_existing_target(
                    src_type,
                    str(tgt_type),
                    dest_db=destination_db_type or "",
                    source_db=source_db_type or "",
                )
                if promoted and promoted != str(tgt_type):
                    tgt_type = promoted
            tgt_name = str(m.get("target") or "").strip()
            if tgt_name and tgt_type and destination_table_exists is not False:
                # stamp_additive rebinds from live dest types; keep that map
                # on the same physical spelling so target_type is not lattice.
                # A proven-absent table has no live types: its echoed schema
                # is a proposal and must not become the verdict's declared type.
                declared_target_types[tgt_name] = str(tgt_type)
            # Create-new already stamped DECIMAL/FLOAT. A sized DECIMAL(4,2)
            # from a 50-row sample is not a domain: open it to the destination's
            # full integer capacity at the observed scale. A declared relational
            # DECIMAL(p,s) stays. Bare DECIMAL and FLOAT still upgrade from samples.
            if (
                strategy in {"identity_passthrough", "create_compatible_new"}
                or destination_table_exists is False
            ) and not (m.get("user_override") or m.get("userOverride")):
                from services.decimal_observe import upgrade_sampled_decimal_stamp

                upgraded = upgrade_sampled_decimal_stamp(
                    str(tgt_type),
                    src_type=str(src_type or tgt_type),
                    dest_db=destination_db_type or "",
                    source_db=source_db_type or "",
                    samples=invent_samples,
                )
                if upgraded:
                    tgt_type = upgraded
        if (
            not (m.get("user_override") or m.get("userOverride"))
            and (intentional_create or destination_table_exists is False)
            and destination_table_exists is not True
            and src_type
            and tgt_type
        ):
            from services.document_instant import promote_document_instant_create_target

            promoted = promote_document_instant_create_target(
                src_type,
                str(tgt_type),
                dest_db=destination_db_type or "",
                source_db=source_db_type or "",
            )
            if promoted and promoted != str(tgt_type):
                tgt_type = promoted
                tgt_key = str(m.get("target") or "").strip()
                if tgt_key and tgt_key in declared_target_types:
                    declared_target_types[tgt_key] = str(tgt_type)
        # LLM-invented transforms are held as suggested_transform until Map accept —
        # do not let deterministic infer silently re-apply the invent.
        if m.get("llm_invented_transform") and not m.get("user_override"):
            transform = m.get("transform") or "none"
        elif operator_stamp and m.get("transform") is not None:
            transform = str(m.get("transform") or "none")
        else:
            transform = infer_transform_for_mapping(
                m["source"],
                m["target"],
                src_type,
                tgt_type or src_type,
                source_samples=col_samples,
                destination_db_type=destination_db_type,
            )
            transform = _passthrough_identity_transform(
                transform,
                strategy=strategy,
                create_new=bool(m.get("create_new")),
                user_override=bool(m.get("user_override")),
                src_type=src_type,
                tgt_type=tgt_type or src_type,
                source=m["source"],
                target=m["target"],
            )
        # New/generic destinations: typed transforms must stamp *physical* DDL
        # for the destination (DATETIME(6)/CHAR(36)/JSONB) — never bare logical
        # tokens (DATETIME/UUID/JSON) that later false-block Validate.
        # The transform can be inferred from the column *name* alone. Stamping a
        # typed destination from a name, with no declared source type and no
        # sampled value, then reads back as a lossy VARCHAR → DATE cast that
        # demands a Risk Contract for a type this pipeline itself invented.
        declared_untyped_text = normalize_logical_type(src_type) in _UNTYPED_TEXT_LOGICALS
        # Sampled strings are evidence of *content*, not of the source's type. When
        # the source catalog declared text, a create-new destination mirrors text:
        # narrowing eight sampled values into DATETIME(6) and then billing the
        # operator a Risk Contract for the resulting VARCHAR → DATETIME cast is
        # this pipeline charging for its own guess. The operator can still pick a
        # typed column — then the contract covers a decision they made.
        typed_stamp_has_evidence = not declared_untyped_text or (
            bool(col_samples)
            and not (text_declared_by_source and intentional_create)
            # A BSON / Kafka JSON / DynamoDB S string is text on every run,
            # including the overwrite that recreates run 1's table (D190/D194).
            and not self_describing_source
        )
        # Slash dates that Auto cannot settle (01/02/2024) are not evidence
        # for DATE dest. The operator sets DMY/MDY; we do not invent one.
        if typed_stamp_has_evidence and samples_are_auto_ambiguous_dates(col_samples):
            typed_stamp_has_evidence = False
        if (
            not pending_dest
            and tgt_type
            and typed_stamp_has_evidence
            and normalize_logical_type(tgt_type) in {"string", "text", "varchar", "unknown"}
        ):
            typed_target = _TYPED_TRANSFORM_TARGET_TYPE.get(transform)
            if typed_target:
                if typed_target == "DECIMAL" and normalize_logical_type(src_type) == "decimal":
                    tgt_type = (
                        ddl_type(destination_db_type, src_type)
                        if destination_db_type
                        else src_type
                    )
                elif destination_db_type:
                    seed = (
                        src_type
                        if normalize_logical_type(src_type)
                        == normalize_logical_type(typed_target)
                        else typed_target
                    )
                    tgt_type = create_new_mapping_target_type(
                        seed, destination_db_type, source_db=source_db_type
                    )
                else:
                    tgt_type = typed_target

        # Create-new on a declared-text source: a typed target can only have come
        # from sample inference or from a previous Map's own projection echoed
        # back as the destination schema. Re-derive from the declared type.
        if (
            intentional_create
            and not pending_dest
            and text_declared_by_source
            and declared_untyped_text
            and not operator_stamp
            and tgt_type
            and normalize_logical_type(tgt_type) not in {"string", "text", "varchar", "unknown"}
        ):
            tgt_type = create_new_mapping_target_type(
                src_type, destination_db_type or "", source_db=source_db_type
            ) or tgt_type
        # Text in, text out: normalizing the value on the way through would
        # rewrite the bytes the source declared without any type asking for it.
        if (
            declared_untyped_text
            and tgt_type
            and normalize_logical_type(tgt_type) in {"string", "text", "varchar", "unknown"}
            and transform in _TYPED_TRANSFORM_TARGET_TYPE
            and not operator_stamp
        ):
            transform = "none"

        # Create-new Map stamps from sample semantic types (BIGINT / NUMERIC(9,4))
        # must not outrank the declared source. Operator override / signed risk
        # contract still win — that is Accept-risk, not silent invent.
        if (
            intentional_create
            and not pending_dest
            and tgt_type
            and src_type
            and not operator_stamp
        ):
            try:
                from services.migration_risk_contract import mapping_has_clearing_risk_contract

                risk_cleared = mapping_has_clearing_risk_contract(m)
            except Exception:
                risk_cleared = False
            if not risk_cleared:
                from services.decision_kernel.type_invent import (
                    refuse_boolean_invent_from_numeric_source,
                )

                tgt_type = refuse_boolean_invent_from_numeric_source(
                    src_type, tgt_type, destination_db_type or ""
                )
                tgt_type = refuse_create_new_numeric_collapse(
                    src_type, tgt_type, destination_db_type or ""
                )

        if replaced_profile:
            replaced_name = str(m.get("target") or "").strip()
            if replaced_name and tgt_type:
                declared_target_types[replaced_name] = str(tgt_type)
            elif replaced_name:
                declared_target_types.pop(replaced_name, None)

        enriched_mappings.append(
            {
                **m,
                "transform": transform,
                "source_type": _reported_source_carrier(declared_src_type, src_type),
                "source_db": source_db_type or str(m.get("source_db") or ""),
                "target_type": tgt_type or "",
                **(
                    {
                        "dest_native_type": materialize_dest_ddl(
                            destination_db_type, tgt_type
                        )
                    }
                    if destination_db_type and tgt_type
                    else {}
                ),
                **(
                    {"target_type_origin": ORIGIN_CATALOG}
                    if catalog_stamp
                    else {"target_type_origin": ORIGIN_SAMPLED}
                    if sampled_stamp
                    else {}
                ),
                "reasoning": reasoning,
                **({"destination_note": destination_note} if destination_note else {}),
                "agent": "MappingReasonerAgent",
                "format_class": classification["format"],
                **(
                    {
                        "requires_review": True,
                        # Not a cast verdict: nothing was compared. Calling this
                        # "cast" made Map print "loses fidelity (T → T)" and demand
                        # a Risk Contract no signature could satisfy.
                        "fidelity": FIDELITY_DEST_TYPE_UNREAD,
                        "fidelity_reason": DEST_TYPE_UNREAD_REASON,
                    }
                    if pending_dest or (not tgt_type and strategy != "identity_passthrough")
                    else {}
                ),
            }
        )

    from services.sample_validator import refine_mappings_with_samples

    # Sample parse rates and numeric-fit verdicts judge cells rendered by the
    # source engine. A typed extract renders wire numbers (``150.345``), which
    # Auto reads as an ambiguous thousands group — the same reason the profile
    # pass pins WIRE. Without the pin, a scale-3 DECIMAL column was demoted to
    # confidence 0.55 or diverted into a TEXT carrier (DEF-C-009 / ACC-03).
    wire_token = None
    if source_db_type:
        from src.transfer.connector_capabilities import renders_typed_wire_values
        from services.transform_engine import (
            NUMBER_LOCALE_WIRE,
            _active_number_locale,
            reset_active_number_locale,
            set_active_number_locale,
        )

        if renders_typed_wire_values(source_db_type) and not _active_number_locale():
            wire_token = set_active_number_locale(NUMBER_LOCALE_WIRE)
    enriched_mappings = fold_identity_targets_for_create_new(
        enriched_mappings,
        source_db_type=source_db_type,
        destination_db_type=destination_db_type,
        destination_table_exists=destination_table_exists,
    )
    try:
        enriched_mappings = refine_mappings_with_samples(
            enriched_mappings,
            source_schemas=source_schemas,
            target_schemas=target_schemas,
        )
        enriched_mappings = _repair_unparseable_numeric_targets(
            enriched_mappings,
            source_schemas=source_schemas,
            target_schemas=target_schemas,
            destination_db_type=destination_db_type,
            destination_table_exists=destination_table_exists,
            source_db_type=source_db_type,
        )
    finally:
        if wire_token is not None:
            reset_active_number_locale(wire_token)

    from services.mapping_quality import (
        detect_cross_field_issues,
        refine_mappings_with_quality,
    )

    enriched_mappings = refine_mappings_with_quality(
        enriched_mappings,
        source_schemas=source_schemas,
        destination_db_type=destination_db_type or "",
    )
    enriched_mappings = _demote_untyped_varchar_confidence(
        enriched_mappings,
        source_schemas=source_schemas,
        source_types_authoritative=source_types_authoritative,
        # A sampled '' / ' ' cell on a self-describing source is a string the
        # source sent, not missing evidence: the column is declared text.
        declared_columns=_connector_declared_columns(source_db_type)
        | (frozenset(present_empty_text) if self_describing_source else frozenset()),
    )
    quality_issues = detect_cross_field_issues(enriched_mappings, source_schemas=source_schemas)

    sample_quality_report: dict = {}
    if source_samples and source_columns:
        from services.sample_quality import analyze_dataset_quality

        max_len = max((len(v) for v in source_samples.values()), default=0)
        quality_rows = [
            {
                col: (vals[i] if i < len(vals) else None)
                for col, vals in source_samples.items()
            }
            for i in range(min(max_len, 500))
        ]
        if quality_rows:
            sample_quality_report = analyze_dataset_quality(
                source_columns,
                quality_rows,
                schema={s["name"]: s.get("inferred_type", "VARCHAR") for s in (source_schemas or [])},
            )
            for issue in sample_quality_report.get("issues", [])[:20]:
                if issue not in quality_issues:
                    quality_issues.append(issue)

    from services.type_coercion_validator import (
        coerce_blocks_transfer,
        validate_mapping_coercions,
    )

    coercion_issues = validate_mapping_coercions(
        enriched_mappings,
        source_types={s["name"]: s.get("inferred_type", "VARCHAR") for s in (source_schemas or [])},
        target_types=dict(declared_target_types),
        schema_policy=schema_policy,
        validation_mode=validation_mode,
        dest_db_type=destination_db_type,
        dest_table_exists=destination_table_exists,
        samples_by_source=source_samples,
    )
    if coercion_issues:
        quality_issues = [*quality_issues, *[c["message"] for c in coercion_issues if c.get("severity") == "block"]]

    from services.transform_resolver import attach_transforms_to_mappings

    column_type_map = {s["name"]: s.get("inferred_type", "VARCHAR") for s in (source_schemas or [])}
    dest_type_map = dict(declared_target_types) or {
        s["name"]: _dest_schema_physical_type(s, destination_db_type)
        for s in (target_schemas or [])
    }
    enriched_mappings = attach_transforms_to_mappings(
        enriched_mappings,
        column_types=column_type_map,
        dest_types=dest_type_map,
        # Map renders what the operator must decide about. A numeric source
        # widening into a numeric destination changes nothing, so it is shown as
        # identity; the write path still validates that cell on the way in.
        for_write=False,
        dest_kind=str(destination_db_type or ""),
    )

    from services.mapping_proof import stamp_mapping_fidelity

    # Transforms are final here, so the verdict computed now is the one every
    # surface renders. Stamping it on the mapping keeps Map, column review, the
    # proof drawer, and the Pilot plan from each inventing their own risk chip.
    # Samples travel with the verdict: an ASCII Excel column into a Latin-1
    # VARCHAR is lossless, and the same column with no sample stays a collapse.
    samples_by_src = {
        str(s.get("name") or ""): list(
            s.get("samples") or s.get("sample_values") or s.get("preview_values") or []
        )[:64]
        for s in (source_schemas or [])
        if s.get("name")
        and (
            s.get("samples") or s.get("sample_values") or s.get("preview_values")
        )
    }
    enriched_mappings = stamp_mapping_fidelity(
        enriched_mappings,
        source_types=declared_source_types,
        target_types=declared_target_types,
        destination_db_type=destination_db_type or "",
        dest_table_exists=destination_table_exists,
        samples_by_source=samples_by_src,
    )
    # Snapshot before the risk/Kernel stamps: both may replace a projected
    # carrier with the destination's physical DDL, which invalidates the verdict
    # just computed.
    pre_stamp_targets = [str(m.get("target_type") or "") for m in enriched_mappings]
    enriched_mappings = _stamp_create_new_type_risks(
        enriched_mappings,
        destination_db_type=destination_db_type or "",
        dest_table_exists=destination_table_exists,
        source_db_type=source_db_type,
        source_samples=samples_by_src,
    )
    # Additive create-new gaps: Kernel stamp before pending honesty pass.
    try:
        from services.decision_kernel import stamp_additive_mapping_types

        if not samples_by_src:
            samples_by_src = {
                str(s.get("name") or ""): list(s.get("samples") or [])[:32]
                for s in (source_schemas or [])
                if s.get("name")
            }
        live_types: dict[str, str] = {}
        for s in (introspected_target_schemas or []):
            name = str(s.get("name") or "")
            if not name:
                continue
            physical = _dest_schema_physical_type(s, destination_db_type)
            if physical:
                live_types[name] = physical
        enriched_mappings, _ = stamp_additive_mapping_types(
            enriched_mappings,
            dest_db=destination_db_type or "",
            live_dest_types=live_types,
            source_types=declared_source_types,
            samples_by_source=samples_by_src,
            backfill_new_fields=False,
            dest_table_exists=destination_table_exists,
        )
        # These stamps replace projected carriers with the destination's own
        # physical DDL (identity ``TIMESTAMPTZ`` → SQL Server ``DATETIMEOFFSET``).
        # A verdict stamped against the pre-stamp spelling compares a source
        # dialect token to a foreign dialect and reads offset-pinned → session
        # relative as a collapse, so the mapping kept ``lossy_cast`` and Execute
        # demanded a Risk Contract for a lossless write. Recompute on the final
        # types — the verdict must always describe the type path that will run.
        if [str(m.get("target_type") or "") for m in enriched_mappings] != (
            pre_stamp_targets
        ):
            enriched_mappings = stamp_mapping_fidelity(
                enriched_mappings,
                source_types=declared_source_types,
                target_types=declared_target_types,
                destination_db_type=destination_db_type or "",
                dest_table_exists=destination_table_exists,
                samples_by_source=samples_by_src,
            )
    except Exception as stamp_exc:
        # Fail-closed honesty: leave create-new target_type blank so Map/Validate
        # cannot invent preserve@0.99 after Kernel stamp failed.
        logger.warning(
            "additive Kernel stamp failed on Map: %s", stamp_exc, exc_info=stamp_exc
        )
        fixed: list[dict] = []
        for m in enriched_mappings:
            row = dict(m)
            strat = str(row.get("assignment_strategy") or "")
            if (
                bool(row.get("create_new"))
                or strat in {"create_compatible_new", "identity_passthrough"}
            ) and not str(row.get("target_type") or "").strip():
                row["requires_review"] = True
                row["confidence"] = min(float(row.get("confidence") or 0), 0.55)
            fixed.append(row)
        enriched_mappings = fixed
    # Same-name text→number whose only odd cells are 007 is a row quarantine,
    # not an ambiguous map. The type score alone sits under the confidence
    # floor and stops the load (D467).
    from services.schema_inference import population_is_numbers_and_leading_zero_codes

    for _m in enriched_mappings:
        if str(_m.get("fidelity") or "") != "preserve":
            continue
        _samples = samples_by_src.get(str(_m.get("source") or "")) or []
        if (
            population_is_numbers_and_leading_zero_codes(_samples)
            and float(_m.get("confidence") or 0) < 0.9
        ):
            _m["confidence"] = 0.95
    # Reassert pending-Studio honesty after sample/quality boosts — never leave
    # invented preserve @ 0.99 when dest schema was never loaded.
    from services.type_system import destination_is_file_export

    fixed_pending: list[dict] = []
    for m in enriched_mappings:
        row = dict(m)
        # An object store with no catalog read is not a proven type match.
        # Create-new still plans a carrier; calling that preserve invented a
        # fidelity verdict the destination never confirmed.
        if (
            destination_table_exists is None
            and destination_is_file_export(destination_db_type)
            and str(row.get("fidelity") or "") in {"preserve", "normalizing"}
        ):
            row["fidelity"] = FIDELITY_DEST_TYPE_UNREAD
            row["fidelity_reason"] = DEST_TYPE_UNREAD_REASON
        if str(row.get("assignment_strategy") or "") == "pending_dest_schema":
            row["target_type"] = ""
            row["create_new"] = False
            row["requires_review"] = True
            row["fidelity"] = FIDELITY_DEST_TYPE_UNREAD
            row["fidelity_reason"] = DEST_TYPE_UNREAD_REASON
            try:
                row["confidence"] = min(float(row.get("confidence") or 0.55), 0.55)
            except (TypeError, ValueError):
                row["confidence"] = 0.55
            row.pop("mapping_class", None)
        fixed_pending.append(row)
    enriched_mappings = _reconcile_preserve_lossy_review(fixed_pending)

    from services.structural_array import (
        array_strategy_gate_issues,
        parent_key_hint_from_schemas,
        stamp_mapping_array_strategies,
    )

    # Sample-aware Array<Primitive|Object> strategies — JSON default; normalize/hybrid
    # require explicit operator child_table_spec (never silent fan-out).
    enriched_mappings = stamp_mapping_array_strategies(
        enriched_mappings,
        source_samples=source_samples,
        dest_db=destination_db_type or "",
        parent_key_hint=parent_key_hint_from_schemas(
            source_schemas, source_columns
        ),
    )

    transforms = generate_transforms(
        enriched_mappings,
        schema_by_name=schema_by_name,
        target_by_name=target_by_name,
    )
    validation = validate_mappings(enriched_mappings, confidence_threshold=confidence_threshold)
    array_gate = array_strategy_gate_issues(enriched_mappings)
    if array_gate:
        quality_issues = [*quality_issues, *array_gate]
    if quality_issues or coerce_blocks_transfer(coercion_issues):
        validation = {
            **validation,
            "passed": False,
            "issues": [*validation.get("issues", []), *quality_issues],
            "requires_reflexion": True,
        }
    elif sample_quality_report.get("blocks_transfer"):
        validation = {
            **validation,
            "passed": False,
            "issues": [*validation.get("issues", []), *sample_quality_report.get("issues", [])[:10]],
            "requires_reflexion": True,
        }

    from services.data_integrity import run_integrity_audit

    integrity = run_integrity_audit(
        source_columns=source_columns,
        target_columns=target_columns,
        mappings=enriched_mappings,
        source_schemas=source_schemas,
        target_schemas=target_schemas,
        source_samples=source_samples,
        validation_mode=validation_mode,
        destination_db_type=destination_db_type,
        dest_table_exists=destination_table_exists,
    )
    if integrity.get("blocks_transfer"):
        validation = {
            **validation,
            "passed": False,
            "issues": [*validation.get("issues", []), *integrity.get("issues", [])[:15]],
            "requires_reflexion": True,
        }

    plan_summary = mapping_plan_summary(
        source_columns=source_columns,
        target_columns=target_columns,
        mappings=enriched_mappings,
        dropped_sources=dropped,
        invented_targets=invented_blocked,
    )
    from services.confidence_calibration import summarize_mapping_confidence

    plan_summary["confidence_calibration"] = summarize_mapping_confidence(enriched_mappings)
    if unmapped_after_prune:
        plan_summary["entailment_unmapped"] = unmapped_after_prune

    from services.mapping_proof import build_mapping_proof

    mapping_proof = build_mapping_proof(
        enriched_mappings,
        target_columns=target_columns,
        destination_db_type=destination_db_type,
        sync_mode=sync_mode,
        destination_table_exists=destination_table_exists,
    )
    plan_summary["dest_mode"] = mapping_proof.get("dest_mode")
    plan_summary["mapping_proof_summary"] = mapping_proof.get("summary")

    agents_used = [
        "FormatClassifierAgent",
        "ColumnEnrichmentAgent",
        "MappingReasonerAgent",
        "SampleValidatorAgent",
        "MappingQualityAgent",
        "SampleQualityAgent",
        "DataIntegrityAgent",
        "TransformCodegenAgent",
        "ValidationCriticAgent",
        "MappingProofAgent",
    ]
    if llm_meta.get("llm_used"):
        agents_used.insert(3, "LLMMappingAgent")
    if dropped:
        agents_used.insert(3, "EntailmentPruner")

    from services.semantic_mapper import ml_baseline_status

    from services.mapping_engine_contract import stamp_mappings_evidence

    enriched_mappings = stamp_mappings_evidence(enriched_mappings)

    engine = {
        "automapper": "bm25_hungarian_semantic",
        "ml_baseline": ml_baseline_status(),
        "llm": {
            "used": bool(llm_meta.get("llm_used")),
            "strategy": llm_meta.get("strategy") or "deterministic_only",
            "policy": llm_meta.get("llm_policy"),
            "provider": llm_meta.get("llm_provider"),
            "error": llm_meta.get("llm_error"),
            "metadata_only": bool(llm_meta.get("ai_metadata_only")),
            "ai_egress": llm_meta.get("ai_egress"),
        },
        "mapping_engine_contract": override_report or {
            "contract_version": "mapping_engine_contract.v1",
            "note": "Evidence stamped; no prior operator mappings supplied.",
        },
        "deterministic_guarantees": [
            "optimal_bipartite_hungarian",
            "type_compat_penalty",
            "sample_consistency_probe",
            "create_new_type_risk_stamp",
            "g1_g9_preflight",
            "operator_locked_mapping_preserve",
        ],
    }

    from services.db_type_utils import (
        dest_schema_is_recreated_on_overwrite,
        overwrite_replaces_rows,
    )
    from services.shape_contract import classify_dest_exists_shape
    from services.sync_cursor import is_overwrite_sync

    _dest_recreated = is_overwrite_sync(
        sync_mode
    ) and dest_schema_is_recreated_on_overwrite(destination_db_type)
    shape_contract = classify_dest_exists_shape(
        destination_table_exists=destination_table_exists,
        source_columns=list(source_columns or []),
        dest_columns=list(target_columns or []),
        mappings=list(enriched_mappings),
        dest_recreated=_dest_recreated,
        # Relational overwrite keeps the table, replaces the rows — the
        # contract copy must say replace, not "insert more" (QA T21).
        dest_emptied=(
            is_overwrite_sync(sync_mode)
            and not _dest_recreated
            and overwrite_replaces_rows(destination_db_type)
        ),
    )

    return {
        "mappings": enriched_mappings,
        "shape_contract": shape_contract,
        "transforms": transforms,
        "validation": validation,
        "classification": classification,
        "semantic_analysis": semantic_analysis,
        "pruned_sources": dropped,
        "plan_summary": plan_summary,
        "mapping_proof": mapping_proof,
        "quality_issues": quality_issues,
        "coercion_issues": coercion_issues,
        "sample_quality": sample_quality_report,
        "integrity": integrity,
        "agents_used": agents_used,
        "llm": llm_meta,
        "engine": engine,
        "mapping_override_report": override_report,
    }
