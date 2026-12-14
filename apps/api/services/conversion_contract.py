"""Module 12 — Type Conversion Contract + DDL Identity.

Charter:
- Every mapping gets an explicit ConversionClass (never infer silently).
- Never invent precision / scale / timezone without Needs User Approval.
- Map → DDL → Execute must share one fingerprint; divergence fails closed.

This module is the operator-facing SSOT. ``is_lossy_coercion`` remains the
mechanical type-path oracle; ConversionClass is the explainable decision class.
"""

from __future__ import annotations

import hashlib
import json
import logging
from enum import Enum
from typing import Any

logger = logging.getLogger(__name__)

CONVERSION_CONTRACT_VERSION = "conversion_contract.v1"


class ConversionClass(str, Enum):
    """Conversion taxonomy (Phase C3) — never collapse to silent green.

    Charter gate classes (``needs_*`` / ``lossy`` / ``unsupported``) remain the
    Execute blockers. Safe-path subclasses refine former ``lossless`` so Map
    cells explain *why* the path is safe (identity / widen / equivalent / …).
    """

    # --- Safe-path detail (Phase C3 full set) ---
    IDENTITY = "identity"
    EQUIVALENT = "equivalent"
    LOSSLESS = "lossless"
    REPRESENTATION = "representation"
    NORMALIZATION = "normalization"
    WIDENING = "widening"
    # --- Risk / fidelity ---
    NARROWING = "narrowing"
    SEMANTIC = "semantic"
    POTENTIALLY_LOSSY = "potentially_lossy"
    LOSSY = "lossy"
    UNSUPPORTED = "unsupported"
    MANUAL = "manual"
    # --- Gate / operator action (Module 12 charter — keep stable) ---
    NEEDS_TRANSFORM = "needs_transform"
    NEEDS_USER_APPROVAL = "needs_user_approval"
    NEEDS_QUARANTINE = "needs_quarantine"
    NEEDS_MANUAL_MAPPING = "needs_manual_mapping"


# Logical pairs that are not a fidelity-lossy cast but an unsupported domain jump.
# Keep small and explicit — never invent compatibility.
_UNSUPPORTED_LOGICAL_PAIRS: frozenset[tuple[str, str]] = frozenset(
    {
        ("binary", "integer"),
        ("binary", "decimal"),
        ("binary", "boolean"),
        ("binary", "date"),
        ("binary", "datetime"),
        ("struct", "integer"),
        ("struct", "decimal"),
        ("struct", "boolean"),
        ("struct", "date"),
        ("struct", "datetime"),
        ("array", "integer"),
        ("array", "decimal"),
        ("array", "boolean"),
        ("array", "date"),
        ("array", "datetime"),
        ("map", "integer"),
        ("map", "decimal"),
        ("map", "boolean"),
        ("map", "date"),
        ("map", "datetime"),
    }
)


class DdlIdentityError(Exception):
    """Approved Map DDL fingerprint does not match materialize/Execute DDL."""

    def __init__(self, message: str, *, expected: str = "", actual: str = ""):
        super().__init__(message)
        self.expected = expected
        self.actual = actual


def _logical(src: str, tgt: str) -> tuple[str, str]:
    from services.decision_kernel.types import normalize_logical_type

    return normalize_logical_type(src), normalize_logical_type(tgt)


def invents_unproven_capacity(
    source_type: str,
    target_type: str,
    *,
    dest_db: str = "",
) -> bool:
    """True when dest stamp invents precision/scale/TZ the source never proved."""
    from services.decision_kernel.types import normalize_logical_type
    from services.type_system import (
        LOGICAL_DECIMAL,
        bare_decimal_lands_dialect_floor,
        bignumeric_capacity_would_invent,
        decimal_params_would_narrow,
        is_timezone_polarity_loss,
        parse_numeric_precision_scale,
    )

    # The dialect's own fixed-point floor keeps every source digit, so it is not
    # a collapse — but the source never declared that scale, so the operator
    # still sees the invent chip. Fidelity and invent are two verdicts.
    if bare_decimal_lands_dialect_floor(source_type, target_type, dest_db=dest_db):
        return True
    if decimal_params_would_narrow(source_type, target_type, dest_db=dest_db):
        sp, ss = parse_numeric_precision_scale(source_type)
        tp, ts = parse_numeric_precision_scale(target_type)
        # Bare → parametric or proven → bare: invent / invent-default.
        # Postgres bare NUMERIC is unbounded — not an invent (helper already False).
        if (sp is None and ss is None and (tp is not None or ts is not None)) or (
            tp is None and ts is None and (sp is not None or ss is not None)
        ):
            return True
    if bignumeric_capacity_would_invent(source_type, target_type):
        return True
    if is_timezone_polarity_loss(source_type, target_type, dest_db=dest_db):
        return True
    # Bare temporal → dialect FSP invent (e.g. TIMESTAMP → DATETIME2(7)).
    src_l = normalize_logical_type(source_type)
    tgt_l = normalize_logical_type(target_type)
    if src_l in {"datetime", "date", "time"} and tgt_l in {"datetime", "date", "time"}:
        src_u = (source_type or "").upper().replace(" ", "")
        tgt_u = (target_type or "").upper().replace(" ", "")
        src_has_fsp = "(" in src_u
        tgt_has_fsp = "(" in tgt_u
        if not src_has_fsp and tgt_has_fsp:
            return True
    # INTEGER→DECIMAL(p,s>0) invents fractional scale the integer never proved.
    # Zero-scale NUMBER/DECIMAL is the dest integer carrier (Snowflake NUMBER(38,0))
    # — that is lossless widening, not an invented scale.
    if src_l in {"integer", "bigint", "smallint", "tinyint"} and tgt_l == "decimal":
        tp, ts = parse_numeric_precision_scale(target_type)
        if ts == 0:
            return False
        if tp is not None or ts is not None:
            return True
    # Bare/unbounded string → VARCHAR(n) invents length the source never proved.
    if src_l in {"string", "text"} and tgt_l in {"string", "text"}:
        from services.type_system import parse_string_carrier_width

        src_w = parse_string_carrier_width(source_type)
        tgt_w = parse_string_carrier_width(target_type)
        if tgt_w is not None and src_w is None:
            return True
    _ = LOGICAL_DECIMAL  # documented domain; invent handled above
    return False


def _safe_path_conversion_class(
    source_type: str,
    target_type: str,
    *,
    dest_db: str = "",
) -> ConversionClass:
    """Refine a non-lossy path into Identity / Widening / Equivalent / …"""
    from services.decision_kernel.types import normalize_logical_type
    from services.type_system import (
        integer_bit_width,
        integer_storage_bounds,
        parse_numeric_precision_scale,
    )

    src_u = (source_type or "").strip().upper().replace(" ", "")
    tgt_u = (target_type or "").strip().upper().replace(" ", "")
    if src_u and src_u == tgt_u:
        return ConversionClass.IDENTITY

    src_l = normalize_logical_type(source_type)
    tgt_l = normalize_logical_type(target_type)

    # Integer → zero-scale NUMBER/DECIMAL is the dest integer carrier (widening).
    if src_l in {"integer", "bigint", "smallint", "tinyint"} and tgt_l == "decimal":
        _p, _s = parse_numeric_precision_scale(target_type)
        if _s == 0:
            return ConversionClass.WIDENING
    if src_l == tgt_l:
        sw = integer_bit_width(source_type)
        tw = integer_bit_width(target_type)
        if sw is None or tw is None:
            # Ambiguous ``INT``/``INTEGER`` keyword: invent refuses a width, but
            # the *storage* SSOT resolves it per engine so INTEGER → BIGINT
            # still reads as widening instead of a vague "equivalent".
            src_b = integer_storage_bounds(source_type, dest_db=dest_db)
            tgt_b = integer_storage_bounds(target_type, dest_db=dest_db)
            if src_b and tgt_b:
                sw = src_b[1].bit_length()
                tw = tgt_b[1].bit_length()
        if sw is not None and tw is not None:
            if tw > sw:
                return ConversionClass.WIDENING
            if tw < sw:
                return ConversionClass.NARROWING
        # Same logical family, different native spelling (e.g. INT8 vs BIGINT).
        if src_u != tgt_u:
            return ConversionClass.EQUIVALENT
        return ConversionClass.IDENTITY

    # Cross-logical but oracle said non-lossy (e.g. specialty wire preserve).
    if src_l in {"string", "text"} and tgt_l in {"string", "text"}:
        return ConversionClass.REPRESENTATION
    return ConversionClass.LOSSLESS


def classify_conversion(
    source_type: str,
    target_type: str,
    *,
    dest_db: str = "",
    transform: str | None = "none",
    risk_acknowledged: bool = False,
    mapped: bool = True,
    population: Any = None,
) -> dict[str, Any]:
    """Classify one source→target path into the charter ConversionClass.

    Never returns a safe-path class when invent / lossy / unsupported evidence
    exists. Safe paths are refined (identity/widening/…) per Phase C3.
    """
    from services.decision_kernel.types import is_lossy_coercion
    from services.mapping_proof import transform_fidelity

    src = (source_type or "").strip()
    tgt = (target_type or "").strip()
    if not mapped or not src or not tgt:
        return {
            "conversion_class": ConversionClass.NEEDS_MANUAL_MAPPING.value,
            "reason": "Column is unmapped or missing declared types — manual mapping required.",
            "invents_capacity": False,
            "lossy": False,
            "requires_risk_contract": False,
            "contract_version": CONVERSION_CONTRACT_VERSION,
        }

    src_l, tgt_l = _logical(src, tgt)
    if (src_l, tgt_l) in _UNSUPPORTED_LOGICAL_PAIRS:
        return {
            "conversion_class": ConversionClass.UNSUPPORTED.value,
            "reason": f"{src} → {tgt} is an unsupported domain jump ({src_l}→{tgt_l}).",
            "invents_capacity": False,
            "lossy": True,
            "requires_risk_contract": False,
            "contract_version": CONVERSION_CONTRACT_VERSION,
        }

    from services.source_engine_semantics import instant_kept_label_lost

    kept_instant = instant_kept_label_lost(src, tgt, dest_db=dest_db)
    invent = invents_unproven_capacity(src, tgt, dest_db=dest_db) and not kept_instant
    # Measured cells decide a declared narrowing (D148): TIMESTAMPTZ(6) → a
    # millisecond instant is not lossy until a value actually has a finer digit.
    lossy = bool(is_lossy_coercion(src, tgt, dest_db=dest_db, population=population))
    t_fid = transform_fidelity(transform)

    if invent and not risk_acknowledged:
        return {
            "conversion_class": ConversionClass.NEEDS_USER_APPROVAL.value,
            "reason": (
                f"{src} → {tgt} invents precision, scale, FSP, or timezone polarity "
                "the source never proved — mint a Migration Risk Contract before Execute."
            ),
            "invents_capacity": True,
            "lossy": True,
            "requires_risk_contract": True,
            "contract_version": CONVERSION_CONTRACT_VERSION,
        }

    if lossy and not risk_acknowledged:
        detail = _safe_path_conversion_class(src, tgt, dest_db=dest_db)
        return {
            "conversion_class": ConversionClass.NEEDS_USER_APPROVAL.value,
            "reason": (
                f"{src} → {tgt} is lossy — Accept risk / Risk Contract required "
                "(never silent continue)."
            ),
            "invents_capacity": invent,
            "lossy": True,
            "requires_risk_contract": True,
            "detail_class": detail.value,
            "contract_version": CONVERSION_CONTRACT_VERSION,
        }

    if lossy and risk_acknowledged:
        detail = _safe_path_conversion_class(src, tgt, dest_db=dest_db)
        ack_class = (
            ConversionClass.NARROWING
            if detail is ConversionClass.NARROWING
            else ConversionClass.LOSSY
        )
        return {
            "conversion_class": ack_class.value,
            "reason": f"{src} → {tgt} is lossy under an approved Risk Contract.",
            "invents_capacity": invent,
            "lossy": True,
            "requires_risk_contract": False,
            "contract_version": CONVERSION_CONTRACT_VERSION,
        }

    if t_fid == "mutate":
        return {
            "conversion_class": ConversionClass.NEEDS_TRANSFORM.value,
            "reason": f"Transform '{transform}' rewrites values — transform contract required.",
            "invents_capacity": False,
            "lossy": False,
            "requires_risk_contract": False,
            "contract_version": CONVERSION_CONTRACT_VERSION,
        }

    if t_fid == "lossy_cast":
        return {
            "conversion_class": ConversionClass.NEEDS_QUARANTINE.value,
            "reason": (
                f"Parsed via '{transform}'; type path holds, but unparseable values "
                "quarantine rather than write."
            ),
            "invents_capacity": False,
            "lossy": False,
            "requires_risk_contract": False,
            "contract_version": CONVERSION_CONTRACT_VERSION,
        }

    safe = _safe_path_conversion_class(src, tgt, dest_db=dest_db)
    out = {
        "conversion_class": safe.value,
        "reason": f"{src} → {tgt} round-trips without invent or declared loss ({safe.value}).",
        "invents_capacity": False,
        "lossy": False,
        "requires_risk_contract": False,
        "contract_version": CONVERSION_CONTRACT_VERSION,
    }
    # A declared tick past the destination's ceiling (SQL Server datetime2(7)
    # into a microsecond carrier) is not a blocker while no measured value uses
    # the extra digit (D372), but it does not "round-trip": say what may be lost
    # instead of grading it a plain safe path (Accuracy A6).
    from services.decision_kernel.type_invent import temporal_tick_disclosure

    # Every part that applies, in one sentence: a 7th digit not measured, a
    # value-dependent loss, and an offset label the instant leaves behind.
    parts = [
        temporal_tick_disclosure(src, tgt, dest_db=dest_db, population=population),
        _value_dependent_loss(src, tgt, dest_db=dest_db) if population is None else "",
    ]
    if kept_instant and ("zone-less" in kept_instant or not any("the offset is not" in p for p in parts if p)):
        parts.append(kept_instant)
    unmeasured = "; ".join(p.rstrip(".") for p in parts if p)
    if unmeasured:
        out["reason"] = (
            f"{src} → {tgt} keeps every value up to the destination's precision; {unmeasured}"
        )
        out["unmeasured_loss"] = unmeasured
    return out


def _value_dependent_loss(src: str, tgt: str, *, dest_db: str = "") -> str:
    """A loss that depends on values nobody measured yet, guarded at write time.

    Graded with this sentence rather than as a plain round trip (accuracy
    review 8): MongoDB dates keep milliseconds (the writer refuses a value with
    a finer digit), MySQL JSON keeps numbers as IEEE doubles (preflight refuses
    a document with a number beyond one), Redshift VARCHAR stops at 65535
    bytes, MySQL TINYINT(1) is not a boolean. A dropped UTC offset is not
    value-dependent but is disclosed the same way (the product loads the
    instant, D136); whether it should need a Risk Contract is an owner call.
    """
    import re

    from services.decision_kernel.types import normalize_logical_type
    from services.dest_dialect_facts import _normalize_dest_db
    from services.document_instant import is_document_instant_token, source_fractional_digits
    from services.source_engine_scope import active_source_engine
    from services.type_system import parse_string_carrier_width

    from services.source_engine_semantics import offset_dropped

    dest = _normalize_dest_db(dest_db) if dest_db else ""
    engine = (active_source_engine() or "").strip().lower()
    src_l = normalize_logical_type(src)
    offset = offset_dropped(src, tgt, dest_db=dest_db)
    if offset:
        return f"{offset}; the instant is loaded, the offset is not"
    if is_document_instant_token(dest_db, tgt) and src_l == "datetime":
        digits = source_fractional_digits(src)
        if digits is None:
            digits = 6 if engine in {"postgresql", "postgres"} else 7 if engine in {"sqlserver", "mssql"} else 0
        if digits > 3:
            return (f"{src} → {tgt} (milliseconds): sub-millisecond digits were not measured; "
                    "the write refuses a value that has one")
    if (src_l == "json" and dest in {"mysql", "mariadb"} and engine not in {"mysql", "mariadb"}
            and tgt.strip().upper().startswith("JSON")):
        return (f"{src} → {tgt}: MySQL JSON keeps numbers as IEEE doubles; numbers were not measured, "
                "and preflight refuses a document holding one a double cannot keep")
    if (engine in {"mysql", "mariadb"} and "".join(src.upper().split()).startswith("TINYINT(1)")
            and normalize_logical_type(tgt) == "boolean"):
        return (f"{src} → {tgt}: MySQL TINYINT(1) holds -128..127 (the (1) is a display width); "
                "values other than 0 and 1 were not measured")
    if dest == "redshift" and src_l in {"string", "text"} and parse_string_carrier_width(src) is None:
        m = re.search(r"\(\s*(\d+)\s*\)", tgt or "")
        if m and int(m.group(1)) >= 65535:
            return (f"{src} → {tgt}: Redshift VARCHAR stops at 65535 bytes; longer values were "
                    "not measured")
    return ""


_CREATE_NEW_CLASS_LABELS: dict[ConversionClass, str] = {
    ConversionClass.IDENTITY: "identity",
    ConversionClass.EQUIVALENT: "lossless equivalent",
    ConversionClass.WIDENING: "lossless widening",
    ConversionClass.LOSSLESS: "lossless widening",
    ConversionClass.REPRESENTATION: "lossless representation",
    ConversionClass.NORMALIZATION: "lossless normalization",
}


def create_new_mapping_reason(
    source_type: str,
    dest_native: str,
    *,
    dest_db: str = "",
) -> str:
    """Operator Why text for confirmed-missing dest — class, not a flat 'identity'."""
    classified = classify_conversion(
        source_type,
        dest_native,
        dest_db=dest_db,
        transform="none",
    )
    raw = str(classified.get("conversion_class") or "")
    try:
        cls = ConversionClass(raw)
    except ValueError:
        cls = ConversionClass.LOSSLESS
    if cls == ConversionClass.NEEDS_USER_APPROVAL:
        label = "projected CREATE — capacity not dest-proven"
    elif classified.get("unmeasured_loss"):
        label = "keeps values within the destination's limits; a value beyond them would be truncated"
    else:
        label = _CREATE_NEW_CLASS_LABELS.get(cls, raw.replace("_", " ") or "projected CREATE")
    return (
        f"New destination table — {label}; "
        f"types will CREATE on first write as {dest_native}"
    )


def classify_mapping(
    mapping: dict[str, Any],
    *,
    declared_source_type: str = "",
    declared_target_type: str = "",
    destination_db_type: str = "",
) -> dict[str, Any]:
    """Classify one mapping row (charter ConversionClass)."""
    src = str(
        declared_source_type
        or mapping.get("source_type")
        or mapping.get("inferred_type")
        or ""
    )
    tgt = str(
        declared_target_type
        or mapping.get("target_type")
        or mapping.get("dest_type")
        or ""
    )
    intentional_omit = bool(
        mapping.get("intentional_omit") or mapping.get("intentionalOmit")
    )
    mapped = bool(mapping.get("source") and mapping.get("target")) and not intentional_omit
    # Boolean ack alone never clears invent/lossy — verified continue-policy only.
    try:
        from services.migration_risk_contract import mapping_has_clearing_risk_contract

        cleared = mapping_has_clearing_risk_contract(mapping)
    except Exception:
        cleared = False
    return classify_conversion(
        src,
        tgt,
        dest_db=destination_db_type,
        transform=str(mapping.get("transform") or "none"),
        risk_acknowledged=cleared,
        mapped=mapped,
    )


def ddl_identity_columns(
    mappings: list[dict[str, Any]] | None,
    *,
    dest_db: str = "",
) -> list[dict[str, str]]:
    """Canonical destination DDL each mapping row materializes to.

    Identity is the *physical column contract*: target name plus the DDL the
    destination will actually receive. Map stamp spelling is deliberately not
    part of it — a live catalog reporting ``VARCHAR(255) COLLATE utf8mb4_…``
    for the operator's ``VARCHAR(255)`` materializes to the same column, and
    so does ``TIMESTAMP`` vs ``TIMESTAMP_NTZ(6)`` on MySQL. Transforms are the
    conversion contract's concern (Decision Artifact), not DDL.

    A stamp that cannot be materialized keeps its raw text, marked, so an
    unmaterializable stamp never hashes equal to a materialized one.
    """
    from services.decision_kernel.types import materialize_dest_ddl

    rows: list[dict[str, str]] = []
    for m in mappings or []:
        if not isinstance(m, dict):
            continue
        if bool(m.get("intentional_omit") or m.get("intentionalOmit")):
            continue
        src = str(m.get("source") or "").strip()
        tgt = str(m.get("target") or "").strip()
        if not src or not tgt:
            continue
        stamp = str(m.get("target_type") or m.get("dest_type") or "").strip()
        src_type = str(m.get("source_type") or m.get("inferred_type") or "")
        wire = (
            str(materialize_dest_ddl(dest_db, stamp, source_type=src_type) or "")
            if stamp
            else ""
        )
        if stamp and not wire:
            wire = f"unmaterialized:{stamp}"
        rows.append({"source": src, "target": tgt, "materialized_ddl": wire})
    rows.sort(key=lambda r: (r["source"], r["target"]))
    return rows


def approved_mapping_ddl_fingerprint(
    mappings: list[dict[str, Any]] | None,
    *,
    dest_db: str = "",
) -> str:
    """Stable hash of approved Map stamps after ``materialize_dest_ddl``.

    Map → materialize must equal Execute CREATE/ALTER stamps. Any drift changes
    this fingerprint and requires re-validation.
    """
    payload: dict[str, Any] = {
        "version": CONVERSION_CONTRACT_VERSION,
        "dest_db": (dest_db or "").strip().lower(),
        "columns": ddl_identity_columns(mappings, dest_db=dest_db),
    }
    streams = getattr(mappings, "stream_maps", None)
    if streams:
        # Each stream's own rows, in stream order (security re-check F1c).
        payload["streams"] = [
            {"name": name, "columns": ddl_identity_columns(rows, dest_db=dest_db)}
            for name, rows in streams
        ]
    blob = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


class StreamBoundMaps(list):
    """Map rows plus every selected stream's own rows that differ from them.

    ``approved_mapping_ddl_fingerprint`` (the DDL identity, and the Decision
    Artifact's ``ddl_identity_hash``) hashes ``stream_maps`` too, so a stream's
    Map is approved exactly like the top-level one.
    """

    stream_maps: list[tuple[str, list[dict[str, Any]]]] = []
    stream_value_maps: list[tuple[str, list[dict[str, Any]]]] = []


def carry_stream_maps(rows: list[Any], source: Any) -> list[Any]:
    """``rows`` keeping ``source``'s per-stream rows (a plain list when it has none)."""
    streams = getattr(source, "stream_maps", None)
    value_streams = getattr(source, "stream_value_maps", None)
    if not streams and not value_streams:
        return rows
    out = StreamBoundMaps(rows)
    out.stream_maps = list(streams or [])
    out.stream_value_maps = list(value_streams or [])
    return out


def bind_stream_maps(
    mappings: list[Any] | None,
    stream_contracts: list[Any] | None,
    *,
    dest_db: str = "",
) -> StreamBoundMaps:
    """``mappings`` with each selected stream's own rows bound in (F1c).

    A stream whose rows equal the top-level Map (compared as the operator's
    rows, before any legacy-column adoption) adds nothing, so an approval
    stamped before per-stream binding existed still holds; a stream that
    differs is hashed, by name and in stream order.
    """
    from services.target_name_legacy import operator_rows

    out = StreamBoundMaps(list(mappings or []))
    top = ddl_identity_columns(operator_rows(out), dest_db=dest_db)
    streams: list[tuple[str, list[dict[str, Any]]]] = []
    value_streams: list[tuple[str, list[dict[str, Any]]]] = []
    for contract in stream_contracts or []:
        c = contract if isinstance(contract, dict) else getattr(contract, "__dict__", {})
        name = str(c.get("name") or "")
        own = c.get("mappings")
        if not name or c.get("selected", True) is False or not isinstance(own, list) or not own:
            continue
        rows = operator_rows(own)
        value_streams.append((name, rows))
        if ddl_identity_columns(rows, dest_db=dest_db) != top:
            streams.append((name, rows))
    out.stream_maps = streams
    out.stream_value_maps = value_streams
    return out


def ddl_identity_divergence(
    approved_columns: list[dict[str, Any]] | None,
    mappings: list[dict[str, Any]] | None,
    *,
    dest_db: str = "",
    limit: int = 5,
) -> list[str]:
    """Per-column ``approved → current`` lines for a fingerprint mismatch.

    Empty when the approved column set was not carried alongside the hash: a
    hash alone cannot name what diverged, and inventing a cause is worse than
    saying nothing.
    """
    if not approved_columns:
        return []
    approved = {
        (str(r.get("target") or ""), str(r.get("source") or "")): str(
            r.get("materialized_ddl") or ""
        )
        for r in approved_columns
        if isinstance(r, dict)
    }
    current = {
        (r["target"], r["source"]): r["materialized_ddl"]
        for r in ddl_identity_columns(mappings, dest_db=dest_db)
    }
    lines: list[str] = []
    for key in sorted(set(approved) | set(current)):
        was, now = approved.get(key), current.get(key)
        if was == now:
            continue
        col = key[0] or key[1]
        if was is None:
            lines.append(f"{col}: not in approved Map → {now}")
        elif now is None:
            lines.append(f"{col}: {was} → dropped from Map")
        else:
            lines.append(f"{col}: {was} → {now}")
    return lines[:limit]


def assert_ddl_identity(
    approved_fingerprint: str,
    mappings: list[dict[str, Any]] | None,
    *,
    dest_db: str = "",
    approved_columns: list[dict[str, Any]] | None = None,
    allow_previous_release: bool = False,
) -> str:
    """Fail closed when materialize/Execute DDL diverges from approved Map.

    ``allow_previous_release``: the caller also enforces a Decision Artifact
    stamp, which matches the previous release's type rules only for a stamp
    in a previous-release format. Only then may this fingerprint, which has no
    format of its own, be matched under those rules too (review 2, item 5).
    """
    expected = (approved_fingerprint or "").strip().lower()
    if not expected:
        raise DdlIdentityError(
            "No approved DDL fingerprint — re-run Validate before Execute.",
            expected="",
            actual="",
        )
    actual = approved_mapping_ddl_fingerprint(mappings, dest_db=dest_db)
    if actual.lower() != expected:
        # Review Q1: the previous release's type rules gave this unchanged Map
        # a different DDL (bit(1) -> BOOLEAN, varbit -> BIT(64)). Its stamp
        # still names it; the destination keeps whatever it already has.
        from services.decision_kernel.legacy_rules import legacy_plan_rules

        if allow_previous_release:
            with legacy_plan_rules():
                legacy = approved_mapping_ddl_fingerprint(mappings, dest_db=dest_db)
            if legacy.lower() == expected:
                return legacy
        diverged = ddl_identity_divergence(
            approved_columns, mappings, dest_db=dest_db
        )
        detail = f" Diverged: {'; '.join(diverged)}." if diverged else ""
        raise DdlIdentityError(
            "DDL identity mismatch — Map stamp / materialize diverged from last "
            f"Validate approval. Re-validate before Execute.{detail}",
            expected=expected,
            actual=actual,
        )
    return actual


def ddl_identity_report(
    mappings: list[dict[str, Any]] | None,
    *,
    dest_db: str = "",
    approved_fingerprint: str | None = None,
) -> dict[str, Any]:
    """Honesty stamp for proof packs / Validate."""
    fp = approved_mapping_ddl_fingerprint(mappings, dest_db=dest_db)
    approved = (approved_fingerprint or "").strip().lower()
    matches = (not approved) or (fp.lower() == approved)
    return {
        "contract_version": CONVERSION_CONTRACT_VERSION,
        "ddl_identity_hash": fp,
        "columns": ddl_identity_columns(mappings, dest_db=dest_db),
        "approved_ddl_identity_hash": approved or None,
        "matches_approved": matches,
        "dest_db": (dest_db or "").strip().lower(),
        "note": (
            "Map→materialize fingerprint. Execute must match or re-validate."
            if matches
            else "Fingerprint diverged from approved Validate — Execute must fail closed."
        ),
    }
