"""Mapping proof payload — honest operator evidence for any source×dest pair.

Single source of truth for Map/Validate "how this map works" surfaces.
Never invents 0.99 confidence or silent-no-loss claims.
"""

from __future__ import annotations

import logging
from typing import Any

from services.decision_kernel import (
    ddl_type,
    is_lossy_coercion,
    materialize_dest_ddl,
    normalize_logical_type,
)

# Transforms that mutate string content (fidelity risk even when intentional).
_MUTATING_TRANSFORMS = frozenset({
    "trim",
    "trim_id",
    "upper",
    "lower",
    "hash_pii",
    "mask_pii",
    "redact",
    "strip_controls",
    "normalize_unicode",
    "phone",
    "email",
    "url",
    "iban",
    "postal",
    "currency",
    "percentage",
    "base64",
})

_LOSSY_CAST_TRANSFORMS = frozenset({
    "decimal",
    "integer",
    "boolean",
    "date",
    "datetime",
    "time",
    "uuid",
    "json",
    "binary",
})

_PRESERVE_TRANSFORMS = frozenset({"none", "identity", ""})

IDENTITY_PASSTHROUGH_CONF_CAP = 0.93


def _exact_uuid_wire_row(mapping: dict) -> bool:
    """Native UUID or an exact 36-char wire. Both score 1.0 (D72)."""
    from services.type_system import uuid_exact_wire_carrier

    src = str(mapping.get("source_type") or mapping.get("inferred_type") or "")
    tgt = str(mapping.get("target_type") or mapping.get("dest_type") or "")
    return (
        normalize_logical_type(src) == "uuid"
        and uuid_exact_wire_carrier(tgt)
    )

QUARANTINE_POSTURE = (
    "Bad or unparseable rows are held out of the primary write and surfaced in "
    "quarantine for review — Datawrap does not silently drop them or invent NULL "
    "in place (coerce_null policy only)."
)

DELIVERY_SEMANTICS = (
    "Default delivery is at-least-once with upsert/idempotent write where supported. "
    "Exactly-once and at-most-once are not claimed (at-most-once would allow silent loss)."
)


def transform_fidelity(transform: str | None) -> str:
    """Classify transform risk: preserve | mutate | lossy_cast."""
    t = (transform or "none").strip().lower()
    # Aliases grade as their engine id — ``cast_integer``/``to_int`` land in
    # _LOSSY_CAST_TRANSFORMS via ``integer`` instead of silently grading
    # "mutate"/"preserve" next to an identical column (D40).
    try:
        from services.transform_engine import normalize_engine_transform

        resolved = normalize_engine_transform(t)
        if resolved:
            t = str(resolved).lower()
    except Exception:
        pass
    if t in _PRESERVE_TRANSFORMS:
        return "preserve"
    if t in _LOSSY_CAST_TRANSFORMS:
        return "lossy_cast"
    if t in _MUTATING_TRANSFORMS:
        return "mutate"
    return "mutate"


def _mapping_population(mapping: dict, population: list | None) -> list | None:
    """Measured cells for this column, or None when nobody sampled it."""
    if population is not None:
        return list(population)
    for key in ("samples", "sample_values", "preview_values"):
        raw = mapping.get(key)
        if isinstance(raw, (list, tuple)) and raw:
            return list(raw)[:256]
    return None


def mapping_fidelity(
    mapping: dict,
    *,
    declared_source_type: str = "",
    declared_target_type: str = "",
    destination_db_type: str = "",
    dest_table_exists: bool | None = None,
    population: list | None = None,
) -> dict[str, object]:
    """Canonical per-column fidelity verdict for one mapping.

    The transform name alone is not the verdict. ``transform_fidelity`` calls a
    ``decimal`` parse "lossy_cast" even when ``DECIMAL(12,2) → DECIMAL(12,2)``
    loses nothing, and — far worse — calls ``VARCHAR(255) → VARCHAR(50)`` with an
    identity transform "preserve" while the write silently truncates. The type
    path is the stronger evidence, so :func:`is_lossy_coercion` decides first and
    the transform only classifies what is left.

    Every surface (Map list, column review, proof drawer, Pilot plan) must read
    this one verdict. Re-deriving risk per component is how the same column ends
    up green in one panel and red in another.

    Pass the declared schema types when the caller has them. ``ddl_carrier_type``
    deliberately collapses ``VARCHAR(500)`` to ``VARCHAR`` on the mapping, which
    would hide a 500→40 truncation from the only check that can catch it.
    """
    src_type = str(
        declared_source_type
        or mapping.get("source_type")
        or mapping.get("inferred_type")
        or "VARCHAR"
    )
    stamp = str(
        declared_target_type
        or mapping.get("target_type")
        or mapping.get("dest_type")
        or ""
    ).strip()
    create_new = bool(mapping.get("create_new")) or str(
        mapping.get("assignment_strategy") or ""
    ) in {"identity_passthrough", "create_compatible_new"}
    transform = str(mapping.get("transform") or "none")
    t_fidelity = transform_fidelity(transform)
    dest = (destination_db_type or "").strip().lower()
    # Existing match without Map/Studio stamp: refuse source_type invent for a
    # false-green preserve verdict (partial Studio honesty).
    # A confirmed-missing target is create, not an unread collapse.
    if dest_table_exists is False and not stamp:
        from services.conversion_contract import ConversionClass

        return {
            "verdict": "will_create",
            "reason": (
                "Destination object does not exist yet — the column will be "
                "created from the source type. This is not a fidelity collapse."
            ),
            "type_narrowing": False,
            "transform_fidelity": t_fidelity,
            "conversion_class": ConversionClass.LOSSLESS.value,
            "invents_capacity": False,
            "requires_risk_contract": False,
        }
    if not stamp and not create_new:
        from services.conversion_contract import ConversionClass

        return {
            "verdict": "cast",
            "reason": (
                "Destination type pending Studio/Map stamp — refuse source_type "
                "invent for fidelity (confirm live schema or stamp Map)."
            ),
            "type_narrowing": True,
            "transform_fidelity": t_fidelity,
            "conversion_class": ConversionClass.NEEDS_QUARANTINE.value,
            "invents_capacity": False,
            "requires_risk_contract": True,
        }
    # Create-new: prefer Map stamp, else dialect create-new physical — never
    # green UUID→UUID when writers emit STRING(36) (BQ invent cliff).
    if create_new and not stamp:
        from services.conversion_contract import ConversionClass

        if not dest:
            return {
                "verdict": "cast",
                "reason": (
                    "Create-new destination type pending Map stamp / dest_db — "
                    "refuse source_type identity invent for fidelity."
                ),
                "type_narrowing": True,
                "transform_fidelity": t_fidelity,
                "conversion_class": ConversionClass.NEEDS_QUARANTINE.value,
                "invents_capacity": False,
                "requires_risk_contract": True,
            }
        try:
            from services.decision_kernel import create_new_mapping_target_type

            proof_samples = None
            for key in ("samples", "sample_values", "preview_values"):
                raw = mapping.get(key)
                if raw:
                    proof_samples = [str(x) for x in list(raw)[:32]]
                    break
            tgt_type = str(
                create_new_mapping_target_type(
                    src_type, dest, samples=proof_samples
                )
                or ""
            ).strip()
        except Exception:
            tgt_type = ""
        if not tgt_type:
            # Never fall back to source identity (UUID→UUID false-green).
            return {
                "verdict": "cast",
                "reason": (
                    f"Create-new physical stamp unavailable for {src_type} on "
                    f"{dest} — refuse source_type identity invent for fidelity."
                ),
                "type_narrowing": True,
                "transform_fidelity": t_fidelity,
                "conversion_class": ConversionClass.NEEDS_QUARANTINE.value,
                "invents_capacity": False,
                "requires_risk_contract": True,
            }
    else:
        tgt_type = stamp or src_type

    from services.timezone_policy import effective_source_type as _tz_effective

    from services.document_instant import document_instant_utc_invent

    if document_instant_utc_invent(
        _tz_effective(src_type, transform), tgt_type, dest_db=dest
    ):
        from services.conversion_contract import ConversionClass

        return {
            "verdict": "lossy_cast",
            "reason": (
                f"{src_type} → {tgt_type} stamps a zone the source never proved: "
                "this store holds instants only, so every row is written as if "
                "its wall clock were UTC. Declare the source zone, or accept the "
                "UTC-normalize risk."
            ),
            "type_narrowing": False,
            "transform_fidelity": t_fidelity,
            "conversion_class": ConversionClass.NEEDS_TRANSFORM.value,
            "invents_capacity": False,
            "requires_risk_contract": True,
        }

    measured = _mapping_population(mapping, population)
    if is_lossy_coercion(
        _tz_effective(src_type, transform),
        tgt_type,
        dest_db=dest,
        dest_table_exists=dest_table_exists,
        population=measured,
    ):
        from services.conversion_contract import classify_conversion
        from services.document_instant import (
            is_document_instant_token,
            population_fits_document_instant,
        )
        from services.migration_risk_contract import mapping_has_clearing_risk_contract

        instant_narrow = (
            is_document_instant_token(dest, tgt_type)
            and population_fits_document_instant(measured) is False
        )
        # A bare risk_acknowledged flag does not license a millisecond truncation.
        cleared = (
            mapping_has_clearing_risk_contract(mapping)
            if instant_narrow
            else bool(mapping.get("risk_acknowledged") or mapping.get("riskAcknowledged"))
        )
        conv = classify_conversion(
            src_type,
            tgt_type,
            dest_db=dest,
            transform=transform,
            risk_acknowledged=cleared,
            population=measured,
        )
        if instant_narrow:
            reason = (
                f"{src_type} → date keeps milliseconds. Measured values have "
                "sub-millisecond digits. Accept that truncation with a "
                "continue-policy Migration Risk Contract, or map the column to "
                "a string to keep every digit."
            )
        else:
            reason = f"{src_type} → {tgt_type} can lose precision, range, or domain."
        return {
            "verdict": "lossy_cast",
            "reason": reason,
            "type_narrowing": True,
            "transform_fidelity": t_fidelity,
            "conversion_class": conv["conversion_class"],
            "invents_capacity": conv["invents_capacity"],
            "requires_risk_contract": conv["requires_risk_contract"],
        }
    from services.decision_kernel.type_invent import temporal_tick_disclosure

    # D372/R3: not lossy on what was measured, but a sample is not every row.
    tick_note = temporal_tick_disclosure(
        _tz_effective(src_type, transform), tgt_type, dest_db=dest, population=measured
    )
    if t_fidelity == "mutate":
        from services.conversion_contract import ConversionClass

        return {
            "verdict": "mutate",
            "reason": f"Transform '{transform}' rewrites values before write.",
            "type_narrowing": False,
            "transform_fidelity": t_fidelity,
            "conversion_class": ConversionClass.NEEDS_TRANSFORM.value,
            "invents_capacity": False,
            "requires_risk_contract": False,
        }
    if t_fidelity == "lossy_cast":
        from services.conversion_contract import ConversionClass

        # Type path already proven non-lossy above. Typed parse (decimal/integer/…)
        # is a quarantine guard for dirty cells — not precision invent. Create-new
        # and same-family carriers are equivalent (preserve), so Map does not spam
        # Review/Risk Contract on Excel DECIMAL → Postgres NUMERIC.
        return {
            "verdict": "preserve",
            "reason": (
                f"{src_type} → {tgt_type} is equivalent"
                f"{' (create-new)' if create_new else ''}; "
                f"'{transform}' parse guards quarantine unparseable cells only."
            ),
            "type_narrowing": False,
            "transform_fidelity": t_fidelity,
            "conversion_class": ConversionClass.LOSSLESS.value,
            "invents_capacity": False,
            "requires_risk_contract": False,
            "parse_guard": transform,
        }
    src_tok = src_type.strip().lower().split("(")[0].strip()
    tgt_tok = (stamp or tgt_type or "").strip().lower().split("(")[0].strip()
    if src_tok != tgt_tok and {src_tok, tgt_tok} == {"json", "jsonb"}:
        # jsonb stores the parsed document: whitespace, key order and duplicate
        # keys normalize on write. The JSON *value* is equal; the bytes are not —
        # "preserve" overclaims a verbatim round-trip (C07 minor).
        from services.conversion_contract import ConversionClass

        return {
            "verdict": "normalizing",
            "reason": (
                f"{src_type} → {tgt_type}: jsonb re-serializes the document — "
                "whitespace, key order and duplicate keys normalize on write; "
                "the JSON value stays equal but the bytes do not round-trip."
            ),
            "type_narrowing": False,
            "transform_fidelity": t_fidelity,
            "conversion_class": ConversionClass.LOSSLESS.value,
            "invents_capacity": False,
            "requires_risk_contract": False,
        }

    from services.conversion_contract import ConversionClass

    return {
        "verdict": "preserve",
        "reason": tick_note or f"{src_type} → {tgt_type} round-trips without loss.",
        "type_narrowing": False,
        "transform_fidelity": t_fidelity,
        # A tick the sample did not show is equivalent on what was read, not
        # proven lossless; the plan discloses it (temporal_tick_disclosure).
        "conversion_class": (ConversionClass.EQUIVALENT if tick_note else ConversionClass.LOSSLESS).value,
        "invents_capacity": False,
        "requires_risk_contract": False,
        **({"disclosure": tick_note} if tick_note else {}),
    }


def stamp_mapping_fidelity(
    mappings: list[dict],
    *,
    source_types: dict[str, str] | None = None,
    target_types: dict[str, str] | None = None,
    destination_db_type: str = "",
    dest_table_exists: bool | None = None,
    samples_by_source: dict[str, list] | None = None,
) -> list[dict]:
    """Attach the canonical verdict to every mapping, in place of guessing.

    ``source_types`` / ``target_types`` are the declared schema types keyed by
    column name. They carry width and precision the mapping's carrier type has
    already dropped, so pass them whenever the caller introspected a schema.
    """
    src_declared = source_types or {}
    tgt_declared = target_types or {}
    out: list[dict] = []
    for m in mappings:
        source_name = str(m.get("source") or "")
        sampled = None
        if samples_by_source is not None and source_name in samples_by_source:
            sampled = list(samples_by_source[source_name])
        verdict = mapping_fidelity(
            m,
            declared_source_type=str(src_declared.get(source_name) or ""),
            declared_target_type=str(tgt_declared.get(str(m.get("target") or "")) or ""),
            destination_db_type=destination_db_type,
            dest_table_exists=dest_table_exists,
            population=sampled,
        )
        out.append({
            **m,
            "fidelity": verdict["verdict"],
            "fidelity_reason": verdict["reason"],
            "type_narrowing": verdict["type_narrowing"],
            "conversion_class": verdict.get("conversion_class"),
            "invents_capacity": verdict.get("invents_capacity"),
            "requires_risk_contract": verdict.get("requires_risk_contract"),
            **({"fidelity_disclosure": verdict["disclosure"]} if verdict.get("disclosure") else {}),
        })
    return out


def _quality_notes_from_reasoning(reasoning: str) -> list[str]:
    if not reasoning:
        return []
    notes: list[str] = []
    if "quality:" in reasoning.lower():
        # Take the quality segment(s) after the marker.
        for part in reasoning.split("·"):
            p = part.strip()
            if p.lower().startswith("quality:"):
                body = p[len("quality:") :].strip()
                notes.extend(n.strip() for n in body.split(",") if n.strip())
    return notes[:6]


def _pii_tags(mapping: dict, profile: dict | None = None) -> list[str]:
    tags: list[str] = []
    prof = profile or mapping.get("column_profile") or {}
    if mapping.get("is_pii") or prof.get("likely_email"):
        tags.append("email")
    if prof.get("likely_phone"):
        tags.append("phone")
    if prof.get("likely_uuid"):
        tags.append("uuid")
    name = f"{mapping.get('source', '')} {mapping.get('target', '')}".lower()
    if "ssn" in name or "social" in name:
        tags.append("ssn")
    # Dedupe preserve order
    seen: set[str] = set()
    out: list[str] = []
    for t in tags:
        if t not in seen:
            seen.add(t)
            out.append(t)
    return out


# CDC / Debezium metadata columns — not business payload; need explicit posture.
_CDC_META_COLUMNS = frozenset({
    "__op",
    "__deleted",
    "__source_ts_ms",
    "__source_ls",
    "__lsn",
    "__ts_ms",
    "_ab_cdc_cursor",
    "_ab_cdc_updated_at",
    "_ab_cdc_deleted_at",
})


def _is_bigint_unsigned(src_raw: str) -> bool:
    return "unsigned" in src_raw and ("bigint" in src_raw or "int8" in src_raw)


def _mapping_risks(
    mapping: dict,
    *,
    dest_mode: str,
    destination_db_type: str,
    sync_mode: str = "",
    dest_table_exists: bool | None = None,
) -> list[dict[str, str]]:
    risks: list[dict[str, str]] = []
    transform = (mapping.get("transform") or "none").lower()
    fidelity = transform_fidelity(transform)
    src_type = str(mapping.get("source_type") or "VARCHAR")
    tgt_type = str(mapping.get("target_type") or mapping.get("dest_type") or src_type)
    src_name = str(mapping.get("source") or "").strip().lower()
    tgt_name = str(mapping.get("target") or "").strip().lower()

    if fidelity == "mutate":
        if transform in {"trim", "trim_id"}:
            risks.append({
                "code": "trim_mutates",
                "severity": "info",
                "message": "Trim strips leading/trailing whitespace — values change vs source.",
            })
        elif transform in {"hash_pii", "mask_pii", "redact"}:
            risks.append({
                "code": "pii_transform",
                "severity": "info",
                "message": f"Transform '{transform}' irreversibly alters values for governance.",
            })
        else:
            risks.append({
                "code": "value_mutate",
                "severity": "info",
                "message": f"Transform '{transform}' may change values before write.",
            })
    elif fidelity == "lossy_cast":
        risks.append({
            "code": "coerce_cast",
            "severity": "warn",
            "message": (
                f"Cast via '{transform}' may fail on bad samples; under quarantine "
                "those rows are held out of the primary table (not NULL-invented). "
                "coerce_null policy only writes NULL in place."
            ),
        })

    src_logical = normalize_logical_type(src_type)
    tgt_logical = normalize_logical_type(tgt_type)
    # Normalize engine aliases BEFORE fidelity SSOT — otherwise spark/delta miss
    # Databricks TIMESTAMP instant polarity and false-flag TIMESTAMPTZ→TIMESTAMP.
    try:
        from services.type_system import _normalize_dest_db

        dest = _normalize_dest_db(destination_db_type)
    except ImportError:  # pragma: no cover
        dest = (destination_db_type or "").lower()
        if dest in {"spark", "delta", "delta_lake", "databricks_sql", "unity_catalog"}:
            dest = "databricks"
        if dest in {"apache_iceberg", "iceberg_rest", "nessie"}:
            dest = "iceberg"
    if is_lossy_coercion(
        src_type,
        tgt_type,
        dest_db=dest,
        dest_table_exists=dest_table_exists,
    ):
        risks.append({
            "code": "type_narrowing",
            "severity": "warn",
            "message": (
                f"Type path {src_type} → {tgt_type} may lose precision or fail at write; "
                "review before production."
            ),
        })
    src_raw = src_type.lower()
    lakehouse = dest in {"databricks", "iceberg", "snowflake", "bigquery", "redshift"}

    # Align Map proof severity with G3 fidelity helpers (never bury as info).
    try:
        from services.decision_kernel import is_precision_collapse_coercion
        from services.type_system import (
            is_nested_document_collapse,
            is_nested_shape_collapse,
            is_timezone_polarity_loss,
        )
    except ImportError:  # pragma: no cover
        is_nested_document_collapse = None  # type: ignore
        is_nested_shape_collapse = None  # type: ignore
        is_precision_collapse_coercion = None  # type: ignore
        is_timezone_polarity_loss = None  # type: ignore

    # One named policy per temporal pair — the same resolution Validate and
    # Execute read, so a route cannot green under one policy and write another.
    from services.timezone_policy import resolve_timezone_policy

    # A declared zone is the operator supplying what the source never recorded,
    # so the type path is judged on what the column carries after it.
    from services.timezone_policy import effective_source_type

    tz_src_type = effective_source_type(src_type, transform)
    tz_policy = resolve_timezone_policy(tz_src_type, tgt_type, dest_db=dest)

    if is_timezone_polarity_loss and is_timezone_polarity_loss(
        src_type, tgt_type, dest_db=dest
    ):
        risks.append({
            "code": "timezone_polarity_loss",
            "severity": "warn",
            "message": (
                f"Timezone polarity drop: {src_type} → {tgt_type} discards offset "
                "(timestamp_with_timezone → without_timezone). "
                + (
                    tz_policy.remediation
                    if tz_policy and tz_policy.remediation
                    else "Prefer TIMESTAMPTZ/TIMESTAMP_TZ/DATETIMEOFFSET on the destination."
                )
            ),
            **({"timezone_policy": tz_policy.as_dict()} if tz_policy else {}),
        })
    elif tz_policy is not None:
        risks.append({
            "code": "timezone_policy",
            "severity": "warn" if tz_policy.requires_contract else "info",
            "message": (
                f"Timezone policy {tz_policy.policy}: destination reads as "
                f"{tz_policy.destination_reads_as} "
                f"(instant {'preserved' if tz_policy.instant_preserved else 'NOT preserved'}, "
                f"offset label {'preserved' if tz_policy.offset_label_preserved else 'not stored'}"
                f", range {tz_policy.range_limit}). {tz_policy.note}"
            ),
            "timezone_policy": tz_policy.as_dict(),
        })

    if is_precision_collapse_coercion and is_precision_collapse_coercion(
        src_type,
        tgt_type,
        dest_db=dest,
        dest_table_exists=dest_table_exists,
    ):
        if not any(r.get("code") == "timezone_polarity_loss" for r in risks):
            risks.append({
                "code": "precision_collapse",
                "severity": "warn",
                "message": (
                    f"Precision/fidelity collapse: {src_type} → {tgt_type} "
                    "(IEEE, time-of-day, or DECIMAL(p,s) narrowing). Validate will hard-block "
                    "under strict mode even when preview samples coerce."
                ),
            })

    if is_nested_document_collapse and is_nested_document_collapse(
        src_type, tgt_type, dest_db=dest
    ):
        risks.append({
            "code": "nested_document_collapse",
            "severity": "warn",
            "message": (
                f"Nested→document: {src_type} → {tgt_type} keeps values as JSON/VARIANT "
                "but drops field-level DDL. Set struct_policy=store_as_json or map to "
                "native STRUCT/OBJECT."
            ),
        })
    elif is_nested_shape_collapse and is_nested_shape_collapse(
        src_type, tgt_type, dest_db=dest
    ):
        risks.append({
            "code": "nested_shape_collapse",
            "severity": "warn",
            "message": (
                f"Nested shape contract mismatch: {src_type} → {tgt_type} "
                "(STRUCT field, MAP value, or ARRAY element fidelity)."
            ),
        })

    # Per-SKU fidelity: unsigned MySQL integers into warehouse/PG/lakehouse.
    if "unsigned" in src_raw and src_logical in {"integer", "decimal"}:
        native = ddl_type(dest, src_type) if dest else tgt_type
        native_l = (native or "").lower()
        tgt_l = (tgt_type or "").lower()
        widened = (
            src_logical == "decimal"
            or "decimal" in native_l
            or "numeric" in native_l
            or "number" in native_l
            or "bignumeric" in native_l
            or "decimal" in tgt_l
            or "numeric" in tgt_l
        )
        if _is_bigint_unsigned(src_raw):
            if widened:
                risks.append({
                    "code": "unsigned_bigint_widened",
                    "severity": "info",
                    "message": (
                        f"BIGINT UNSIGNED auto-widened to {native} on "
                        f"{destination_db_type or 'dest'} so values above signed 2^63-1 are preserved."
                    ),
                })
            else:
                risks.append({
                    "code": "unsigned_bigint_range",
                    "severity": "warn",
                    "message": (
                        f"MySQL BIGINT UNSIGNED can exceed signed 64-bit max. Destination "
                        f"{native} on {destination_db_type or 'dest'} may overflow — "
                        "prefer DECIMAL/NUMBER or quarantine out-of-range values."
                    ),
                })
        else:
            overflow = False
            try:
                from services.type_system import unsigned_integer_would_overflow

                overflow = unsigned_integer_would_overflow(src_type, tgt_type)
            except ImportError:
                overflow = False
            risks.append({
                "code": "unsigned_range",
                "severity": (
                    "info" if widened and not overflow
                    else "warn" if not overflow
                    else "block"
                ),
                "message": (
                    f"Source appears UNSIGNED ({src_type}). Destination {native} must cover "
                    "the full unsigned range or values can overflow / quarantine."
                    + (
                        " Validate hard-blocks UNSIGNED→signed integer shrink."
                        if overflow
                        else ""
                    )
                ),
            })

    # Semi-structured → document/warehouse/lakehouse variants.
    if src_logical in {"json", "array"} or "json" in src_raw or "variant" in tgt_type.lower() or "struct" in src_raw:
        if dest in {
            "snowflake", "bigquery", "mongodb", "postgresql", "postgres",
            "databricks", "iceberg", "redshift",
        }:
            risks.append({
                "code": "semi_structured",
                "severity": "info",
                "message": (
                    f"Semi-structured path {src_type} → {tgt_type} on {destination_db_type or 'dest'}: "
                    "nested shape is preserved as document/VARIANT/JSON/STRING — not flattened unless configured."
                ),
            })

    # Float → fixed decimal precision loss.
    if ("float" in src_raw or "double" in src_raw or "real" in src_raw) and tgt_logical in {"decimal", "integer"}:
        risks.append({
            "code": "float_to_decimal",
            "severity": "warn",
            "message": "Floating source into fixed decimal/integer can round or fail edge values.",
        })

    # Text / CLOB into VARCHAR warehouses — length risk.
    if src_logical in {"text", "string"} and dest in {
        "snowflake", "redshift", "bigquery", "mysql", "databricks", "iceberg",
    }:
        if "text" in src_raw or "clob" in src_raw or "long" in src_raw:
            risks.append({
                "code": "text_length",
                "severity": "info",
                "message": (
                    f"Long text source mapped to {tgt_type} on {destination_db_type or 'dest'}; "
                    "oversized values quarantine rather than silent truncate when policy is fail-fast."
                ),
            })

    # CDC metadata / tombstone columns — operator must understand upsert semantics.
    if src_name in _CDC_META_COLUMNS or tgt_name in _CDC_META_COLUMNS:
        risks.append({
            "code": "cdc_metadata_column",
            "severity": "info",
            "message": (
                f"Column `{mapping.get('source')}` looks like CDC metadata "
                "(__op / __deleted / LSN). It is change-stream machinery, not business payload — "
                "confirm destination consumers expect these fields."
            ),
        })
    if src_name in {"__deleted", "_ab_cdc_deleted_at"} or tgt_name in {"__deleted", "_ab_cdc_deleted_at"}:
        risks.append({
            "code": "cdc_tombstone",
            "severity": "warn",
            "message": (
                "Delete/tombstone signal present. Default delivery is at-least-once upsert; "
                "hard deletes require destination delete-by-PK support — not silent drop of history."
            ),
        })

    sync = (sync_mode or str(mapping.get("sync_mode") or "")).strip().lower()
    if sync in {"cdc", "incremental", "change_stream", "log"} and lakehouse:
        if not any(r["code"] == "cdc_at_least_once" for r in risks):
            risks.append({
                "code": "cdc_at_least_once",
                "severity": "info",
                "message": (
                    "CDC/incremental into lakehouse defaults to at-least-once upsert/MERGE; "
                    "exactly-once is never claimed by Datawrap."
                ),
            })

    reasoning = str(mapping.get("reasoning") or "")
    if "unsigned" in reasoning.lower() or "out of range" in reasoning.lower():
        if not any(r["code"] in {"unsigned_range", "unsigned_bigint_range"} for r in risks):
            risks.append({
                "code": "unsigned_range",
                "severity": "warn",
                "message": "Numeric range / unsigned overflow risk flagged in mapping reason.",
            })

    notes = _quality_notes_from_reasoning(reasoning)
    for n in notes:
        low = n.lower()
        if "pii" in low or "email-like" in low or "mask" in low:
            risks.append({
                "code": "pii_governance",
                "severity": "info",
                "message": n,
            })
        elif "non-temporal" in low:
            risks.append({
                "code": "temporal_mismatch",
                "severity": "warn",
                "message": n,
            })
        elif "boolean" in low or "enum" in low:
            risks.append({
                "code": "enum_boolean",
                "severity": "warn",
                "message": n,
            })

    if dest_mode == "create_new":
        from services.mapping_quality import own_generated_identifier

        conf = float(mapping.get("confidence") or 0)
        own_name = own_generated_identifier(
            str(mapping.get("source") or ""), str(mapping.get("target") or "")
        )
        if not own_name and conf > IDENTITY_PASSTHROUGH_CONF_CAP + 0.001:
            # Honesty guard — should not happen after quality caps.
            risks.append({
                "code": "confidence_overclaim",
                "severity": "warn",
                "message": (
                    f"Create-new confidence {conf:.0%} exceeds expected ≤{IDENTITY_PASSTHROUGH_CONF_CAP:.0%}; "
                    "treat as review signal."
                ),
            })

    # Dedupe by code
    seen: set[str] = set()
    out: list[dict[str, str]] = []
    for r in risks:
        if r["code"] in seen:
            continue
        seen.add(r["code"])
        out.append(r)
    return out


def _schema_decision(mapping: dict, *, dest_mode: str, destination_db_type: str) -> str:
    tgt = mapping.get("target") or ""
    src_type = mapping.get("source_type") or "VARCHAR"
    stamp = str(mapping.get("target_type") or mapping.get("dest_type") or "").strip()
    create_row = bool(mapping.get("create_new")) or str(
        mapping.get("assignment_strategy") or ""
    ) in {"identity_passthrough", "create_compatible_new", "pending_dest_schema"}
    # Create-new / ADD may preview from source; MATCH existing must not invent
    # a destination carrier from source_type when Map/Studio left a gap.
    type_for_ddl = stamp or (src_type if (create_row or dest_mode == "create_new") else "")
    try:
        from services.type_system import ddl_carrier_type

        carrier = ddl_carrier_type(str(type_for_ddl)) if type_for_ddl else ""
    except Exception:
        carrier = str(type_for_ddl or "")
    dest = (destination_db_type or "").strip().lower()
    if dest_mode == "schema_pending" or str(mapping.get("assignment_strategy") or "") == "pending_dest_schema":
        if carrier:
            return (
                f"PENDING destination schema for `{tgt}` ({carrier}) — "
                "confirm table before create-new"
            )
        return (
            f"PENDING destination schema for `{tgt}` — "
            "confirm table/types before create-new"
        )
    if dest_mode == "create_new" or (create_row and mapping.get("exists_in_destination") is False):
        native = ddl_type(dest, carrier or src_type) if dest else (carrier or src_type)
        return f"CREATE column `{tgt}` as {native}"
    exists = mapping.get("exists_in_destination")
    if exists is False or create_row:
        # Additive ADD on an existing table must carry Map stamp — never invent
        # VARCHAR from source under partial Studio (write path refuse parity).
        if not carrier:
            return (
                f"ADD new column `{tgt}` — Map target_type required "
                "(refuse source_type invent under partial Studio)"
            )
        native = ddl_type(dest, carrier) if dest else carrier
        return f"ADD new column `{tgt}` as {native} (not in introspected schema)"
    if carrier:
        return f"MATCH existing `{tgt}` ({carrier})"
    return (
        f"MATCH existing `{tgt}` — destination type pending Studio/Map stamp "
        "(refuse source_type invent)"
    )


def _sample_preview_pair(mapping: dict) -> tuple[list[str], list[str]]:
    """Return (masked, clear) sample previews — never invents data.

    Masked values are the default operator-safe surface. Clear values are
    returned for permission-gated Reveal PII in the UI; they are not shown
    unless the operator confirms.
    """
    raw: list[Any] = []
    for key in ("samples", "sample_values", "preview_values"):
        val = mapping.get(key)
        if isinstance(val, list):
            raw.extend(val)
    profile = mapping.get("column_profile") or {}
    for key in ("samples", "sample_values", "examples", "top_values"):
        val = profile.get(key)
        if isinstance(val, list):
            raw.extend(val)
        elif isinstance(val, dict):
            raw.extend(list(val.keys())[:6])
    col_name = str(mapping.get("source") or mapping.get("target") or "")
    force_mask = bool(mapping.get("is_pii") or mapping.get("isPii"))
    if not force_mask:
        try:
            from services.pii_guard import is_sensitive_name

            force_mask = is_sensitive_name(col_name)
        except Exception:
            force_mask = False
    try:
        from services.pii_guard import mask_preview_value
    except Exception:
        mask_preview_value = None  # type: ignore[assignment]

    masked: list[str] = []
    clear: list[str] = []
    seen_m: set[str] = set()
    seen_c: set[str] = set()
    for v in raw:
        if v is None:
            continue
        clear_s = str(v).strip()
        if not clear_s:
            continue
        clear_s = clear_s[:80]
        if mask_preview_value is not None:
            masked_s = mask_preview_value(clear_s, column=col_name, force=force_mask)[:80]
        else:
            masked_s = clear_s
        if clear_s not in seen_c and len(clear) < 4:
            seen_c.add(clear_s)
            clear.append(clear_s)
        if masked_s not in seen_m and len(masked) < 4:
            seen_m.add(masked_s)
            masked.append(masked_s)
        if len(masked) >= 4 and len(clear) >= 4:
            break
    return masked, clear


def _sample_preview(mapping: dict) -> list[str]:
    """Up to 4 distinct masked sample values for overlap / fidelity UI."""
    masked, _ = _sample_preview_pair(mapping)
    return masked


def _evidence(
    mapping: dict,
    *,
    destination_db_type: str = "",
    dest_table_exists: bool | None = None,
) -> dict[str, Any]:
    profile = mapping.get("column_profile") or {}
    sample_n = mapping.get("sample_count")
    if sample_n is None:
        sample_n = profile.get("sample_count") or profile.get("non_empty_count")
    rate = mapping.get("sample_parse_rate")
    strategy = mapping.get("assignment_strategy") or (
        "identity_passthrough" if mapping.get("create_new") else "unknown"
    )
    src = str(mapping.get("source") or "").lower()
    tgt = str(mapping.get("target") or "").lower()
    name_match = src == tgt or src.replace("_", "") == tgt.replace("_", "")
    src_type = normalize_logical_type(mapping.get("source_type"))
    tgt_type = normalize_logical_type(mapping.get("target_type") or mapping.get("source_type"))
    evidence_dest = str(
        destination_db_type
        or mapping.get("dest_db_type")
        or mapping.get("destination_db_type")
        or ""
    ).strip().lower()
    type_aligned = src_type == tgt_type or not is_lossy_coercion(
        str(mapping.get("source_type") or ""),
        str(mapping.get("target_type") or mapping.get("source_type") or ""),
        dest_db=evidence_dest,
        dest_table_exists=dest_table_exists,
    )
    preview, preview_clear = _sample_preview_pair(mapping)
    classification = None
    try:
        from services.mapping_quality import classify_mapping_confidence

        classification = classify_mapping_confidence(mapping, source_profile=profile)
    except Exception:
        classification = None
    evidence: dict[str, Any] = {
        "strategy": strategy,
        "name_match": name_match,
        "type_aligned": type_aligned,
        "sample_n": int(sample_n) if sample_n is not None else (len(preview) or None),
        "sample_parse_rate": rate,
        "score_gap": mapping.get("score_gap"),
        "quality_notes": _quality_notes_from_reasoning(str(mapping.get("reasoning") or "")),
        "create_new": bool(mapping.get("create_new") or strategy == "identity_passthrough"),
        "sample_preview": preview,
        "sample_preview_clear": preview_clear,
        "sample_preview_masked": True,
    }
    if classification:
        evidence["confidence_class"] = classification["confidence_class"]
        evidence["confidence_class_label"] = classification["confidence_class_label"]
        evidence["confidence_axes"] = classification["axes"]
    elif mapping.get("confidence_class"):
        evidence["confidence_class"] = mapping.get("confidence_class")
        evidence["confidence_class_label"] = mapping.get("confidence_class_label")
        evidence["confidence_axes"] = mapping.get("confidence_axes")
    return evidence


def confidence_breakdown(
    mapping: dict,
    evidence: dict[str, Any],
    display_conf: float,
) -> dict[str, float]:
    """Numeric evidence weights that sum to display_conf (honest decomposition)."""
    create_new = bool(evidence.get("create_new"))
    name_w = 0.22 if evidence.get("name_match") else 0.10
    type_w = 0.18 if evidence.get("type_aligned") else 0.08
    sample_n = evidence.get("sample_n")
    rate = evidence.get("sample_parse_rate")
    if sample_n and rate is not None:
        # Cap sample contribution; never invent high sample weight from n=1.
        n_factor = min(1.0, float(sample_n) / 12.0)
        sample_w = 0.18 * float(rate) * n_factor
    elif sample_n:
        sample_w = 0.06 * min(1.0, float(sample_n) / 12.0)
    else:
        sample_w = 0.0

    gap = evidence.get("score_gap")
    if create_new:
        strategy_w = 0.55  # "will CREATE" — not proven against live dest
    elif gap is not None:
        try:
            strategy_w = 0.35 + min(0.20, max(0.0, float(gap)) * 0.4)
        except (TypeError, ValueError):
            strategy_w = 0.40
    else:
        strategy_w = 0.40

    raw = {
        "strategy": strategy_w,
        "name": name_w,
        "type": type_w,
        "sample": sample_w,
    }
    total = sum(raw.values()) or 1.0
    # Scale to display_conf so UI bars match the shown percentage.
    scaled = {k: round(display_conf * (v / total), 3) for k, v in raw.items()}
    # Fix rounding drift on last key
    drift = round(display_conf - sum(scaled.values()), 3)
    if drift:
        scaled["strategy"] = round(scaled["strategy"] + drift, 3)
    return scaled


def mapping_proof_or_build(
    mappings: list[dict] | None,
    *,
    existing: dict[str, Any] | None = None,
    target_columns: list[str] | None = None,
    destination_db_type: str = "",
    source_kind: str = "",
    dest_kind: str = "",
    sync_mode: str = "",
    destination_table_exists: bool | None = None,
    source_db_type: str = "",
) -> dict[str, Any]:
    """Prefer a persisted proof; otherwise build from the mappings that ran."""
    if isinstance(existing, dict) and existing.get("mappings"):
        return existing
    rows = list(mappings or [])
    if not rows:
        return {}
    return build_mapping_proof(
        rows,
        target_columns=target_columns,
        destination_db_type=destination_db_type,
        source_kind=source_kind,
        dest_kind=dest_kind,
        sync_mode=sync_mode,
        destination_table_exists=destination_table_exists,
        source_db_type=source_db_type,
    )


def mappings_from_request(request: Any) -> list[dict[str, Any]]:
    """Mappings this run applies.

    A single-table request stores them on the request. A multi-table request
    stores them on each selected stream contract and leaves the top-level list
    empty. The top-level list wins when it is non-empty so a contract draft
    cannot hide an explicit map. Each contract row keeps its stream name.
    """
    if isinstance(request, dict):
        top = request.get("mappings")
        contracts = request.get("stream_contracts")
    else:
        top = getattr(request, "mappings", None)
        contracts = getattr(request, "stream_contracts", None)
    rows = [dict(item) for item in (top or []) if isinstance(item, dict)]
    if rows:
        return rows
    out: list[dict[str, Any]] = []
    for contract in contracts or []:
        if not isinstance(contract, dict) or contract.get("selected") is False:
            continue
        stream = str(contract.get("name") or contract.get("stream") or "").strip()
        for raw in contract.get("mappings") or []:
            if not isinstance(raw, dict):
                continue
            row = dict(raw)
            if stream and not str(row.get("stream") or "").strip():
                row["stream"] = stream
            out.append(row)
    return out


def build_mapping_proof(
    mappings: list[dict],
    *,
    target_columns: list[str] | None = None,
    destination_db_type: str = "",
    source_kind: str = "",
    dest_kind: str = "",
    sync_mode: str = "",
    destination_table_exists: bool | None = None,
    source_db_type: str = "",
) -> dict[str, Any]:
    """Build universal mapping proof for Map/Validate UI — any connector pair.

    ``dest_mode`` is tri-state honest:
    - ``create_new`` — confirmed missing table (or every mapping is create-new with no targets)
    - ``schema_pending`` — destination existence/schema unknown; refuse invent create-new
    - ``match_existing`` — destination columns present (adds are per-row, not whole-plan create)

    ``source_db_type`` is bound for the fidelity verdicts: the plan, run
    payload and job-detail routes build this proof outside any transfer, and
    an unbound PostgreSQL VARCHAR → SQL Server NVARCHAR read as lossy (D158).
    """
    from services.source_engine_scope import active_source_engine, bind_source_engine

    scoped_engine = (source_db_type or "").strip().lower()
    if scoped_engine and not active_source_engine():
        with bind_source_engine(scoped_engine):
            return build_mapping_proof(
                mappings,
                target_columns=target_columns,
                destination_db_type=destination_db_type,
                source_kind=source_kind,
                dest_kind=dest_kind,
                sync_mode=sync_mode,
                destination_table_exists=destination_table_exists,
                source_db_type=source_db_type,
            )
    has_targets = bool(target_columns)
    pending = any(
        str(m.get("assignment_strategy") or "") == "pending_dest_schema"
        for m in mappings
    )
    # Never invent whole-plan create-new from empty targets + unknown existence.
    # Confirmed missing table → create_new. Known/listed targets → match_existing
    # (per-column ADD stays on rows; does not flip the plan).
    if pending or (destination_table_exists is None and not has_targets):
        dest_mode = "schema_pending"
    elif destination_table_exists is False:
        dest_mode = "create_new"
    elif has_targets or destination_table_exists is True:
        dest_mode = "match_existing"
    else:
        dest_mode = "schema_pending"

    rows: list[dict[str, Any]] = []
    all_risks: list[dict[str, str]] = []
    confidences: list[float] = []

    # Detect CDC even when sync_mode unset (Debezium/Airbyte meta columns in map).
    inferred_cdc = sync_mode.strip().lower() in {"cdc", "incremental", "change_stream", "log"}
    if not inferred_cdc:
        for m in mappings:
            name = str(m.get("source") or m.get("target") or "").strip().lower()
            if name in _CDC_META_COLUMNS:
                inferred_cdc = True
                break
    effective_sync = sync_mode or ("cdc" if inferred_cdc else "")

    for m in mappings:
        conf = float(m.get("confidence") or 0)
        confidences.append(conf)
        transform = m.get("transform") or "none"
        fidelity = transform_fidelity(str(transform))
        # match_existing (or confirmed exists) clears existing-table document loads.
        exists_for_fidelity = (
            True
            if dest_mode == "match_existing"
            else (False if dest_mode == "create_new" else destination_table_exists)
        )
        verdict = mapping_fidelity(
            m,
            destination_db_type=destination_db_type,
            dest_table_exists=exists_for_fidelity,
        )
        risks = _mapping_risks(
            m,
            dest_mode=dest_mode,
            destination_db_type=destination_db_type,
            sync_mode=effective_sync,
            dest_table_exists=exists_for_fidelity,
        )
        all_risks.extend(risks)
        evidence = _evidence(
            m,
            destination_db_type=destination_db_type,
            dest_table_exists=exists_for_fidelity,
        )
        # Cap display confidence honesty for create-new identity
        display_conf = conf
        from services.mapping_quality import own_generated_identifier

        own_name = own_generated_identifier(
            str(m.get("source") or ""), str(m.get("target") or "")
        )
        if own_name:
            display_conf = max(conf, 1.0)
        elif evidence.get("create_new") and not _exact_uuid_wire_row(m):
            display_conf = min(conf, IDENTITY_PASSTHROUGH_CONF_CAP)
        breakdown = confidence_breakdown(m, evidence, display_conf)
        evidence = {**evidence, "confidence_breakdown": breakdown}

        # Honest dest type: Map stamp / create-new may use source; match_existing
        # / schema_pending without a stamp must not invent VARCHAR from source.
        _stamp = str(m.get("target_type") or m.get("dest_type") or "").strip()
        _create_new = bool(evidence.get("create_new")) or dest_mode == "create_new"
        if _stamp:
            display_tgt = _stamp
        elif _create_new:
            display_tgt = str(m.get("source_type") or "VARCHAR")
        else:
            display_tgt = ""
        rows.append({
            "source": m.get("source"),
            "target": m.get("target"),
            "source_type": m.get("source_type") or "VARCHAR",
            "target_type": display_tgt,
            "dest_native_type": (
                materialize_dest_ddl(destination_db_type, display_tgt)
                if destination_db_type and display_tgt
                else None
            ),
            "transform": transform,
            "transform_fidelity": fidelity,
            "fidelity": verdict["verdict"],
            "fidelity_reason": verdict["reason"],
            "type_narrowing": verdict["type_narrowing"],
            "confidence": round(display_conf, 3),
            "reasoning": m.get("reasoning") or "",
            "requires_review": bool(m.get("requires_review")),
            "evidence": evidence,
            "risks": risks,
            "pii": _pii_tags(m),
            "schema_decision": _schema_decision(
                m, dest_mode=dest_mode, destination_db_type=destination_db_type,
            ),
            "assignment_strategy": m.get("assignment_strategy"),
            "match_quality": (
                "exact_name" if evidence.get("name_match") and evidence.get("type_aligned")
                else "name_only" if evidence.get("name_match")
                else "type_only" if evidence.get("type_aligned")
                else "semantic"
            ),
            "sample_preview": evidence.get("sample_preview") or [],
            "sample_preview_clear": evidence.get("sample_preview_clear") or [],
        })
        stream_name = str(m.get("stream") or "").strip()
        if stream_name:
            rows[-1]["stream"] = stream_name

    # Unique global risks by code+message
    seen_g: set[str] = set()
    global_risks: list[dict[str, str]] = []
    for r in all_risks:
        key = f"{r['code']}|{r['message']}"
        if key in seen_g:
            continue
        seen_g.add(key)
        global_risks.append(r)

    # One global CDC posture line when change-stream columns or sync mode present.
    if inferred_cdc and not any(r["code"] == "cdc_delivery_posture" for r in global_risks):
        global_risks.insert(0, {
            "code": "cdc_delivery_posture",
            "severity": "info",
            "message": (
                "CDC/change-stream route: default is at-least-once upsert with watermark/LSN resume; "
                "exactly-once is not claimed. Deletes surface as tombstones when supported."
            ),
        })

    if inferred_cdc and destination_db_type:
        try:
            from services.cdc_effectively_once import (
                SINK_APPEND_ONLY,
                SINK_PK_UPSERT_AT_LEAST_ONCE,
                classify_sink_delivery,
            )

            sink = classify_sink_delivery(
                dest_type=destination_db_type,
                has_primary_key=True,
                write_mode="upsert",
            )
            if sink.get("class") == SINK_APPEND_ONLY and not any(
                r["code"] == "cdc_append_only_sink" for r in global_risks
            ):
                global_risks.insert(0, {
                    "code": "cdc_append_only_sink",
                    "severity": "error",
                    "message": (
                        f"Destination '{destination_db_type}' does not support upsert — "
                        "CDC redelivery will duplicate rows (not LSN-guarded idempotent upsert). "
                        "Use a PK upsert sink or set allow_append_only=true."
                    ),
                })
            if sink.get("class") == SINK_PK_UPSERT_AT_LEAST_ONCE and not any(
                r["code"] == "cdc_pk_upsert_at_least_once" for r in global_risks
            ):
                global_risks.insert(0, {
                    "code": "cdc_pk_upsert_at_least_once",
                    "severity": "info",
                    "message": (
                        f"Destination '{destination_db_type}' is PK upsert without "
                        "_df_lsn — at-least-once last-write-wins, not exactly-once."
                    ),
                })
        except Exception as exc:
            logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)

    sync_l = (effective_sync or "").strip().lower()
    if (
        ("append" in sync_l or sync_l in {"insert", "full_refresh", "full_refresh_append"})
        and "upsert" not in sync_l
        and "dedup" not in sync_l
        and not any(r["code"] == "append_may_duplicate" for r in global_risks)
    ):
        global_risks.insert(0, {
            "code": "append_may_duplicate",
            "severity": "warn",
            "message": (
                "Append / insert sync keeps existing destination rows; re-runs may duplicate. "
                "Prefer overwrite or incremental deduped (upsert) with an identity key when "
                "duplicates must not accumulate."
            ),
        })

    avg_conf = round(sum(confidences) / len(confidences), 3) if confidences else 0.0
    max_conf = round(max(confidences), 3) if confidences else 0.0
    if dest_mode == "create_new":
        max_conf = min(max_conf, IDENTITY_PASSTHROUGH_CONF_CAP)

    create_ddl = sum(1 for r in rows if str(r.get("schema_decision", "")).startswith("CREATE") or str(r.get("schema_decision", "")).startswith("ADD"))
    match_n = len(rows) - create_ddl if dest_mode == "match_existing" else 0

    return {
        "dest_mode": dest_mode,
        "destination_db_type": (destination_db_type or "").lower(),
        "source_kind": source_kind or "",
        "dest_kind": dest_kind or "",
        "sync_mode": effective_sync or "",
        "quarantine_posture": QUARANTINE_POSTURE,
        "delivery_semantics": DELIVERY_SEMANTICS,
        "summary": {
            "mapped_count": len(rows),
            "create_ddl_count": create_ddl if dest_mode == "create_new" else create_ddl,
            "match_existing_count": match_n if dest_mode == "match_existing" else 0,
            "risk_count": len(global_risks),
            "review_count": sum(1 for r in rows if r.get("requires_review")),
            "avg_confidence": avg_conf if dest_mode != "create_new" else min(avg_conf, IDENTITY_PASSTHROUGH_CONF_CAP),
            "max_confidence": max_conf,
            "confidence_cap_create_new": IDENTITY_PASSTHROUGH_CONF_CAP,
            "cdc_detected": inferred_cdc,
        },
        "mappings": rows,
        "global_risks": global_risks[:40],
    }
