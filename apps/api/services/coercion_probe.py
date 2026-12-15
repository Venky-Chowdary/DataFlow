"""Value-aware coercion probe for preflight validation.

The declared-type coercion check (preflight gate G3) can only say "TEXT → NUMBER
looks lossy". For schemaless sources such as MongoDB — where a field is widened
to ``TEXT`` the moment two documents disagree — that produces a wall of hard
blocks even when every *actual* sampled value would coerce cleanly.

This module closes that gap by predicting the real write outcome: it resolves
the exact transform the write path would use (:func:`resolve_transform`) and
applies it to the sampled values (:func:`apply_transform`), so the preflight
verdict matches what the engine would actually do at write time. Findings are
per-column and per-value so the UI (and the AI assistant) can tell the user
*which* value in *which* row fails, why, and how to fix it.

The report is intentionally plain dicts (JSON-serializable, typed shape
documented below) so it can flow straight into the API response.

CoercionColumn shape::

    {
      "source": str, "target": str,
      "source_type": str, "target_type": str, "target_logical": str,
      "transform": str,
      "sampled": int, "ok": int, "nulls": int, "sentinel_nulls": int, "failed": int,
      "sample_failures": [{"row": int, "value": str, "reason": str}],
      "sentinel_examples": [{"row": int, "value": str}],
      "severity": "block" | "warn" | "ok",
      "suggested_fix": str,
      "suggested_target_type": str | None,
      "suggested_transform": str | None,
    }
"""

from __future__ import annotations

import json
import re
from typing import Any

from services.decision_kernel.findings import FailureClass as _FailureClass
from services.mapping_constraints import write_mappings
from services.shape_contract import DEST_TYPE_UNREAD_REASON
from services.transform_engine import (
    apply_transform,
    bind_column_date_locale,
    reset_active_date_locale,
)
from services.transform_resolver import resolve_transform
from services.decision_kernel import (
    ddl_type,
    is_lossy_coercion,
    is_precision_collapse_coercion,
    normalize_logical_type,
)
from services.type_system import (
    is_nested_document_collapse,
    is_nested_shape_collapse,
    is_unlimited_string_carrier,
)
from services.column_case import column_type_or_none, lookup_row_value
from services.value_serializer import (
    DF_MISSING_SENTINEL,
    SQL_NULL_SENTINEL,
    cell_to_string,
    is_missing_sentinel,
)

from connectors.sql_temporal import is_date_holdout_refusal
from services.validation_mode_contract import mode_holdout_kind, mode_holds_out_refusal

_TEXTUAL_LOGICALS = {"string", "text"}
_STRUCTURAL_LOGICALS = {"json", "array", "struct", "map"}
SAMPLE_FAILURE_LIMIT = 5
# Must match preflight_service sample cap so G3/G5/G6 see the same rows.
# Screening only — never population proof (Property 5). Prefer the screening name
# in new call sites; DEFAULT_SAMPLE_LIMIT remains as a compatibility alias.
DEFAULT_SCREENING_LIMIT = 500
DEFAULT_SAMPLE_LIMIT = DEFAULT_SCREENING_LIMIT
PREFLIGHT_SAMPLE_LIMIT = DEFAULT_SCREENING_LIMIT


def _leading_zero_text_quarantines(
    source_type: str, target_type: str, values: Any
) -> bool:
    """Text into a number, where the only non-numbers are leading-zero codes.

    ``007`` makes inference keep the column text (D319). Bound for a numeric
    column, that row is quarantined and the plain numbers load (D467). A
    decimal comma, a fraction, and an exponent are numbers, not codes.
    """
    from services.decision_kernel import normalize_logical_type
    from services.schema_inference import population_is_numbers_and_leading_zero_codes

    if normalize_logical_type(source_type) not in {"string", "text"}:
        return False
    if normalize_logical_type(target_type) not in {"integer", "decimal", "float"}:
        return False
    return population_is_numbers_and_leading_zero_codes(values)


def _effective_source_type(source_type: str, transform: Any) -> str:
    from services.timezone_policy import effective_source_type

    return effective_source_type(source_type, transform if isinstance(transform, str) else "")


def samples_coerce_mapping(
    mapping: dict,
    *,
    source_types: dict[str, str],
    target_types: dict[str, str],
    rows: list[dict[str, Any]],
    validation_mode: str | None = None,
    record_batch: bool = False,
) -> bool:
    """True when every non-empty sample coerces via the write-path transform.

    Used by G5 integrity, G6 DDL, and schema-drift so declared VARCHAR→NUMBER
    (JSON/CSV numeric strings) does not false-block when values cast cleanly.

    ``validation_mode``: a cell the mode holds out
    (``validation_mode_contract.mode_holds_out_refusal``, by the refusal's
    reason) is that row's quarantine, and the pair coerces when the mode's
    column answer (``mode_holdout_kind``: every failure held, and for lenient
    at least half the sampled cells cast) says so. Without a mode, every
    refusal fails the pair, as before.
    """
    src = str(mapping.get("source") or "")
    if not src or not rows:
        return False
    item = dict(mapping)
    tgt = item.get("target")
    if not item.get("target_type") and tgt and target_types:
        item["target_type"] = target_types.get(str(tgt))
    transform = resolve_transform(item, column_types=source_types, dest_types=target_types)
    checked = 0
    failed = 0
    held = 0
    calendar = 0
    for row in rows[:DEFAULT_SAMPLE_LIMIT]:
        raw = cell_to_string(lookup_row_value(row, src, ""))
        if not str(raw).strip():
            # Empty into typed sinks must not sample-clear (Map VARCHAR×INT cliff).
            from services.decision_kernel import normalize_logical_type
            from services.type_system import specialty_carrier_base

            tgt_type = str(item.get("target_type") or "")
            tgt_logical = normalize_logical_type(tgt_type)
            specialty = specialty_carrier_base(tgt_type)
            if tgt_logical in {
                "integer",
                "float",
                "decimal",
                "number",
                "money",
                "uuid",
                "boolean",
                "json",
                "array",
                "struct",
                "map",
                "date",
                "datetime",
                "time",
                "timestamp",
            } or (specialty and specialty not in {"CITEXT", "TSVECTOR"}):
                if validation_mode is None:
                    return False
                failed += 1
                held += int(mode_holds_out_refusal(
                    validation_mode, f"empty value into {tgt_type}", record_batch=record_batch
                ))
            continue
        _val, err = apply_transform(raw, transform)
        if err:
            if validation_mode is None:
                return False
            failed += 1
            if mode_holds_out_refusal(validation_mode, str(err), record_batch=record_batch):
                held += 1
                calendar += int(is_date_holdout_refusal(str(err)))
            continue
        checked += 1
    if not failed:
        return checked > 0
    return bool(
        mode_holdout_kind(
            validation_mode, failed=failed, held=held, cast_ok=checked,
            record_batch=record_batch, calendar=calendar,
        )
    )


def _target_type_for(
    mapping: dict,
    dest_types: dict[str, str],
    source_types: dict[str, str],
    dest_db_type: str = "",
) -> str:
    from services.type_system import resolve_mapping_target_type

    src = str(mapping.get("source") or "")
    return resolve_mapping_target_type(
        mapping,
        target_types=dest_types,
        source_type=str(column_type_or_none(source_types, src) or source_types.get(src) or ""),
        dest_db_type=dest_db_type,
    )


def _safe_target_type(dest_db_type: str, prefer_structural: bool) -> str | None:
    """A destination-native type that would accept the offending values.

    Text/VARIANT sinks are a last resort. Prefer
    :func:`services.decision_kernel.rank_suggested_target_type` for numeric
    fidelity (FLOAT→DOUBLE before LONGTEXT).
    """
    db = (dest_db_type or "").strip().lower()
    if not db:
        return "VARCHAR" if not prefer_structural else "JSON"
    logical = "json" if prefer_structural else "text"
    try:
        return ddl_type(db, logical)
    except Exception:
        return "VARCHAR"


def _looks_structural(values: list[str]) -> bool:
    for v in values:
        s = v.strip()
        if s[:1] in ("{", "[") and s[-1:] in ("}", "]"):
            return True
    return False


def _is_json_scalar_wrap(cell: str, converted: Any) -> bool:
    """True when a non-JSON bare scalar was wrapped as a JSON string literal.

    Value digits are preserved, but the domain changes (TEXT ``hi`` → JSON
    ``\"hi\"``). Validate must warn so operators Accept risk intentionally —
    never green-light as a clean structural pass.
    """
    text = (cell or "").strip()
    if not text or converted is None:
        return False
    try:
        json.loads(text)
        return False
    except (TypeError, ValueError, json.JSONDecodeError):
        pass
    try:
        return str(converted) == json.dumps(text, ensure_ascii=False)
    except (TypeError, ValueError):
        return False


def _build_suggestion(
    *,
    source: str,
    source_type: str,
    target_type: str,
    target_logical: str,
    failed: int,
    sentinel_nulls: int,
    sampled: int,
    failure_examples: list[str],
    dest_db_type: str,
    structural: bool,
    failure_reasons: list[str] | None = None,
) -> tuple[str, str | None, str | None, str | None]:
    """Return (human_fix, suggested_target_type, suggested_transform, failure_class)."""
    from services.decision_kernel import (
        FailureClass,
        classify_transform_failure,
        rank_suggested_target_type,
        recommended_action_for_failure,
    )

    if failed:
        examples = ", ".join(repr(v) for v in failure_examples[:3]) or "some values"
        reason0 = (failure_reasons or [""])[0] if failure_reasons else ""
        if not reason0 and failure_examples:
            reason0 = f"Invalid {target_logical}: {failure_examples[0]!r}"
        fc = classify_transform_failure(
            reason0,
            source_type=source_type,
            target_type=target_type,
            source_value=(failure_examples[0] if failure_examples else ""),
        )
        if target_logical in _STRUCTURAL_LOGICALS and reason0.startswith("JSON_NUMBER_NOT_EXACT"):
            # D206: valid JSON whose number the native JSON type would round.
            safe_type = _safe_target_type(dest_db_type, prefer_structural=False)
            fix = f"Column '{source}' → {target_type}: {reason0}"
            return fix, safe_type, None, FailureClass.INVALID_NUMERIC.value
        if target_logical in _STRUCTURAL_LOGICALS:
            # A VARIANT/JSON column only accepts valid JSON. Mixed Mongo fields
            # (array in one doc, bare scalar in another) fail on the scalar. The
            # safe move is a text column that keeps every raw value.
            safe_type = _safe_target_type(dest_db_type, prefer_structural=False)
            fix = (
                f"Column '{source}' → {target_type}: {failed} of {sampled} sampled "
                f"value(s) are not valid JSON (e.g. {examples}). Map the column to "
                f"{safe_type or 'VARCHAR'} to keep every raw value, or normalize the "
                f"source so this field is always a JSON object/array before loading."
            )
            return fix, safe_type, None, fc.value
        safe_type = rank_suggested_target_type(
            source_type=source_type,
            target_type=target_type,
            dest_db=dest_db_type,
            failure_class=fc,
            failure_examples=failure_examples,
        ) or None
        # Structural / dirty mixed columns still fall back to text sink.
        if not safe_type and structural and fc not in {
            FailureClass.FRACTIONAL_PRECISION_LOSS,
            FailureClass.EMPTY_VALUE_NOT_NULLABLE,
        }:
            safe_type = _safe_target_type(dest_db_type, prefer_structural=False)
        action = recommended_action_for_failure(
            fc, source=source, suggested_target_type=safe_type or ""
        )
        if fc is FailureClass.FRACTIONAL_PRECISION_LOSS:
            fix = (
                f"Column '{source}' → {target_type}: {failed} of {sampled} sampled "
                f"value(s) are fractional and cannot cast to integer without fidelity "
                f"collapse (e.g. {examples}). For a new table, create as "
                f"{safe_type or 'DOUBLE'} to preserve numeric semantics. "
                f"LONGTEXT is a last-resort value sink — prefer numeric widen. "
                f"For an existing typed column, remap or ALTER the destination "
                f"(mapping Widen alone does not change DDL). "
                f"Quarantine never silently drops rows. {action}"
            )
        elif _dst_gap_reason(failure_reasons):
            # A spring-forward wall clock is well formed and fits every
            # timestamp carrier; it does not exist in the declared zone. Telling
            # the operator to widen the column (already TIMESTAMP_LTZ(9)) sent
            # them nowhere (D52). Name the value and the zone, and offer the
            # row-level ways through.
            fix = (
                f"Column '{source}' → {target_type}: {_dst_gap_reason(failure_reasons)} "
                f"(a daylight-saving gap: that wall-clock time never happened there). "
                f"Correct the source value, declare the zone it was really "
                f"recorded in, or Accept risk with QUARANTINE_ROW / "
                f"CAST_AND_CONTINUE to hold that row out while the valid rows load. "
                f"Widening the column does not help."
            )
        elif fc is FailureClass.EMPTY_VALUE_NOT_NULLABLE:
            fix = (
                f"Column '{source}' → {target_type}: {failed} of {sampled} sampled "
                f"value(s) are empty and cannot coerce to {target_logical}. "
                f"This is a nullability / empty-value policy problem — allow NULL, "
                f"set a default, remap, or Accept risk with QUARANTINE_ROW / "
                f"CAST_AND_CONTINUE. Widening to text is optional, not preferred. "
                f"{action}"
            )
        else:
            sink = safe_type or _safe_target_type(
                dest_db_type, prefer_structural=structural
            )
            named = _carrier_refusal_reason(failure_reasons)
            if named and (
                not sink or normalize_logical_type(sink) == target_logical
            ):
                # The value is well-formed and the carrier cannot hold it (a BC
                # date on an AD-only DATE). Suggesting the same carrier again
                # was the misleading half of D65. An offset-bearing value needs
                # the instant carrier; anything else survives as text.
                sink = (
                    _instant_target_type(dest_db_type)
                    if "into ntz destination" in named.lower()
                    else None
                ) or _safe_target_type(dest_db_type, prefer_structural=False)
                action = recommended_action_for_failure(
                    fc, source=source, suggested_target_type=sink or ""
                )
            why = f" — {named}" if named else ""
            fix = (
                f"Column '{source}' → {target_type}: {failed} of {sampled} sampled "
                f"value(s) cannot be cast to {target_logical} (e.g. {examples}){why}. "
                f"For a new table, create as {sink or 'VARCHAR'}. "
                f"For an existing typed column, remap to a compatible column or ALTER "
                f"the destination (mapping Widen alone does not change DDL). "
                f"Quarantine only applies after Validate passes for write-time rejects "
                f"— it never silently drops rows. {action}"
            )
            safe_type = sink
        return fix, safe_type, None, fc.value
    if sentinel_nulls:
        fix = (
            f"Column '{source}' → {target_type}: {sentinel_nulls} of {sampled} sampled "
            f"non-empty value(s) cannot convert and will become NULL (potential data loss). "
            f"Remap to a text/compatible type, quarantine unfit cells, or acknowledge "
            f"coerce-to-NULL under a non-strict validation mode."
        )
        return fix, None, None, FailureClass.TYPE_CAST_FAILURE.value
    return "", None, None, None


def _float_carrier_refusal(value: Any, target_type: str, dest_db_type: str) -> str:
    """The writer's float bind refusal for one transformed cell, or ``""``."""
    if not (dest_db_type or "").strip():
        return ""
    from connectors.sql_bind import coerce_float_wire

    try:
        coerce_float_wire(value, ddl_type=target_type, engine=dest_db_type)
    except (ValueError, TypeError) as exc:
        return str(exc)
    return ""


def _instant_target_type(dest_db_type: str) -> str | None:
    db = (dest_db_type or "").strip().lower()
    if not db:
        return None
    try:
        return ddl_type(db, "timestamptz")
    except Exception:
        return None


def _carrier_refusal_reason(failure_reasons: list[str] | None) -> str:
    """The destination bind's own reason when it refused a well-formed value.

    ``coerce_sql_temporal`` names why a carrier cannot hold a value (BC era,
    range, missing zone). That sentence is the guidance; a generic "cannot be
    cast" in front of it sent operators to widen into the type that refused.
    """
    for reason in failure_reasons or []:
        text = str(reason or "").strip()
        low = text.lower()
        if not text or low.startswith(("invalid ", "empty ")):
            continue
        if any(
            k in low
            for k in (
                "bc date",
                "year past 9999",
                " is outside ",
                "has no carrier",
                "refuses naive",
                "refuses epoch",
                "zone rules",
                "infinity",
                "into ntz destination",
                "fractional seconds exceed",
                "does not exist in timezone",
            )
        ):
            return text.rstrip(".")
    return ""


def _probe_target_not_null(
    mapping: dict[str, Any],
    tgt_name: str,
    dest_nullability: dict[str, bool],
) -> bool:
    """True only when Map or live DDL proves NOT NULL. Unknown stays nullable."""
    from connectors.writer_common import _target_explicitly_not_null

    return _target_explicitly_not_null(mapping, tgt_name, dest_nullability)


def _writer_cell(
    cell: Any,
    transform: Any,
    mapping: dict[str, Any],
    *,
    empty_cells_as_null: bool,
    dest_nullability: dict[str, bool] | None,
    target: str,
) -> tuple[Any, str | None]:
    """One cell through the writer's own pipeline (transform, crosswalk, blank rule)."""
    from connectors.writer_common import _convert_mapped_cell

    return _convert_mapped_cell(
        cell,
        transform,
        mapping,
        empty_cells_as_null=empty_cells_as_null,
        dest_nullability=dict(dest_nullability or {}),
        target=target,
    )


def _transform_rewrites_empty(transform: Any, mapping: dict[str, Any], *, target: str) -> bool:
    """True when the writer would not keep '' under ``transform`` (refused or NULL)."""
    if not transform:
        return False
    for as_null in (False, True):
        value, err = _writer_cell(
            "", transform, mapping, empty_cells_as_null=as_null, dest_nullability=None, target=target
        )
        if err or value != "":
            return True
    return False


_NONZERO_OFFSET = re.compile(r"\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?\s*([+-])(\d{2}):?(\d{2})?$")


def _nonzero_offset(cell: str) -> bool:
    """True for a timestamp text that ends in a non-zero ``±HH[:MM]`` offset."""
    match = _NONZERO_OFFSET.search(str(cell or "").strip())
    return bool(match) and (int(match.group(2)) or int(match.group(3) or 0)) > 0


def datetime_timezone_polarity_of(src_type: str) -> bool:
    from services.type_system import datetime_timezone_polarity

    return datetime_timezone_polarity(src_type) in {"tz", "ltz"}


def _offset_label_not_stored(target_type: str, dest_db_type: str) -> bool:
    """MySQL/MariaDB DATETIME and TIMESTAMP: an instant kept, its offset not."""
    if (dest_db_type or "").strip().lower() not in {"mysql", "mariadb", "aurora_mysql", "tidb"}:
        return False
    base = re.sub(r"\s*\(.*$", "", str(target_type or "").strip().upper())
    return base in {"DATETIME", "TIMESTAMP"}


def offset_disclosure(src_type: str, tgt_type: str, cells: list[str], dest_db_type: str) -> str:
    """What MySQL/MariaDB keeps of an instant written into ``tgt_type``, or ``""``.

    ``DATETIME`` is zone-less: any zone-aware source or offset text keeps its
    instant only as UTC digits (the writer normalises, the column cannot say
    so). ``TIMESTAMP`` is an instant: only a non-zero offset label is lost.
    """
    from services.type_system import datetime_timezone_polarity

    if not _offset_label_not_stored(tgt_type, dest_db_type):
        return ""
    hits = [c for c in cells if _nonzero_offset(c)]
    shown = f" ({len(hits)} of {len(cells)} sampled value(s) carry a UTC offset, e.g. {hits[0][:120]!r})" if hits else ""
    zone_less = re.sub(r"\s*\(.*$", "", str(tgt_type or "").strip().upper()) == "DATETIME"
    if zone_less and (hits or datetime_timezone_polarity(src_type) in {"tz", "ltz"}):
        return f"{tgt_type}: the instant is stored as UTC digits in a zone-less column; the offset is not kept{shown}"
    if hits:
        return f"{tgt_type} keeps the instant but not the offset{shown}"
    return ""


def analyze_coercion(
    *,
    sample_rows: list[dict[str, Any]] | None,
    mappings: list[dict[str, Any]],
    source_types: dict[str, str],
    dest_types: dict[str, str] | None = None,
    dest_db_type: str = "",
    sample_limit: int = DEFAULT_SAMPLE_LIMIT,
    table_exists: bool | None = None,
    validation_mode: str = "strict",
    empty_cells_as_null: bool = False,
    dest_nullability: dict[str, bool] | None = None,
    database_extract: bool = False,
    file_row_quarantine: bool = False,
    proven_width_narrowings: Any = None,
) -> dict[str, Any]:
    """Predict per-value write coercion for each mapping against sampled rows.

    Returns a JSON-serializable report (see module docstring). When there are no
    sample rows the report is empty and callers should fall back to the
    declared-type check.

    Under ``strict`` / ``maximum``, non-null source values that coerce to NULL
    (``sentinel_nulls``) are **block** — potential silent data loss. Balanced
    modes keep them as ``warn`` so operators can proceed after reviewing.
    """
    dest_types = dest_types or {}
    from services.sample_strategy import position_reservoir_sample

    rows = position_reservoir_sample(list(sample_rows or []), sample_limit)
    mode = (validation_mode or "strict").strip().lower()
    strict_null_loss = mode in {"strict", "maximum"}
    columns: list[dict[str, Any]] = []
    by_source: dict[str, dict[str, Any]] = {}

    if not rows:
        return {
            "checked": 0,
            "sampled_rows": 0,
            "has_blocking_failures": False,
            "dest_schema_unloaded_columns": [],
            "columns": [],
            "by_source": {},
        }

    # Declared omissions have no destination carrier to coerce into.
    for m in write_mappings(mappings):
        src = m.get("source", "")
        if not src:
            continue
        # A declared source zone is the operator supplying the fact the source
        # never recorded, so every verdict has to read the column the same way
        # the write path will.
        src_type = _effective_source_type(
            column_type_or_none(source_types, src) or source_types.get(src, "VARCHAR"),
            m.get("transform"),
        )
        tgt_type = _target_type_for(m, dest_types, source_types, dest_db_type=dest_db_type)
        if not str(tgt_type or "").strip() and (
            table_exists is False or bool(m.get("create_new"))
        ):
            # The destination object is not there yet. An unread carrier is
            # "will create", not a fidelity collapse and not a catalog block.
            entry = {
                "source": src,
                "target": str(m.get("target") or src),
                "source_type": src_type,
                "target_type": "",
                "sampled": len(rows),
                "ok": len(rows),
                "nulls": 0,
                "failed": 0,
                "severity": "pass",
                "fidelity_collapse": False,
                "will_create": True,
                "dest_schema_unloaded": False,
                "note": "Destination object does not exist yet — column will be created.",
            }
            created_offsets = offset_disclosure(  # created as DATETIME(6) (generic_sql_sa_types)
                src_type, "DATETIME(6)", [str(r.get(src)) for r in rows if r.get(src) is not None],
                dest_db_type,
            ) if datetime_timezone_polarity_of(src_type) else ""
            if created_offsets:
                entry["unmeasured_loss"] = created_offsets
            columns.append(entry)
            by_source[src] = entry
            continue
        if not str(tgt_type or "").strip():
            # Match-existing without live/Map stamp — refuse source invent green.
            # Blocking, but classified as an unread destination schema rather than
            # a fidelity collapse: nothing was compared, so no conversion verdict
            # exists and no Risk Contract can clear it.
            entry = {
                "source": src,
                "target": str(m.get("target") or src),
                "source_type": src_type,
                "target_type": "",
                "sampled": len(rows),
                "ok": 0,
                "nulls": 0,
                "failed": 0,
                "severity": "block",
                "fidelity_collapse": False,
                "dest_schema_unloaded": True,
                "failure_class": _FailureClass.DEST_SCHEMA_UNLOADED.value,
                "suggested_fix": f"Column '{src}': {DEST_TYPE_UNREAD_REASON}",
            }
            columns.append(entry)
            by_source[src] = entry
            continue
        src_logical = normalize_logical_type(src_type)
        tgt_logical = normalize_logical_type(tgt_type)

        # Only skip truly unbounded TEXT sinks with no declared fidelity loss.
        # Bounded VARCHAR(n) / LOB-tier narrow / national charset must be probed.
        # Specialty DDL (INET/LTREE/…) normalizes to LOGICAL_STRING — must NOT skip
        # or Validate greens empty/invalid while write refuse-raises.
        from services.type_system import specialty_carrier_base

        specialty_base = specialty_carrier_base(tgt_type)
        tgt_name = str(m.get("target") or "").strip()
        live_present = bool(
            (tgt_name and tgt_name in dest_types)
            or (
                tgt_name
                and any(str(k).lower() == tgt_name.lower() for k in dest_types)
            )
        )
        unknown_physical = (
            table_exists is not False
            and not live_present
            and not bool(m.get("create_new"))
        )
        transform = resolve_transform(
            m, column_types=source_types, dest_types=dest_types, dest_kind=str(dest_db_type or "")
        )
        if (
            tgt_logical in _TEXTUAL_LOGICALS
            and is_unlimited_string_carrier(tgt_type)
            and not is_lossy_coercion(
                src_type,
                tgt_type,
                dest_db=dest_db_type,
                dest_table_exists=table_exists,
            )
            and not specialty_base
            and not unknown_physical
            # A typed transform (``json`` on SQL Server's NVARCHAR(MAX) JSON
            # carrier) refuses or nulls cells the carrier alone would keep, so
            # the column is probed with the writer's rule (D297, R8).
            and not _transform_rewrites_empty(transform, m, target=tgt_name)
        ):
            continue

        ok = nulls = sentinel_nulls = failed = 0
        #: Failures the validation mode holds out given their refusal reason
        #: (``validation_mode_contract.mode_holds_out_refusal``), counted on
        #: every failure, not only the five listed in ``sample_failures``.
        held_failed = 0
        calendar_failed = 0
        holdout_kind = ""
        wire_normalize = 0
        wire_failures = 0
        json_scalar_wraps = 0
        sample_failures: list[dict[str, Any]] = []
        sentinel_examples: list[dict[str, Any]] = []
        wire_examples: list[dict[str, Any]] = []
        wrap_examples: list[dict[str, Any]] = []
        raw_failure_values: list[str] = []
        observed_values: list[str] = []
        sample_wire_form: str | None = None
        # Offset-bearing text into a MySQL/MariaDB DATETIME or TIMESTAMP: the
        # writer keeps the instant (UTC digits) but not the offset (finding 8).
        offset_cells: list[str] = []
        offset_disclosed = _offset_label_not_stored(tgt_type, dest_db_type)

        use_wire = False
        wire_check_fn = None
        use_json_wire = False
        dest_l = (dest_db_type or "").strip().lower()
        try:
            from connectors.sql_temporal import (
                dest_uses_sql_wire_probe,
                is_temporal_ddl,
                wire_check_temporal,
            )

            use_wire = dest_uses_sql_wire_probe(dest_db_type) and is_temporal_ddl(tgt_type)
            if use_wire and dest_l in {"snowflake", "bigquery"}:
                from connectors.warehouse_temporal import wire_check_warehouse

                wire_check_fn = lambda val, typ, _d=dest_l: wire_check_warehouse(  # noqa: E731
                    val, typ, engine=_d
                )
            else:
                # Validate must simulate the destination engine's bind, not a
                # generic one (MySQL TIMESTAMP is instant + epoch-bounded).
                wire_check_fn = lambda val, typ, _d=dest_l: wire_check_temporal(  # noqa: E731
                    val, typ, engine=_d
                )
        except ImportError:
            wire_check_fn = None

        # SQL JSON/JSONB bind (MySQL 3140 / empty-string class) — probe after
        # transform so Validate fails before write quarantines nested fields.
        if tgt_logical in _STRUCTURAL_LOGICALS and dest_l in {
            "mysql",
            "mariadb",
            "postgresql",
            "postgres",
            "generic_sql",
            "redshift",
            "duckdb",
            "sqlserver",
            "mssql",
            "snowflake",
            "bigquery",
        }:
            use_json_wire = True
        use_bool_wire = tgt_logical == "boolean" and dest_l in {
            "mysql",
            "mariadb",
            "tidb",
            "postgresql",
            "postgres",
            "generic_sql",
            "redshift",
            "cockroachdb",
            "timescaledb",
            "alloydb",
            "yugabytedb",
            "sqlserver",
            "mssql",
            "duckdb",
            "snowflake",
            "bigquery",
            "oracle",
            "oracledb",
        }
        use_specialty_wire = bool(
            specialty_base
            and dest_l
            in {
                "mysql",
                "mariadb",
                "postgresql",
                "postgres",
                "generic_sql",
                "redshift",
                "duckdb",
                "sqlserver",
                "mssql",
                "snowflake",
                "bigquery",
                "oracle",
                "oracledb",
            }
        )
        # UUID / binary destination wire — same fail-closed path as writers
        # (Airbyte base64 binary + RFC 4122 UUID; never invent).
        _uuid_binary_dests = {
            "mysql",
            "mariadb",
            "postgresql",
            "postgres",
            "generic_sql",
            "sqlserver",
            "mssql",
            "duckdb",
            "snowflake",
            "bigquery",
            "redshift",
            "oracle",
            "oracledb",
            "mongodb",
            "dynamodb",
            "elasticsearch",
            "opensearch",
            "redis",
            "iceberg",
        }
        use_uuid_wire = tgt_logical == "uuid" and dest_l in _uuid_binary_dests
        use_binary_wire = tgt_logical == "binary" and dest_l in _uuid_binary_dests

        from services.timezone_policy import mysql_catalog_instant_sample

        _date_token = bind_column_date_locale(
            (
                lookup_row_value(row, src, None) if isinstance(row, dict) else None
                for row in rows
            ),
            src,
            transform=transform,
        )
        try:
            for idx, row in enumerate(rows):
                raw_cell = lookup_row_value(row, src, DF_MISSING_SENTINEL)
                # Sparse schemaless docs (Mongo/Dynamo): absent / SQL-null sentinels
                # are real NULLs at write — never cast failures or silent-loss blocks.
                # Never use ``raw_cell in {…}`` for arbitrary cells — list/dict values
                # (arrays, nested JSON) are unhashable and crashed Validate mid-probe.
                if is_missing_sentinel(raw_cell) or raw_cell is None:
                    nulls += 1
                    observed_values.append("")
                    continue
                if isinstance(raw_cell, str) and raw_cell in {
                    DF_MISSING_SENTINEL,
                    SQL_NULL_SENTINEL,
                    "__df_ddb_null__",
                }:
                    nulls += 1
                    observed_values.append("")
                    continue
                cell = cell_to_string(raw_cell)
                if cell.strip() in {"", DF_MISSING_SENTINEL, SQL_NULL_SENTINEL, "__df_ddb_null__"}:
                    # Numeric / money destinations: empty is not a natural NULL — write
                    # bind refuses silent invent. Count as coercion failure so Validate
                    # matches write (VARCHAR Map + INT physical is the classic cliff).
                    #
                    # Existing table + missing live DDL for this target: fail-closed —
                    # Map VARCHAR stamp must not green empties when physical may be typed.
                    tgt_name = str(m.get("target") or "").strip()
                    live_present = bool(
                        (tgt_name and tgt_name in dest_types)
                        or (
                            tgt_name
                            and any(
                                str(k).lower() == tgt_name.lower() for k in dest_types
                            )
                        )
                    )
                    unknown_physical = (
                        table_exists is not False
                        and not live_present
                        and not bool(m.get("create_new"))
                        and tgt_logical in _TEXTUAL_LOGICALS
                        and not specialty_base
                    )
                    if unknown_physical or tgt_logical in {
                        "integer",
                        "float",
                        "decimal",
                        "number",
                        "money",
                        "uuid",
                        "boolean",
                        "json",
                        "array",
                        "struct",
                        "map",
                        "date",
                        "datetime",
                        "time",
                        "timestamp",
                    } or (
                        specialty_base
                        and specialty_base not in {"CITEXT", "TSVECTOR"}
                    ):
                        # File/Excel blanks are absence. The writer stores SQL NULL
                        # on a nullable typed column (``empty_cells_as_null``).
                        # A numeric/temporal/boolean/uuid/binary extract cannot
                        # store ""; that blank is a flattened SQL NULL and must
                        # not block overwrite, including lenient mode.
                        # Proven NOT NULL and unknown physical DDL stay blocked.
                        # A text column's empty string stays a stored value.
                        from services.blank_cell_contract import (
                            nullable_typed_blank_is_absence,
                        )

                        if (
                            not unknown_physical
                            and nullable_typed_blank_is_absence(
                                cell,
                                m,
                                tgt_name,
                                empty_cells_as_null=empty_cells_as_null,
                                dest_nullability=dest_nullability,
                                source_type=src_type,
                                database_extract=database_extract,
                            )
                        ):
                            nulls += 1
                            observed_values.append("")
                            continue
                        failed += 1
                        if len(sample_failures) < SAMPLE_FAILURE_LIMIT:
                            sample_failures.append({
                                "row": idx,
                                "value": cell[:120],
                                "reason": (
                                    "Empty value into existing table with unknown "
                                    "physical DDL — refuse silent NULL invent "
                                    "(re-introspect destination or remap)"
                                    if unknown_physical
                                    else (
                                        f"Empty value cannot coerce to "
                                        f"{specialty_base or tgt_logical} — "
                                        "refuse silent NULL invent (quarantine or remap)"
                                    )
                                ),
                            })
                            raw_failure_values.append(cell[:120])
                        continue
                    if transform:
                        # The writer's own cell pipeline decides a blank under a
                        # transform: NULL when blanks are absence, else refused.
                        _blank, blank_err = _writer_cell(
                            cell, transform, m, empty_cells_as_null=empty_cells_as_null,
                            dest_nullability=dest_nullability, target=tgt_name,
                        )
                        if blank_err:
                            failed += 1
                            if len(sample_failures) < SAMPLE_FAILURE_LIMIT:
                                sample_failures.append({"row": idx, "value": cell[:120], "reason": blank_err})
                                raw_failure_values.append(cell[:120])
                            continue
                    nulls += 1
                    observed_values.append(cell)
                    continue
                observed_values.append(cell)
                # A MySQL TIMESTAMP sample is UTC digits with the offset
                # stripped by the driver. Wiring it here matches the reader.
                # DATETIME stays a wall clock.
                bind_cell = mysql_catalog_instant_sample(cell, src_type)
                if not isinstance(bind_cell, str):
                    bind_cell = cell
                converted, err = apply_transform(bind_cell, transform)
                # Transform refuse of null sentinels (N/A, "null", …) is non-null →
                # NULL loss, not a bind failure. Count as sentinel_nulls so strict
                # blocks and balanced warns — matching the severity model below.
                if err and "Null sentinel" in err:
                    sentinel_nulls += 1
                    if len(sentinel_examples) < SAMPLE_FAILURE_LIMIT:
                        sentinel_examples.append({"row": idx, "value": cell[:120]})
                    if len(sample_failures) < SAMPLE_FAILURE_LIMIT:
                        sample_failures.append({"row": idx, "value": cell[:120], "reason": err})
                        raw_failure_values.append(cell[:120])
                elif err:
                    failed += 1
                    if mode_holds_out_refusal(mode, err, record_batch=file_row_quarantine):
                        held_failed += 1
                        calendar_failed += int(is_date_holdout_refusal(err))
                    if len(sample_failures) < SAMPLE_FAILURE_LIMIT:
                        sample_failures.append({"row": idx, "value": cell[:120], "reason": err})
                        raw_failure_values.append(cell[:120])
                elif converted is None:
                    if cell.strip() == "":
                        nulls += 1
                    else:
                        sentinel_nulls += 1
                        if len(sentinel_examples) < SAMPLE_FAILURE_LIMIT:
                            sentinel_examples.append({"row": idx, "value": cell[:120]})
                elif is_missing_sentinel(converted) or str(converted) in {
                    DF_MISSING_SENTINEL,
                    SQL_NULL_SENTINEL,
                }:
                    nulls += 1
                else:
                    # Mongo JSON/VARIANT binds through the writer's own function:
                    # a redact / hash_pii token is a JSON string value there, any
                    # other non-JSON text refuses before Execute (D397, R8).
                    if dest_l in {"mongodb", "mongo"} and tgt_logical in _STRUCTURAL_LOGICALS:
                        try:
                            from connectors.mongodb_writer import bind_mongo_json_field

                            bind_mongo_json_field(converted, transform)
                        except (TypeError, ValueError) as exc:
                            failed += 1
                            if len(sample_failures) < SAMPLE_FAILURE_LIMIT:
                                sample_failures.append({
                                    "row": idx,
                                    "value": cell[:120],
                                    "reason": str(exc),
                                })
                                raw_failure_values.append(cell[:120])
                            continue
                    # Domain change: bare scalar → JSON string literal (VARIANT/JSON).
                    if tgt_logical in _STRUCTURAL_LOGICALS and _is_json_scalar_wrap(
                        cell, converted
                    ):
                        json_scalar_wraps += 1
                        if len(wrap_examples) < SAMPLE_FAILURE_LIMIT:
                            wrap_examples.append({
                                "row": idx,
                                "value": cell[:120],
                                "wire_form": str(converted)[:120],
                                "reason": (
                                    "Bare scalar wrapped as JSON string literal "
                                    "(domain change — Accept risk if intentional)"
                                ),
                            })
                    # The float carrier window the writer binds through (D59):
                    # SQL Server FLOAT(53) refuses subnormals, a 4-byte REAL
                    # refuses 1e39. A value Execute refuses must not pass here.
                    float_refusal = (
                        _float_carrier_refusal(converted, tgt_type, dest_db_type)
                        if tgt_logical == "float"
                        else ""
                    )
                    if not float_refusal and tgt_logical in _STRUCTURAL_LOGICALS:
                        # D206: a native JSON type that would store a different
                        # number (MySQL JSON doubles, BSON, VARIANT) — the
                        # writer refuses the same cell, Gate-8 would fail it.
                        from services.json_number_capacity import json_number_refusal

                        float_refusal = json_number_refusal(
                            converted, engine=dest_l, ddl_type=tgt_type
                        )
                    if float_refusal:
                        failed += 1
                        if len(sample_failures) < SAMPLE_FAILURE_LIMIT:
                            sample_failures.append({
                                "row": idx, "value": cell[:120], "reason": float_refusal,
                            })
                            raw_failure_values.append(cell[:120])
                        continue
                    if offset_disclosed:
                        offset_cells.append(cell)
                    # Destination-wire probe: transform-engine ISO-Z ≠ SQL/warehouse bind.
                    if use_wire and wire_check_fn is not None:
                        probe_val = converted if converted is not None else cell
                        wire = wire_check_fn(probe_val, tgt_type)
                        if not wire.get("ok"):
                            wire_failures += 1
                            failed += 1
                            if len(sample_failures) < SAMPLE_FAILURE_LIMIT:
                                sample_failures.append({
                                    "row": idx,
                                    "value": cell[:120],
                                    "reason": wire.get("reason") or "Destination wire bind failed",
                                    "wire_form": wire.get("wire_value"),
                                })
                                raw_failure_values.append(cell[:120])
                            continue
                        if wire.get("wire_value") and sample_wire_form is None:
                            sample_wire_form = str(wire["wire_value"])
                        if wire.get("needs_normalize"):
                            wire_normalize += 1
                            if len(wire_examples) < SAMPLE_FAILURE_LIMIT:
                                wire_examples.append({
                                    "row": idx,
                                    "value": cell[:120],
                                    "wire_form": wire.get("wire_value"),
                                    "reason": wire.get("reason") or "Will normalize for destination",
                                })
                    if use_json_wire or use_bool_wire or use_uuid_wire or use_binary_wire or use_specialty_wire:
                        try:
                            from connectors.sql_bind import normalize_sql_bind_value

                            bind_type = tgt_type or (
                                "JSON"
                                if use_json_wire
                                else (
                                    "BOOLEAN"
                                    if use_bool_wire
                                    else (
                                        "UUID"
                                        if use_uuid_wire
                                        else ("BYTEA" if use_binary_wire else tgt_type)
                                    )
                                )
                            )
                            bound = normalize_sql_bind_value(
                                converted,
                                bind_type,
                                engine=dest_l or "mysql",
                            )
                            # Informal yes/no pass through without raising — writers
                            # still refuse non-bool. Fail Validate to match write.
                            if use_bool_wire and not isinstance(bound, bool) and not (
                                isinstance(bound, int) and bound in (0, 1)
                            ):
                                raise ValueError(
                                    f"BOOLEAN refused informal wire {cell[:64]!r} "
                                    "(refuse invent — use true/false/0/1)"
                                )
                            if sample_wire_form is None and bound is not None:
                                sample_wire_form = (
                                    bound.hex()[:120]
                                    if isinstance(bound, (bytes, bytearray))
                                    else str(bound)[:120]
                                )
                        except Exception as wire_exc:
                            wire_failures += 1
                            failed += 1
                            if mode_holds_out_refusal(
                                mode, str(wire_exc), record_batch=file_row_quarantine
                            ):
                                held_failed += 1
                            if len(sample_failures) < SAMPLE_FAILURE_LIMIT:
                                sample_failures.append({
                                    "row": idx,
                                    "value": cell[:120],
                                    "reason": f"SQL bind failed: {wire_exc}",
                                })
                                raw_failure_values.append(cell[:120])
                            continue
                    # Declared-scale fit: a value that parses but carries more
                    # fractional digits than NUMERIC(p,s) declares is quarantined
                    # by the writer (PG would silently round at INSERT). Validate
                    # must mirror write — M16: a TEXT → NUMERIC(15,7) plan with
                    # 9-decimal samples cannot report "coerces cleanly".
                    if tgt_logical in {"decimal", "number"}:
                        from connectors.writer_common import (
                            fits_decimal,
                            parse_decimal_precision_scale,
                        )

                        _parsed = parse_decimal_precision_scale(
                            tgt_type, dest_db=dest_l
                        )
                        if _parsed and not fits_decimal(
                            converted, _parsed[0], _parsed[1], dest_db=dest_l
                        ):
                            failed += 1
                            if len(sample_failures) < SAMPLE_FAILURE_LIMIT:
                                sample_failures.append({
                                    "row": idx,
                                    "value": cell[:120],
                                    "reason": (
                                        f"Value exceeds declared scale "
                                        f"{tgt_type} — writer quarantines "
                                        f"(never rounds silently); widen "
                                        f"the destination type or remap"
                                    ),
                                })
                                raw_failure_values.append(cell[:120])
                            continue
                    ok += 1
        finally:
            if _date_token is not None:
                reset_active_date_locale(_date_token)


        # Only report columns that carry real coercion risk: a typed target with
        # values that fail or get placeholder-nulled, or where source disagrees
        # with the destination logical type (genuine coercion happening).
        # Structural JSON/array pairs are always surfaced so Validate can label
        # them as serialization (not a scary cast) when they round-trip cleanly.
        # Same-logical YEAR/MONEY/width/IEEE collapses must not early-continue.
        # Measured cells decide a code-page sink. An unread column stays a
        # collapse; an ASCII zip code into Latin-1 VARCHAR does not.
        code_page_population = observed_values or None
        target = str(m.get("target") or src)
        fidelity_collapse = bool(
            is_precision_collapse_coercion(
                src_type,
                tgt_type,
                dest_db=dest_db_type,
                dest_table_exists=table_exists,
                population=code_page_population,
                source=src,
                target=target,
                proven=proven_width_narrowings,
            )
            or is_lossy_coercion(
                src_type,
                tgt_type,
                dest_db=dest_db_type,
                dest_table_exists=table_exists,
                population=code_page_population,
                source=src,
                target=target,
                proven=proven_width_narrowings,
            )
            or is_nested_shape_collapse(src_type, tgt_type, dest_db=dest_db_type)
        )
        # A file column is VARCHAR only because it contains 007. The integers
        # fit the numeric destination; those identifier rows are quarantined
        # at write. That is not a VARCHAR→BIGINT collapse of the column (D467).
        if fidelity_collapse and _leading_zero_text_quarantines(
            src_type, tgt_type, code_page_population
        ):
            fidelity_collapse = False
        coercion_required = src_logical != tgt_logical
        structural_pair = (
            src_logical in _STRUCTURAL_LOGICALS and tgt_logical in _STRUCTURAL_LOGICALS
        )
        offset_note = offset_disclosure(src_type, tgt_type, offset_cells, dest_db_type)
        if (
            failed == 0
            and sentinel_nulls == 0
            and wire_normalize == 0
            and json_scalar_wraps == 0
            and not offset_note
            and not coercion_required
            and not structural_pair
            and not fidelity_collapse
        ):
            continue

        if failed:
            # A signed continue-policy contract is the operator's decision that
            # unfit cells hold out to quarantine. Keeping the column at "block"
            # left Validate green while the report it publishes still declared a
            # blocking failure — two answers for one column.
            # A column that also casts cleanly is the same holdout without a
            # signature: one bad row near the top of a file must not fail the
            # load. Every sampled value failing is still a broken mapping.
            from services.migration_risk_contract import (
                mapping_has_clearing_risk_contract,
            )

            contract_present = isinstance(
                m.get("risk_contract") or m.get("riskContract"), dict
            )
            # The mode's holdout policy, decided once from every failure's
            # refusal reason (validation_mode_contract.mode_holdout_kind):
            # balanced on a file holds out only invalid-calendar refusals below
            # one in five sampled values (QA browser 3); lenient every cast
            # refusal. G3 and G8 consume ``holdout_kind``.
            column_holdout = "" if contract_present else mode_holdout_kind(
                mode,
                failed=failed,
                held=held_failed,
                cast_ok=ok,
                record_batch=file_row_quarantine,
                calendar=calendar_failed,
            )
            # The column's ONE verdict (validation_mode_contract.mode_holdout_kind,
            # share-bounded): a held column is a warning, everything else blocks.
            severity = "warn" if mapping_has_clearing_risk_contract(m) or column_holdout else "block"
            holdout_kind = column_holdout
        elif sentinel_nulls and strict_null_loss:
            # Non-null → NULL is potential data loss; never green-light under strict.
            severity = "block"
        elif sentinel_nulls or wire_normalize or json_scalar_wraps or offset_note:
            severity = "warn"
        else:
            severity = "ok"

        structural = tgt_logical in _STRUCTURAL_LOGICALS or _looks_structural(observed_values)
        failure_reasons = [
            str(sf.get("reason") or "")
            for sf in sample_failures
            if isinstance(sf, dict) and sf.get("reason")
        ]
        fix, suggested_type, suggested_transform, failure_class = _build_suggestion(
            source=src,
            source_type=src_type,
            target_type=tgt_type,
            target_logical=tgt_logical,
            failed=failed,
            sentinel_nulls=sentinel_nulls,
            sampled=len(rows),
            failure_examples=raw_failure_values,
            dest_db_type=dest_db_type,
            structural=structural,
            failure_reasons=failure_reasons,
        )
        if severity != "block" and fidelity_collapse:
            # Keep fidelity_collapse=true for honesty. Soften severity only with a
            # verified continue-policy Risk Contract (boolean ack never enough).
            from services.migration_risk_contract import mapping_has_clearing_risk_contract

            risk_cleared = mapping_has_clearing_risk_contract(m)
            severity = "warn" if risk_cleared else "block"
            if failure_class is None:
                # A declared collapse blocks even when the sample coerces, so it
                # must carry the same root cause a failing value would: without
                # one the gate names no class and Studio has no primary action.
                from services.decision_kernel import rank_suggested_target_type
                from services.decision_kernel.findings import (
                    FailureClass,
                    classify_declared_collapse,
                )

                failure_class = classify_declared_collapse(src_type, tgt_type).value
                if not suggested_type:
                    suggested_type = (
                        rank_suggested_target_type(
                            source_type=src_type,
                            target_type=tgt_type,
                            dest_db=dest_db_type,
                            failure_class=FailureClass(failure_class),
                            failure_examples=raw_failure_values,
                        )
                        or None
                    )
            if not fix:
                fix = (
                    f"Column '{src}' → {tgt_type}: declared mapping collapses fidelity "
                    f"({src_type} → {tgt_type}) even when preview samples coerce. "
                    f"Widen the destination type, add an explicit transform, or sign a "
                    f"Migration Risk Contract with CAST_AND_CONTINUE."
                    if not risk_cleared
                    else (
                        f"Column '{src}' → {tgt_type}: declared fidelity collapse "
                        f"({src_type} → {tgt_type}) — continue-policy Risk Contract signed."
                    )
                )
        if wire_normalize and not fix:
            example = wire_examples[0] if wire_examples else {}
            fix = (
                f"Column '{src}' → {tgt_type}: {wire_normalize} of {len(rows)} sampled "
                f"value(s) use ISO timestamps (e.g. {example.get('value', '…')!r}). "
                f"Datawrap will normalize to {example.get('wire_form') or 'YYYY-MM-DD HH:MM:SS'} "
                f"at write time for destination SQL/warehouse temporal bind."
            )
        if offset_note and not fix:
            fix = f"Column '{src}' → {offset_note}."
        if json_scalar_wraps and not fix:
            example = wrap_examples[0] if wrap_examples else {}
            fix = (
                f"Column '{src}' → {tgt_type}: {json_scalar_wraps} of {len(rows)} sampled "
                f"value(s) are bare scalars wrapped as JSON string literals "
                f"(e.g. {example.get('value', '…')!r} → {example.get('wire_form', '…')!r}). "
                f"Values load, but the domain changes — Accept risk on Map if intentional, "
                f"or emit real JSON objects/arrays upstream."
            )

        tgt_name = str(m.get("target", src) or src)
        dest_col_exists = bool(
            table_exists is True
            and (
                tgt_name in dest_types
                or tgt_name.lower() in {k.lower() for k in dest_types}
            )
        )
        structural_preserve = (
            src_logical in _STRUCTURAL_LOGICALS
            and tgt_logical in _STRUCTURAL_LOGICALS
            and failed == 0
            and sentinel_nulls == 0
        )
        framing = None
        if structural_preserve:
            nested_to_doc = is_nested_document_collapse(
                src_type, tgt_type, dest_db=dest_db_type
            )
            nested_shape_loss = is_nested_shape_collapse(
                src_type, tgt_type, dest_db=dest_db_type
            )
            shape_ok = (
                not nested_to_doc
                and not nested_shape_loss
                and src_logical == tgt_logical
            )
            framing = {
                "kind": (
                    "nested_document_serialization"
                    if nested_to_doc
                    else (
                        "nested_shape_collapse"
                        if nested_shape_loss
                        else "structured_serialization"
                    )
                ),
                "label": (
                    "Nested→document serialization (field DDL not preserved)"
                    if nested_to_doc
                    else (
                        "Nested shape collapse (field/element contract lost)"
                        if nested_shape_loss
                        else "Structured-data serialization"
                    )
                ),
                "source_shape": src_logical,
                "target_shape": tgt_logical,
                "shape_preserved": shape_ok,
                "elements_preserved": shape_ok,
                "sample_round_trip": bool(sample_wire_form) or ok > 0,
            }
            if not fix:
                if nested_to_doc:
                    fix = (
                        f"Column '{src}' → {tgt_type}: fielded {src_logical} serialized to "
                        f"opaque {tgt_logical} — values may round-trip as JSON, but nested "
                        f"field DDL is not preserved. Prefer native STRUCT/OBJECT on the "
                        f"destination, or set struct_policy=store_as_json intentionally."
                    )
                elif nested_shape_loss:
                    fix = (
                        f"Column '{src}' → {tgt_type}: nested field/element contract collapses "
                        f"({src_type} → {tgt_type}) even when preview samples coerce. "
                        f"Align STRUCT/MAP/ARRAY element types or widen the destination."
                    )
                else:
                    fix = (
                        f"Column '{src}' → {tgt_type}: structured {src_logical} serialized to "
                        f"destination {tgt_logical} with shape preserved on the sample "
                        f"({ok}/{len(rows)} OK). This is serialization, not a lossy cast."
                    )
        # Surface declared-collapse framing so Validate never reads as "clean wire"
        # when samples coerce but IEEE/width/TZ contracts still collapse.
        if fidelity_collapse and framing is None:
            framing = {
                "kind": "fidelity_collapse",
                "label": (
                    "Sample coerces — declared type path collapses fidelity "
                    "(not soft-passed)"
                ),
                "source_shape": src_logical,
                "target_shape": tgt_logical,
                "shape_preserved": False,
                "elements_preserved": False,
                "sample_round_trip": failed == 0 and ok > 0,
            }
        entry = {
            "source": src,
            "target": tgt_name,
            "source_type": src_type,
            "target_type": tgt_type,
            "target_logical": tgt_logical,
            "transform": transform,
            "sampled": len(rows),
            "ok": ok,
            "nulls": nulls,
            "sentinel_nulls": sentinel_nulls,
            "failed": failed,
            "holdout_kind": holdout_kind,
            "wire_normalize": wire_normalize,
            "wire_failures": wire_failures,
            "json_scalar_wraps": json_scalar_wraps,
            "unmeasured_loss": offset_note,
            "sample_failures": sample_failures,
            "sentinel_examples": sentinel_examples,
            "wire_examples": wire_examples,
            "wrap_examples": wrap_examples,
            "sample_wire_form": sample_wire_form,
            "severity": severity,
            "fidelity_collapse": fidelity_collapse,
            "failure_class": failure_class,
            "suggested_fix": fix,
            "suggested_target_type": suggested_type,
            "suggested_transform": suggested_transform,
            "destination_exists": dest_col_exists,
            "table_exists": table_exists,
            "framing": framing,
        }
        columns.append(entry)
        by_source[src] = entry

    return {
        "checked": len(columns),
        "sampled_rows": len(rows),
        "has_blocking_failures": any(c["severity"] == "block" for c in columns),
        "dest_schema_unloaded_columns": [
            str(c.get("source") or "")
            for c in columns
            if c.get("dest_schema_unloaded") is True
        ],
        "columns": columns,
        "by_source": by_source,
    }


def _dst_gap_reason(failure_reasons: list | None) -> str:
    """The first "wall clock ... does not exist in timezone ..." refusal, or ""."""
    for reason in failure_reasons or []:
        text = str(reason or "").strip()
        if "does not exist in timezone" in text.lower():
            return text
    return ""
