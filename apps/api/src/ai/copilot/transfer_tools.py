"""Real transfer planning and confirm-gated execution for Datawrap Pilot.

The pilot could describe transfers but never run one, and what it *did* describe
was invented: the old ``plan_transfer_route`` matched substrings like "csv" in a
connector name and returned a hardcoded gate list whose IDs did not even exist in
``PREFLIGHT_GATES``. Advice that looks authoritative and is fabricated is worse
than no advice, because an operator acts on it.

This module replaces that with the engine's own answers:

``plan_transfer``
    Introspects **both** endpoints live, runs the canonical
    ``run_mapping_pipeline`` for column mapping, type conversions and fidelity
    risk, then runs the real 9-gate preflight (``run_file_preflight`` +
    ``apply_policy_gates``) and persists it so the operator gets a citable
    ``run_id``. Nothing here is heuristic — every claim traces to a gate result
    or a mapping proof entry.

``start_transfer``
    Never executes. It re-plans, refuses outright when preflight blocks, and
    otherwise stages the ``TransferRequest`` in the server-side ack ledger,
    returning ``requires_confirm`` plus a redacted preview. The transfer only
    runs after an explicit Confirm through ``POST /copilot/confirm``, which is
    also where credentials stay — the chat transcript never carries them.

Two safety rules are deliberate and load-bearing:

* ``skip_preflight`` is never settable from chat. The gates are the only thing
  standing between a typo and a truncated destination table.
* An overwriting sync mode has to be asked for in words. Defaulting to
  overwrite because it "just works" would let one ambiguous sentence delete a
  destination table's contents.
"""

from __future__ import annotations

import json
import logging
import re
from typing import Any

from .query_tools import _tool_result
from .schema_tools import (
    AmbiguousConnectorError,
    _safe_connector,
    introspect_connector_table as _introspect,
)
from .tool_deadline import Step, describe_target, bounded_step, note_step, parallel_steps, step_seconds

_LOG = logging.getLogger(__name__)

# Engine tokens, not prose. The old stub returned labels like "Incremental CDC"
# that no engine call accepts. Every token here resolves to a canonical mode in
# ``services.sync_cursor``, which :func:`normalize_sync_mode` enforces.
SYNC_MODES = (
    "full_refresh_append",
    "full_refresh_overwrite",
    "incremental_append",
    "incremental_upsert",
    "cdc_incremental",
    # Full-source read, key-idempotent write (D208): no watermark.
    "upsert",
)

# Only these words authorise destroying rows that are already there. Matching is
# whole-word (see :func:`sync_mode_from_phrase`), not substring: plain
# ``in`` matching let a table named ``replacements`` select overwrite and wipe a
# destination the operator never asked to clear.
_OVERWRITE_PHRASES = (
    "overwrite",
    "replace",
    "truncate",
    "wipe",
    # "full refresh" alone is NOT destructive — operators say that for a
    # reload-append. Only the explicit overwrite form authorises a wipe.
    "full refresh overwrite",
    "full_refresh_overwrite",
)
# D208: only these read from a watermark. A bare "upsert"/"merge" says how to
# write, not what to read — it is a full-source upsert, never incremental.
_INCREMENTAL_UPSERT_PHRASES = (
    "incremental upsert", "incremental_upsert", "incremental merge",
    "dedupe", "deduplicate",
)
_UPSERT_PHRASES = ("upsert", "merge")
_APPEND_PHRASES = ("append", "add to", "insert into", "full refresh append", "full_refresh_append")

_MAX_PREVIEW_MAPPINGS = 40


def sync_mode_from_phrase(spoken: str, *, default: str = "full_refresh_append") -> str:
    """Map a natural-language operator phrase to a sync-mode token.

    Returns a raw candidate that is then canonicalised by
    ``services.sync_cursor.normalize_sync_mode``. Phrase matching uses
    whole-phrase / word-boundary checks so a table named ``replacements``
    cannot authorise a destructive overwrite.
    """
    text = (spoken or "").strip().lower()
    if not text:
        return default
    if text in SYNC_MODES:
        return text
    # Engine-only tokens Pilot used to drop to append. Keep them so callable
    # refusal and policy gates see SCD2 / mirror instead of a silent rewrite.
    raw = text.replace("-", "_").replace(" ", "_")
    if raw in {"scd2", "scd_2", "slowly_changing_dimension"}:
        return "scd2"
    if raw in {"mirror", "full_refresh_mirror"}:
        return "mirror"
    # The published vocabulary (GET /transfer/capabilities, schedules, the
    # store) is accepted as written: ``incremental_deduped`` is the catalog's
    # name for incremental_upsert, ``cdc`` for cdc_incremental (D429).
    catalog = _catalog_sync_mode(raw)
    if catalog:
        return catalog
    # Exact phrase first, then token-boundary contains for multi-word phrases.
    for phrase in _OVERWRITE_PHRASES:
        if text == phrase or f" {phrase} " in f" {text} ":
            return "full_refresh_overwrite"
    for phrase in _INCREMENTAL_UPSERT_PHRASES:
        if text == phrase or f" {phrase} " in f" {text} ":
            return "incremental_upsert"
    for phrase in _UPSERT_PHRASES:
        if text == phrase or f" {phrase} " in f" {text} ":
            return "upsert"
    if text == "cdc" or "change data capture" in text or text.startswith("cdc "):
        return "cdc_incremental"
    for phrase in _APPEND_PHRASES:
        if text == phrase or f" {phrase} " in f" {text} ":
            return "full_refresh_append"
    return default


#: Catalog (``services.sync_cursor``) name -> the Pilot spelling of the same mode.
_PILOT_SPELLING = {"incremental_deduped": "incremental_upsert", "cdc": "cdc_incremental"}
#: Planner modes beyond :data:`SYNC_MODES` (engine-only spellings it also plans).
_PLANNER_EXTRA_MODES = ("scd2", "mirror")


def _catalog_sync_mode(token: str) -> str:
    """The Pilot spelling of a published (canonical) sync-mode name, or ``""``.

    Only the canonical names: an alias such as ``truncate`` must still go
    through the whole-word phrase rules, which alone authorise an overwrite.
    """
    from services.sync_cursor import CANONICAL_SYNC_MODES

    if token not in CANONICAL_SYNC_MODES:
        return ""
    pilot = _PILOT_SPELLING.get(token, token)
    return pilot if pilot in SYNC_MODES or pilot in _PLANNER_EXTRA_MODES else ""


def planner_sync_mode_names() -> str:
    """Every mode the planner accepts, each with its published alias (D429)."""
    aliases = {pilot: catalog for catalog, pilot in _PILOT_SPELLING.items()}
    return ", ".join(
        f"{mode} (alias {aliases[mode]})" if mode in aliases else mode
        for mode in (*SYNC_MODES, *_PLANNER_EXTRA_MODES)
    )


def normalize_sync_mode(
    spoken: str,
    *,
    default: str = "full_refresh_append",
    strict: bool = False,
) -> str:
    """Pilot-facing wrapper: phrase → sync-mode token, engine-validated.

    The Pilot keeps emitting its historical spellings because every engine path
    already aliases them onto canonical modes. What changed is that the result
    is now *checked* against the one canonical table in ``services.sync_cursor``
    before it is returned, so a phrase can no longer resolve to a token the
    engine would quietly ignore and degrade to full-read + insert.

    ``strict=True`` (used when the operator *explicitly* named a mode) refuses
    an unresolvable token instead of silently changing load semantics — a typo
    like ``teleport_mode`` must not quietly become ``full_refresh_append``
    (QA T06: that silently duplicates rows on every re-run).
    """
    from services.sync_cursor import CANONICAL_SYNC_MODES
    from services.sync_cursor import normalize_sync_mode as _canonical

    if strict and (spoken or "").strip():
        # Passing default=None distinguishes "unrecognized token" from "the
        # phrase legitimately resolved to the default mode".
        recognized = sync_mode_from_phrase(spoken, default=None)  # type: ignore[arg-type]
        if recognized is None or _canonical(recognized, default="") not in CANONICAL_SYNC_MODES:
            raise ValueError(
                f"Unknown sync_mode {spoken!r} — I will not guess the load semantics. "
                f"Valid modes: {planner_sync_mode_names()}."
            )

    candidate = sync_mode_from_phrase(spoken, default=default)
    canonical = _canonical(candidate, default=default)
    if canonical not in CANONICAL_SYNC_MODES:
        _LOG.warning(
            "Pilot phrase %r produced sync_mode %r, which no engine mode "
            "accepts; falling back to the non-destructive default %r.",
            spoken,
            candidate,
            default,
        )
        return default
    return candidate


def _canonical_mode_name(mode: str) -> str:
    from services.sync_cursor import normalize_sync_mode as _canonical

    return _canonical(mode, default="")


_CALLABLE_TABLE_RE = re.compile(r"^\s*(CALL|EXEC(?:UTE)?|SELECT)\b", re.IGNORECASE)


def resolve_callable_plan_source(
    *,
    source_table: str = "",
    source_read_mode: str = "",
    procedure_call: str = "",
    source_query: str = "",
    procedure_params: Any = None,
    dialect: str = "",
) -> dict[str, Any] | None:
    """Detect a CALL/SELECT extract in Pilot args. None means a table plan.

    A bare stream label (``get_orders``) is not enough — that is how a colliding
    table gets introspected. The operator must paste the statement, or put
    CALL/SELECT in the table slot.
    """
    from services.procedure_source import (
        CALLABLE_MODES,
        ProcedureSourceError,
        parse_callable_source,
        stream_name_for_callable,
    )

    mode = (source_read_mode or "").strip().lower()
    text = str(procedure_call or source_query or "").strip()
    table = (source_table or "").strip()
    if not text and _CALLABLE_TABLE_RE.match(table):
        text = table
        if mode not in CALLABLE_MODES:
            mode = "query" if table.lstrip().upper().startswith("SELECT") else "procedure"
    elif mode not in CALLABLE_MODES:
        if text:
            # LLM often sends CALL/SELECT without setting source_read_mode.
            mode = (
                "query"
                if (source_query or text).lstrip().upper().startswith("SELECT")
                else "procedure"
            )
        else:
            return None
    if not text:
        raise ProcedureSourceError(
            "Callable plan needs the CALL/SELECT text, not just a stream name."
        )
    params = procedure_params
    if isinstance(params, str):
        try:
            params = json.loads(params)
        except Exception:
            params = {}
    if not isinstance(params, dict):
        params = {}
    spec = parse_callable_source(text, dialect=dialect, mode=mode, params=params)
    return {
        "mode": spec.mode,
        "text": text,
        "params": dict(spec.params),
        "stream_name": stream_name_for_callable(spec),
        "sql": spec.sql,
    }


# The profile is the first values. A leading zero later in the same sample
# (``007`` on row 29) is kept too. The scan stops at this many rows: walking
# every cell of a wide extract called the full identifier check and dominated
# plan time (5000×500).
_COLUMN_SAMPLE_PROFILE = 20
_COLUMN_SAMPLE_SCAN_ROWS = 500


def _raw_might_keep_a_leading_zero(value: Any) -> bool:
    """True when the cell is worth the identifier check.

    Only a string can still be carrying a zero. The first character (after an
    optional sign) has to be ``0``, and the next character not ``.``.
    """
    if not isinstance(value, str):
        return False
    text = value.strip()
    if len(text) <= 1:
        return False
    if text[0] in "+-":
        return len(text) > 2 and text[1] == "0" and text[2] != "."
    return text[0] == "0" and text[1] != "."


def _plan_sample_size_warnings(
    source_kind: str, source_format: str, sample_rows: list[dict[str, Any]]
) -> list[dict[str, str]]:
    """Say how many rows decided the plan's column types (D467).

    The planner reads a bounded sample. A leading zero past that window is
    not visible here; the write quarantines it instead of storing the number
    with the zero removed.
    """
    from services.preflight_source_kind import source_is_record_batch

    if not source_is_record_batch(source_kind, source_format) or not sample_rows:
        return []
    count = len(sample_rows)
    return [{
        "id": "plan_sample_size",
        "message": (
            f"Column types were decided from the first {count} sampled rows. "
            "A leading zero past that sample is quarantined at write, not stored "
            "as a number with the zero removed."
        ),
    }]


def _column_samples(rows: list[dict[str, Any]], columns: list[str]) -> dict[str, list[str]]:
    """Per-column sample values, nulls excluded, in the pipeline's shape.

    The first ``_COLUMN_SAMPLE_PROFILE`` values are the profile. One
    leading-zero identifier in the next rows, up to
    ``_COLUMN_SAMPLE_SCAN_ROWS``, is kept as well: stopping at 20 typed the
    column integer and the run stored 7.
    """
    from services.schema_inference import leading_zero_identifier
    from services.value_serializer import evidence_text

    out: dict[str, list[str]] = {}
    window = rows[:_COLUMN_SAMPLE_SCAN_ROWS]
    for name in columns:
        vals: list[str] = []
        saw_identifier = False
        for row in window:
            v = row.get(name)
            if v is None or v == "":
                continue
            if len(vals) >= _COLUMN_SAMPLE_PROFILE:
                if saw_identifier:
                    break
                if not _raw_might_keep_a_leading_zero(v):
                    continue
                text = evidence_text(v)
                if leading_zero_identifier(text):
                    vals.append(text)
                    break
                continue
            text = evidence_text(v)
            vals.append(text)
            saw_identifier = saw_identifier or leading_zero_identifier(text)
        out[name] = vals
    return out


def _schema_rows(
    columns: list[dict[str, Any]],
    samples: dict[str, list[str]] | None = None,
) -> list[dict[str, Any]]:
    """Shape introspected columns the way the mapping pipeline expects.

    Samples matter more than they look. The confidence blend carries a
    ``data_quality`` axis derived from real values; with no samples it settles
    near 0.375 and drags an exact ``id``→``id`` match down to 0.70, which is
    below G4/G9 thresholds. A schema-only plan would therefore block transfers
    between *identical* tables. Feeding the rows we already sampled for the
    gates fixes the confidence at its source rather than lowering the gate.
    """
    samples = samples or {}
    rows: list[dict[str, Any]] = []
    for col in columns:
        name = str(col.get("name") or "").strip()
        if not name:
            continue
        rows.append({
            "name": name,
            "inferred_type": str(col.get("inferred_type") or "TEXT"),
            "nullable": bool(col.get("nullable", True)),
            "samples": list(col.get("samples") or samples.get(name) or [])[:20],
            # A destination column at the database default collation (D275).
            **({"collation_note": col["collation_note"]} if col.get("collation_note") else {}),
        })
    return rows


def _transfer_decision(preflight: dict[str, Any]) -> str:
    """Execute decision from proof bundle — never invent approve from passed alone."""
    return str(
        (
            (preflight.get("proof_bundle") or {}).get("transfer_decision") or {}
        ).get("decision")
        or ""
    ).strip().lower()


def _pii_acknowledgement(raw: dict[str, Any] | None) -> dict[str, str] | None:
    """Validate the operator's PII/compliance acknowledgement (or None)."""
    if not raw:
        return None
    if not isinstance(raw, dict):
        raise ValueError("pii_acknowledgement must be an object with approved_by and reason.")
    approved_by = str(raw.get("approved_by") or "").strip()
    reason = str(raw.get("reason") or "").strip()
    if not approved_by or not reason:
        raise ValueError(
            "pii_acknowledgement needs approved_by and reason — an unsigned "
            "acknowledgement cannot clear a PII/compliance review."
        )
    _LOG.info("PII/compliance review acknowledged by %s: %s", approved_by, reason)
    return {"approved_by": approved_by, "reason": reason}


def _carry_proven_width_narrowings(
    mappings: list[dict[str, Any]], preflight: dict[str, Any]
) -> list[dict[str, Any]]:
    """Stage Validate's population-proven width narrowings onto the run's mappings.

    Validate proved every source value fits the bounded destination carrier
    (``proof_bundle.accepted_width_narrowings``) and graded the pair lossless.
    Execute checks the staged mappings before it re-runs Validate, so a stale
    Map "lossy / review" stamp on that pair failed a run Validate had cleared
    (run 2 into the key column DataFlow sized on run 1). Only exactly the
    proven pairs are touched; Execute's Validate re-proves them on the rows it
    actually reads.
    """
    accepted = ((preflight or {}).get("proof_bundle") or {}).get(
        "accepted_width_narrowings"
    ) or {}
    if not accepted or not (preflight or {}).get("passed"):
        return mappings
    proven = {str(k).casefold() for k in accepted}
    out: list[dict[str, Any]] = []
    for m in mappings or []:
        if isinstance(m, dict) and (
            f"{m.get('source') or ''}→{m.get('target') or ''}".casefold() in proven
        ):
            m = dict(m)
            if str(m.get("fidelity") or "").lower() == "lossy_cast":
                m["fidelity"] = None
            m["type_narrowing"] = False
            if str(m.get("review_kind") or "").lower() == "lossy":
                m["requires_review"] = False
            m["width_narrowing_proven"] = True
        out.append(m)
    return out


def _ddl_acknowledgement(raw: dict[str, Any] | None) -> dict[str, str] | None:
    """Validate the operator's approval of disclosed destination DDL (D101)."""
    if not raw:
        return None
    if not isinstance(raw, dict):
        raise ValueError("ddl_acknowledgement must be an object with approved_by and reason.")
    approved_by = str(raw.get("approved_by") or "").strip()
    reason = str(raw.get("reason") or "").strip()
    if not approved_by or not reason:
        raise ValueError(
            "ddl_acknowledgement needs approved_by and reason — an unsigned "
            "approval cannot clear disclosed destination DDL."
        )
    _LOG.info("Destination DDL approved by %s: %s", approved_by, reason)
    return {"approved_by": approved_by, "reason": reason}


def _is_execute_cleared(preflight: dict[str, Any]) -> bool:
    """Same bar as Studio Execute — passed + approve; never local / review-grade."""
    run_id = str(preflight.get("run_id") or "")
    if run_id.startswith("pf_local_"):
        return False
    # Defense-in-depth (QA T04/T12): a severity=block blocker must override any
    # stale approve verdict instead of letting safe_to_start stay true beside it.
    # Root-cause blockers are block-severity by construction even when the
    # severity field is only in root_causes[].
    blocking_root_ids = {
        str(r.get("root_id") or "")
        for r in preflight.get("root_causes") or []
        if isinstance(r, dict) and str(r.get("severity") or "").lower() == "block"
    }
    for blocker in preflight.get("blockers") or []:
        if not isinstance(blocker, dict):
            continue
        sev = str(
            blocker.get("severity")
            or (blocker.get("details") or {}).get("severity")
            or ""
        ).lower()
        if sev == "block":
            return False
        if blocking_root_ids and str(blocker.get("id") or "") in blocking_root_ids:
            return False
    return bool(preflight.get("passed") and _transfer_decision(preflight) == "approve")


_RISKY_FIDELITY = frozenset({"lossy_cast", "cast", "mutate"})


def _risky_conversions(conversions: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Cast / mutate / lossy_cast — never call these round-trip-safe."""
    return [
        c for c in conversions
        if str(c.get("fidelity") or "").strip().lower() in _RISKY_FIDELITY
    ]


def _stored_as_text(mappings: list[dict[str, Any]], dest_db: str) -> list[dict[str, Any]]:
    """Typed columns a schemaless destination can only hold as exact text.

    Redis keeps each row as one JSON document: DECIMAL / DATE / TIMESTAMP have
    no JSON type, so the destination type map stores them as exact text. The
    value round-trips, but readers get a string — Confirm names it instead of
    passing it silently as "preserve".
    """
    from services.decision_kernel import InventContext, invent_dest_type, normalize_logical_type
    from services.dest_schema_authority import destination_schema_is_sampled

    if not dest_db or not destination_schema_is_sampled(dest_db):
        return []
    text = {"string", "text", "unknown", ""}
    # A JSON document carries these natively; the VARCHAR stamp of a schemaless
    # destination is not a choice to store them as text (D290: id/qty are
    # stored as JSON integers, the plan must not say "text").
    json_native = {"integer", "boolean", "float"}
    out: list[dict[str, Any]] = []
    for m in mappings:
        src_type = str(m.get("source_type") or m.get("inferred_type") or "")
        logical = normalize_logical_type(src_type) if src_type else ""
        if logical in text or logical in json_native:
            continue
        carrier = invent_dest_type(src_type, dest_db=dest_db, context=InventContext.CREATE_NEW)
        if normalize_logical_type(str(carrier or "")) not in text:
            continue
        column = str(m.get("target") or m.get("target_column") or m.get("source") or "")
        out.append({
            "column": column,
            "source_type": src_type,
            "note": (
                f"{dest_db} has no {logical} type: {column} is stored as exact "
                "JSON text, so readers get a string, not a typed value."
            ),
        })
    return out


def _dest_table_exists_tri_state(dst_info: dict[str, Any]) -> bool | None:
    """True / False / None — never invent create-new from failed introspect.

    None = schema pending / incomplete (Studio schema_pending / schema_incomplete).
    False = proven missing (error names the table as absent).
    True = columns loaded from an existing table.
    """
    if dst_info.get("columns"):
        return True
    measured = dst_info.get("table_exists")
    if isinstance(measured, bool):
        # The catalog was asked directly. Prefer that over the error-text guess
        # below, which no engine promises to phrase any particular way.
        return measured
    if dst_info.get("ok"):
        # Connected but zero columns — incomplete metadata, not create-new.
        return None
    err = str(dst_info.get("error") or "").lower()
    if any(
        tok in err
        for tok in (
            "not found",
            "does not exist",
            "doesn't exist",
            "unknown relation",
            "unknown table",
            "no such table",
            "invalid object name",
        )
    ):
        return False
    return None


def _type_conversions(mappings: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Every column whose carrier changes, with the fidelity verdict attached."""
    out: list[dict[str, Any]] = []
    for m in mappings:
        src_type = str(m.get("source_type") or m.get("inferred_type") or "").upper()
        dst_type = str(m.get("target_type") or m.get("destination_type") or "").upper()
        transform = str(m.get("transform") or "")
        fidelity = str(m.get("fidelity") or m.get("risk") or "")
        # Create-new domain risks are fidelity risks even when fidelity stamp is empty.
        if not fidelity and m.get("create_new_risks"):
            fidelity = "cast"
        if not src_type and not dst_type:
            continue
        if (
            src_type == dst_type
            and not transform
            and not m.get("create_new_risks")
            and str(fidelity).strip().lower() not in _RISKY_FIDELITY
        ):
            continue
        out.append({
            "source_column": m.get("source_column") or m.get("source"),
            "target_column": m.get("target_column") or m.get("target"),
            "from_type": src_type,
            "to_type": dst_type,
            "transform": transform,
            "fidelity": fidelity,
            "confidence": m.get("confidence"),
        })
    return out


def _uncleared_coercion_blocks(mapping: dict[str, Any]) -> bool:
    from services.type_coercion_validator import coercion_blocks_transfer

    return coercion_blocks_transfer(list(mapping.get("coercion_issues") or []))


def _apply_final_coercion_blockers(
    preflight: dict[str, Any],
    mapping: dict[str, Any],
    *,
    dest_kind: str,
    validation_mode: str,
) -> dict[str, Any]:
    """Keep the plan verdict consistent with final blocking coercions."""
    issues = [
        issue for issue in mapping.get("coercion_issues") or []
        if isinstance(issue, dict) and issue.get("severity") == "block"
    ]
    if not issues:
        return preflight
    from services.preflight_population import _append_block_gate
    from services.preflight_verdict_caps import _block_decision_on_hard_gate

    messages = [str(issue.get("message") or "Blocking type coercion") for issue in issues]
    _append_block_gate(
        preflight,
        "g_final_coercion",
        "Blocking type coercions: " + "; ".join(messages),
        {"severity": "block", "coercion_issues": issues},
        dest_kind=dest_kind,
        validation_mode=validation_mode,
    )
    _block_decision_on_hard_gate(preflight)
    bundle = dict(preflight.get("proof_bundle") or {})
    decision = dict(bundle.get("transfer_decision") or {})
    if str(decision.get("decision") or "").lower() != "block":
        bundle["transfer_decision"] = {
            **decision,
            "decision": "block",
            "blockers": list(dict.fromkeys([*(decision.get("blockers") or []), *messages])),
            "reason": "Blocking issues detected: " + "; ".join(messages[:3]),
        }
        bundle["passed"] = False
        preflight["proof_bundle"] = bundle
    return preflight


# risk_acceptance.on_cast_failure → signed contract quarantine_policy.
_ON_CAST_FAILURE_POLICIES = {
    "quarantine": "holdout_rejected_rows",
    "null": "coerce_null",
}


def _regrade_signed_coercions(
    mapping: dict[str, Any],
    mappings: list[dict[str, Any]],
    *,
    dest_db_type: str = "",
    dest_exists: bool | None = None,
    source_db_type: str = "",
    dest_config: dict[str, Any] | None = None,
    oracle_pin: tuple[bool, str] | None = None,
    samples: dict[str, list] | None = None,
    validation_mode: str = "strict",
    schema_policy: str = "manual_review",
) -> dict[str, Any]:
    """Grade coercion issues on the mapping set this plan will execute (D234).

    The pipeline graded the columns before the plan applied column
    transforms, the declared source zone and the contracts it signs, so a
    stale ``severity="block"`` sat beside a preflight that judged the final
    mappings and passed (``ts TIMESTAMPTZ -> DATE`` lossy/block next to the
    identical ``tstz`` graded preserve). Re-grading the final set with the same
    validator makes the plan's coercions and its preflight read one input.
    """
    from contextlib import nullcontext

    from services.oracle_session_scope import oracle_destination_scope
    from services.source_engine_scope import bind_source_engine
    from services.type_coercion_validator import (
        regrade_coercion_issues_for_contracts,
        validate_mapping_coercions,
    )

    final = [m for m in mappings if isinstance(m, dict)]
    if final:
        source_scope = bind_source_engine(source_db_type) if source_db_type else nullcontext()
        with source_scope, oracle_destination_scope(dest_db_type, dest_config, probed=oracle_pin):
            regraded = validate_mapping_coercions(
                final,
                source_types={str(m.get("source") or ""): str(m.get("source_type") or "") for m in final},
                target_types={str(m.get("target") or ""): str(m.get("target_type") or "") for m in final},
                schema_policy=schema_policy,
                validation_mode=validation_mode,
                dest_db_type=dest_db_type,
                dest_table_exists=dest_exists,
                samples_by_source=samples,
            )
    else:
        regraded = list(mapping.get("coercion_issues") or [])
    issues = regrade_coercion_issues_for_contracts(regraded, mappings)
    still_blocking = {str(i.get("message") or "") for i in issues if i.get("severity") == "block"}
    cleared = {
        str(i.get("message") or "")
        for i in (mapping.get("coercion_issues") or [])
        if i.get("severity") == "block"
    } - still_blocking
    return {
        **mapping,
        "coercion_issues": issues,
        "quality_issues": [
            q for q in (mapping.get("quality_issues") or []) if str(q) not in cleared
        ],
    }


def _sign_required_risk_contracts(
    mappings: list[dict[str, Any]],
    acceptance: dict[str, Any],
    *,
    table: str,
    force_columns: set[str] | None = None,
    destination: dict[str, str] | None = None,
) -> list[dict[str, Any]]:
    """Sign a continue-policy contract only on mappings a gate already requires.

    ``destination`` (connector, schema, table) binds the Oracle '' approvals and
    Check-now requests when the acceptance does not carry the gate's own.

    Omitted acceptance signs nothing. A partial acceptance is refused: the
    operator named the action and left out who approved it or why. Safe
    mappings are never given a contract they do not need.
    """
    if not isinstance(acceptance, dict) or not acceptance:
        return list(mappings or [])
    from services import oracle_empty_not_null as _oe

    if str(acceptance.get("option") or "").strip() == _oe.OPTION:
        # "Create <col> as NULL-able; empty strings land as NULL" (Oracle).
        return _oe.sign_empty_as_null(list(mappings or []), acceptance, table=table, destination=destination)
    if str(acceptance.get("option") or "").strip() == _oe.CHECK_OPTION:
        # "Check this column now": a longer, asked-for scan (not a risk).
        return _oe.stamp_check_now(list(mappings or []), acceptance, table=table, destination=destination)
    from preflight.risk_contract import (
        mapping_is_structural_review,
        mapping_requires_risk_contract,
    )
    from services.decision_kernel import is_lossy_coercion
    from services.type_coercion import is_precision_collapse_coercion
    from services.migration_risk_contract import (
        CONTINUE_POLICIES,
        create_migration_risk_contract,
    )

    approved_by = str(acceptance.get("approved_by") or "").strip()
    reason = str(acceptance.get("reason") or "").strip()
    policy = str(acceptance.get("execution_policy") or "").strip().upper()
    if policy == "CAST_FAIL_QUARANTINE":
        policy = "CAST_AND_CONTINUE"
    if not approved_by or not reason or not policy:
        raise ValueError(
            "risk_acceptance needs approved_by, reason, and execution_policy. "
            "Nothing was signed."
        )
    if policy not in CONTINUE_POLICIES:
        raise ValueError(
            f"execution_policy {policy} does not clear a gate. "
            "Use QUARANTINE_ROW, CAST_AND_CONTINUE, TRANSFORM_AND_CONTINUE, "
            "SKIP_ROW, or STOP_COLUMN."
        )
    # QA MX3-14: without this the NULL variant of CAST_AND_CONTINUE was
    # unreachable and the policy behaved exactly like QUARANTINE_ROW.
    on_cast_failure = str(acceptance.get("on_cast_failure") or "").strip().lower()
    if on_cast_failure and on_cast_failure not in _ON_CAST_FAILURE_POLICIES:
        raise ValueError(
            f"on_cast_failure {on_cast_failure!r} is not supported. Use "
            "'quarantine' (hold the row out) or 'null' (write NULL). Nothing was signed."
        )
    if on_cast_failure and policy not in {"CAST_AND_CONTINUE", "TRANSFORM_AND_CONTINUE"}:
        raise ValueError(
            f"on_cast_failure applies only to CAST_AND_CONTINUE / "
            f"TRANSFORM_AND_CONTINUE, not {policy}. Nothing was signed."
        )
    quarantine_policy = _ON_CAST_FAILURE_POLICIES[on_cast_failure or "quarantine"]
    named = {
        str(c).strip()
        for c in (acceptance.get("columns") or [])
        if str(c or "").strip()
    }
    forced = {str(c).strip() for c in (force_columns or set()) if str(c).strip()}
    out: list[dict[str, Any]] = []
    signed = 0
    for raw in mappings or []:
        row = dict(raw)
        source = str(row.get("source") or "")
        target = str(row.get("target") or "")
        in_force = bool(forced) and (source in forced or target in forced)
        if named and source not in named and target not in named and not in_force:
            out.append(row)
            continue
        src_t = str(row.get("source_type") or row.get("sourceType") or "")
        tgt_t = str(row.get("target_type") or row.get("targetType") or "")
        fidelity = str(row.get("fidelity") or "").strip().lower()
        needs = mapping_requires_risk_contract(row) or mapping_is_structural_review(row)
        needs = needs or fidelity in {"lossy_cast", "cast", "mutate", "narrow", "lossy"}
        needs = needs or in_force
        if src_t and tgt_t:
            needs = needs or bool(is_lossy_coercion(src_t, tgt_t))
            needs = needs or bool(is_precision_collapse_coercion(src_t, tgt_t))
        already = row.get("risk_contract") or row.get("riskContract")
        if already and not in_force:
            out.append(row)
            continue
        if already and in_force:
            from services.migration_risk_contract import mapping_has_clearing_risk_contract

            if mapping_has_clearing_risk_contract(row):
                out.append(row)
                continue
        if not needs:
            out.append(row)
            continue
        contract = create_migration_risk_contract(
            column=source or target,
            source_type=src_t,
            destination_type=tgt_t,
            approved_by=approved_by,
            reason=reason,
            execution_policy=policy,
            target=target or source,
            table=table,
            fidelity=str(row.get("fidelity") or ""),
            transform=row.get("transform"),
            quarantine_policy=quarantine_policy,
            expected_nulls=quarantine_policy == "coerce_null",
        )
        row["risk_contract"] = contract.to_dict()
        signed += 1
        out.append(row)
    if named and signed == 0 and forced:
        raise ValueError(
            "risk_acceptance named columns that do not require a Migration Risk Contract. "
            "Nothing was signed."
        )
    return out


def _apply_column_transforms(
    mappings: list[dict[str, Any]],
    column_transforms: dict[str, Any] | None,
) -> tuple[list[dict[str, Any]], str]:
    """Stamp operator transforms onto the mapping the writer will run.

    Returns ``(mappings, refusal)`` — refusal is ``""`` when every key matched
    a mapped column and every spec resolved to a transform the engine applies.
    An unmatched key or an unknown/ambiguous spec is refused at staging
    (D9): a typo like ``{"emial": "hash_pii"}`` must never ship raw PII while
    the plan reads safe_to_start.
    """
    if not isinstance(column_transforms, dict) or not column_transforms:
        return list(mappings or []), ""
    from services.transform_engine import (
        KNOWN_TRANSFORMS,
        normalize_engine_transform,
    )

    named = {
        str(row.get(k) or "").strip()
        for row in (mappings or [])
        for k in ("source", "target")
        if str(row.get(k) or "").strip()
    }
    named_lower = {n.lower() for n in named}
    for key, spec in column_transforms.items():
        key_s = str(key or "").strip()
        if key_s.lower() not in named_lower:
            return [], (
                f"column_transforms key {key_s!r} matches no source/target "
                f"column (mapped: {', '.join(sorted(named)[:20])}). The "
                "transform would be silently ignored — fix the key or drop it."
            )
        spec_s = str(spec or "").strip()
        if normalize_engine_transform(spec_s) is None:
            return [], (
                f"column_transforms[{key_s!r}] = {spec_s!r} is not a transform "
                f"the engine applies. Use one of: "
                f"{', '.join(sorted(KNOWN_TRANSFORMS))} or "
                "replace:/concat:/default:/assume_timezone:. The transform "
                "would be silently ignored."
            )
    # Case-insensitive key lookup so a validated key actually stamps — an
    # exact-case get() would validate and then still silently skip.
    spec_by_lower = {str(k or "").strip().lower(): v for k, v in column_transforms.items()}
    out: list[dict[str, Any]] = []
    for raw in mappings or []:
        row = dict(raw)
        source = str(row.get("source") or "")
        target = str(row.get("target") or "")
        spec = spec_by_lower.get(source.lower())
        if spec is None:
            spec = spec_by_lower.get(target.lower())
        if spec is not None and str(spec).strip():
            row["transform"] = str(spec).strip()
            row["transform_override"] = True
        out.append(row)
    return out, ""


def _recipe_hash(payload: dict[str, Any]) -> str:
    from services.shape_models import ShapeRecipe

    return ShapeRecipe.parse(payload).recipe_hash


def _apply_compiled_shape(
    recipe: dict[str, Any],
    src_names: list[str],
    src_rows: list[dict[str, Any]],
    sample_rows: list[dict[str, Any]],
    source_format: str,
) -> str | tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, list[str]]]:
    """Shape the sample Map and the gates see, or the refusal text.

    Map decides each carrier from the values the writer will receive. The
    confirmed preview and the execute recipe are this same image.
    """
    from services.shape_apply import is_typed_value_source
    from services.shape_preflight import ShapePreflightRefused, shaped_preflight_image

    try:
        image = shaped_preflight_image(
            recipe,
            columns=src_names,
            column_types={r["name"]: r["inferred_type"] for r in src_rows},
            sample_rows=sample_rows,
            typed_values=is_typed_value_source(source_format),
        )
    except ShapePreflightRefused as exc:
        return str(exc)
    shaped_rows = list(image.sample_rows or [])
    samples = _column_samples(shaped_rows, src_names)
    touched = set(image.retyped_columns) | {
        str(st.get("column") or "") for st in (recipe.get("steps") or [])
    }
    rows = [
        {
            **r,
            "inferred_type": image.column_types.get(r["name"], r["inferred_type"]),
            "samples": (samples.get(r["name"]) or []) if r["name"] in touched else r["samples"],
        }
        for r in src_rows
    ]
    return rows, shaped_rows, samples


def _shape_plan_image(
    pipelines: dict[str, list[str]],
    src_names: list[str],
    src_rows: list[dict[str, Any]],
    sample_rows: list[dict[str, Any]],
    source_format: str,
) -> str | tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]], dict[str, list[str]]]:
    """Compile pipelines and shape the image Map and the gates see, or refuse.

    Map decides each carrier from the values the writer will receive, so a
    ``trim, decimal`` column is planned as DECIMAL, not as the source's text.
    Same image function, same value model as Studio Validate and Execute.
    """
    from services.column_transform_chain import compile_column_chains

    recipe, refusal = compile_column_chains(pipelines, src_names)
    if refusal:
        return refusal
    applied = _apply_compiled_shape(
        recipe, src_names, src_rows, sample_rows, source_format
    )
    if isinstance(applied, str):
        return applied
    rows, shaped_rows, samples = applied
    return recipe, rows, shaped_rows, samples


def _fidelity_columns_from_preflight(preflight: dict[str, Any], mappings: list[dict[str, Any]]) -> set[str]:
    """Columns a blocked preflight is still talking about."""
    blob_parts: list[str] = []
    for bucket in ("blockers", "gates"):
        for item in preflight.get(bucket) or []:
            if not isinstance(item, dict):
                continue
            blob_parts.append(str(item.get("message") or ""))
            details = item.get("details") or {}
            if isinstance(details, dict):
                for issue in details.get("issues") or []:
                    blob_parts.append(str(issue))
    blob = " \n ".join(blob_parts)
    found: set[str] = set()
    for row in mappings or []:
        for key in ("source", "target"):
            name = str(row.get(key) or "")
            if name and name in blob:
                found.add(name)
    return found


def _plan_source_types_authoritative(
    src_conn: dict, src_info: dict, callable_plan: dict | None
) -> bool:
    """Whether Map may treat the peeked source types as declared DDL.

    The same decision REST makes (``data_profiler.source_types_are_authoritative_for``):
    a table by its catalog, a query by whether its driver types the result,
    a procedure only when its result schema was declared.
    """
    from services.data_profiler import source_types_are_authoritative_for

    kind = str(src_conn.get("kind") or "database")
    fmt = str(
        src_info.get("db_type")
        or src_conn.get("type")
        or src_conn.get("db_type")
        or ""
    )
    source = None
    if callable_plan:
        mode = str(callable_plan.get("mode") or "procedure")
        source = {"extra": {
            "source_read_mode": mode,
            "source_query": callable_plan.get("text") if mode == "query" else "",
            "procedure_call": callable_plan.get("text") if mode == "procedure" else "",
            "procedure_result_schema": (src_conn.get("extra") or {}).get("procedure_result_schema")
            or callable_plan.get("procedure_result_schema") or {},
        }}
    return source_types_are_authoritative_for(kind, fmt, source)


def _engine_format(info: dict[str, Any]) -> str:
    """The engine name Execute will run this endpoint as.

    Execute's Map and gates read ``request.<endpoint>.format``: the connector's
    own type (``duckdb``). The introspection driver can be the shared SQL
    driver (``generic_sql``), and planning under that name graded a different
    engine: a PostgreSQL TIMESTAMP onto DuckDB's zone-naive TIMESTAMP read as a
    generic-SQL instant collapse (D202). Same name, same decision.
    """
    endpoint = info.get("endpoint")
    fmt = str(getattr(endpoint, "format", "") or "").strip().lower()
    return fmt or str(info.get("db_type") or "")


def _dest_probe_target(dst_conn: dict[str, Any], dest_db_type: str, dst_table: str) -> dict[str, Any]:
    """Where Validate probes: the plan's destination schema *and* database.

    ``dst_conn`` carries a schedule's own dest_schema / dest_database
    (:func:`_with_dest_location`); probing the connector's default database
    checked a different table than the runs write (review 2, item 6).
    """
    return {
        "connector_id": str(dst_conn.get("id") or ""),
        "dest_type": dest_db_type,
        "dest_table": dst_table,
        "dest_collection": dst_table,
        "dest_schema": str(dst_conn.get("schema") or ""),
        "dest_database": str(dst_conn.get("database") or ""),
    }


def _with_dest_location(conn: dict[str, Any], schema: str, database: str) -> dict[str, Any]:
    """``conn`` aimed at an explicit destination schema / database (empty = its own)."""
    from services.dialect_profiles import schema_from_cfg

    out = dict(conn)
    if str(schema or "").strip():
        kind = str(conn.get("type") or conn.get("format") or "")
        folded = schema_from_cfg(kind, None, schema=str(schema).strip())
        if folded:
            out["schema"] = folded
    if str(database or "").strip():
        out["database"] = str(database).strip()
    return out


def _share_catalog_reads(fn):
    """Run a read-only planning tool with one catalog read per object (D145)
    and one Snowflake login per endpoint (D187)."""
    import functools

    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        from connectors.snowflake_conn import snowflake_plan_scope
        from services.introspect_memo import introspect_memo_scope

        # One Snowflake login per endpoint for the whole plan (D187).
        with introspect_memo_scope(), snowflake_plan_scope():
            return fn(*args, **kwargs)

    return wrapper


def _remember_plan_dedupe(**kwargs: Any) -> None:
    """Save the plan's keep-last key. A store error must not fail the plan."""
    try:
        from services.planned_dedupe import remember_planned_dedupe

        remember_planned_dedupe(**kwargs)
    except OSError as exc:
        logging.getLogger(__name__).warning("planned dedupe was not saved: %s", exc)


@_share_catalog_reads
def plan_transfer(
    source_connector_id: str = "",
    source_connector_name: str = "",
    source_table: str = "",
    dest_connector_id: str = "",
    dest_connector_name: str = "",
    dest_table: str = "",
    sync_mode: str = "",
    schema_policy: str = "manual_review",
    validation_mode: str = "balanced",
    write_via_staging: bool = False,
    source_timezone: str = "",
    source_read_mode: str = "",
    procedure_call: str = "",
    source_query: str = "",
    procedure_params: Any = None,
    contract_id: str = "",
    require_signed_contract: Any = None,
    source_filter: dict[str, Any] | None = None,
    upsert_key: str = "",
    primary_key: str = "",
    dedupe_key: str = "",
    dedupe_key_equality: str = "",
    transform_recipe_id: str = "",
    transform_recipe_version: int = 0,
    transform_recipe_version_mode: str = "pin",
    transform_recipe_params: dict[str, Any] | None = None,
    cursor_column: str = "",
    cursor_semantics: str = "",
    cursor_lookback_days: int = 0,
    rule_questions: list[str] | None = None,
    applied_rules: list[str] | None = None,
    cadence: str = "",
    all_tables: bool = False,
    risk_acceptance: dict[str, Any] | None = None,
    pii_acknowledgement: dict[str, Any] | None = None,
    column_transforms: dict[str, Any] | None = None,
    schema_drift_acknowledged: bool = False,
    shared_destination_acknowledged: bool = False,
    ddl_acknowledgement: dict[str, Any] | None = None,
    vector_layout: str = "",
    delete_mode: str = "",
    foreign_keys: str = "",
    fk_risk_acknowledged: bool = False,
    dest_schema: str = "",
    dest_database: str = "",
):
    """Plan a real transfer: live schemas, real mapping, real preflight gates.

    ``source_timezone`` answers the one question the tool cannot answer itself:
    a zoneless source column has no instant, so landing it on a carrier that
    stores instants has to pick a zone. Guessing UTC is how a business day moves
    for anyone whose data was not UTC, so the plan is blocked until the operator
    says which zone the source meant.
    """
    tool = "plan_transfer"
    upsert_key = _column_arg(upsert_key or primary_key)
    cursor_column = _column_arg(cursor_column)
    cursor_semantics = str(cursor_semantics or "").strip()
    src_table = (source_table or "").strip()
    unapplied = [str(q) for q in (rule_questions or []) if str(q or "").strip()]
    if unapplied:
        return _tool_result(tool, success=False, error=_unapplied_rules_error(unapplied))
    from src.transfer.stream_foreign_keys import fk_route_policy

    try:
        fk_policy = fk_route_policy({"extra": {"foreign_keys_mode": foreign_keys}})
    except ValueError as exc:
        return _tool_result(tool, success=False, error=str(exc))
    if all_tables and not src_table:
        return _tool_result(
            tool,
            success=False,
            error=(
                "I move one table per run, so “all tables” needs a list I can prove — "
                "ask me to “list tables on <source>” and name the ones to move, or use "
                "Transfer Studio for a multi-table migration."
            ),
        )
    from services.procedure_source import ProcedureSourceError

    try:
        callable_plan = resolve_callable_plan_source(
            source_table=src_table,
            source_read_mode=source_read_mode,
            procedure_call=procedure_call,
            source_query=source_query,
            procedure_params=procedure_params,
        )
    except ProcedureSourceError as exc:
        return _tool_result(tool, success=False, error=str(exc))
    if not src_table and not callable_plan:
        from .example_phrases import example_connector_name, example_dest_connector_name

        src_ex = example_connector_name()
        dst_ex = example_dest_connector_name(source_hint=src_ex)
        return _tool_result(
            tool,
            success=False,
            error=(
                "Which table should I move? Example: "
                f'"plan a transfer of orders from {src_ex} to {dst_ex}".'
            ),
        )
    dst_table = (dest_table or (callable_plan["stream_name"] if callable_plan else src_table)).strip()

    # An omitted mode plus a key means "dedupe this". A mode the operator
    # actually named must stay that mode — a primary key on overwrite is an
    # identity, not permission to switch the run to incremental upsert.
    # T06: an *explicitly named* mode that resolves to nothing is refused, not
    # coerced — silently staging full_refresh_append duplicates rows on re-run.
    requested_sync_mode = bool((sync_mode or "").strip())
    try:
        mode = normalize_sync_mode(sync_mode, strict=requested_sync_mode)
    except ValueError as exc:
        return _tool_result(tool, success=False, error=str(exc))
    if mode == "upsert" and cursor_column:
        # D208: a named watermark is the operator asking for an incremental
        # upsert; the plan says so (sync_mode_alias_note) instead of carrying
        # a cursor the full-source upsert would ignore.
        mode = "incremental_upsert"
    if callable_plan:
        from services.procedure_source import assert_callable_sync_allowed

        try:
            assert_callable_sync_allowed(
                mode,
                {
                    "source_read_mode": callable_plan["mode"],
                    "procedure_call": callable_plan["text"]
                    if callable_plan["mode"] == "procedure"
                    else "",
                    "source_query": callable_plan["text"]
                    if callable_plan["mode"] == "query"
                    else "",
                },
            )
        except ProcedureSourceError as exc:
            return _tool_result(tool, success=False, error=str(exc))
        src_table = callable_plan["stream_name"]

    try:
        src_conn, err = _safe_connector(source_connector_id, source_connector_name, tool)
        if err:
            return err
        dst_conn, err = _safe_connector(dest_connector_id, dest_connector_name, tool)
        if err:
            return err
        # A schedule's own destination namespace (QA review Q5): plan where its
        # runs write, folded as schedule_runner._apply_schedule_dest_location does.
        dst_conn = _with_dest_location(dst_conn, dest_schema, dest_database)
    except AmbiguousConnectorError as exc:
        return _tool_result(tool, success=False, error=exc.message)

    from src.transfer.connector_capabilities import (
        destination_only_source_refusal,
        destination_refusal,
    )

    # D139: a source-only connector is not a destination; say so before any gate.
    # D276: nor a local-disk destination on the hosted cloud (SQLite, a DuckDB file,
    # a local Iceberg warehouse/catalog): judged on the saved connector's fields.
    not_a_destination = destination_refusal(
        str(dst_conn.get("type") or dst_conn.get("format") or ""),
        str(dst_conn.get("connection_string") or ""),
        cfg=dst_conn,
    )
    if not_a_destination:
        return _tool_result(tool, success=False, error=not_a_destination)
    # D273: nor is a destination-only connector a source.
    not_a_source = destination_only_source_refusal(
        str(src_conn.get("type") or src_conn.get("format") or "")
    )
    if not_a_source:
        return _tool_result(tool, success=False, error=not_a_source)
    # D345: a Planned connector whose driver is not installed here cannot be
    # planned or run; say so before the gates blame the destination or DDL.
    # D47: nor a Certified connector whose driver package this host lacks
    # (Execute refuses it through endpoint_allowed_for_role; plan asks first).
    from src.transfer.connector_capabilities import (
        driver_environment_gap,
        planned_driver_message,
    )

    for conn in (dst_conn, src_conn):
        kind = str(conn.get("type") or conn.get("format") or "")
        if not_installed := planned_driver_message(kind) or driver_environment_gap(kind):
            return _tool_result(tool, success=False, error=not_installed)

    from connectors.sql_identifiers import unsafe_destination_identifier_reason

    ident_err = unsafe_destination_identifier_reason(
        str(dst_conn.get("type") or dst_conn.get("format") or ""),
        dst_table,
    )
    if ident_err:
        return _tool_result(tool, success=False, error=ident_err)

    if (
        not callable_plan
        and str(src_conn.get("id")) == str(dst_conn.get("id"))
        and src_table == dst_table
    ):
        return _tool_result(
            tool,
            success=False,
            error="Source and destination are the same table — nothing to move.",
        )

    # D104: one destination table, one writer. An enabled schedule already
    # targeting this table is a conflict to surface at creation — discovered
    # at run time it only shows as a key collision with misleading guidance.
    if not shared_destination_acknowledged:
        try:
            from services.schedule_store import (
                conflicting_dest_writers,
                describe_dest_conflicts,
            )

            _writers = conflicting_dest_writers(
                str(dst_conn.get("id") or ""), dst_table
            )
        except Exception:  # noqa: BLE001 — a store outage must not block plans
            _writers = []
        if _writers:
            # QA Snowflake D12: name what the caller can open; count the rest.
            listed = describe_dest_conflicts(_writers)
            return _tool_result(
                tool,
                success=False,
                error=(
                    f"{len(_writers)} enabled pipeline(s) already write "
                    f"“{dst_table}” on this destination: {listed}. Two writers "
                    "on one table collide at run time — pause or remove the "
                    "other pipeline, or pass "
                    "shared_destination_acknowledged=true to confirm you "
                    "accept the shared destination."
                ),
            )

    def _read_destination() -> dict[str, Any]:
        try:
            info = dict(_introspect(dst_conn, dst_table, purpose="destination"))
        except Exception as exc:
            _LOG.warning("plan_transfer dest introspect failed: %s", exc, exc_info=True)
            return {"ok": False, "error": str(exc), "columns": [], "db_type": "", "cfg": {}}
        # Map grades an Oracle zone pair on the destination session. Reading it
        # here keeps a destination login out of the Map step (D444).
        from services.oracle_session_scope import probe_destination_pin

        info["oracle_pin"] = probe_destination_pin(_engine_format(info), info.get("config") or None)
        return info

    def _read_source() -> tuple[dict[str, Any], list[dict[str, Any]]]:
        info = _introspect(src_conn, src_table, purpose="source", execute_shape=True)
        if not info["ok"] or not info["columns"]:
            return info, []
        note_step(f"sampling source table {src_table}", src_conn, role="source")
        return info, _sample_rows(src_conn, src_table)

    # The destination and the source are independent reads: they overlap, so
    # the plan costs the slower of the two instead of their sum (D187).
    if callable_plan:
        note_step(f"reading destination table {dst_table}", dst_conn, role="destination")
        dst_info = _read_destination()
    else:
        src_read, dst_read = parallel_steps(
            [
                Step(f"reading source table {src_table}", _read_source, src_conn, "source"),
                Step(
                    f"reading destination table {dst_table}",
                    _read_destination,
                    dst_conn,
                    "destination",
                ),
            ]
        )
        if dst_read.timed_out:
            return _tool_result(
                tool,
                success=False,
                error=(
                    f"destination unreachable/slow: {describe_target(dst_conn) or dst_conn.get('name')} "
                    f"did not answer while reading {dst_table}; nothing was staged."
                ),
            )
        dst_info = dst_read.value

    dest_exists = _dest_table_exists_tri_state(dst_info)
    if dest_exists is False:
        # D431: "no such table" under a schema the server does not have is not
        # create-new; the run would fail ORA-01918. Name the schema instead.
        from services.dest_namespace import missing_destination_namespace, missing_namespace_refusal

        missing_ns = missing_destination_namespace(dst_info.get("config"))
        if missing_ns:
            return _tool_result(tool, success=False, error=missing_namespace_refusal(
                str(dst_conn.get("name") or describe_target(dst_conn) or "the destination"), missing_ns))
    # D209: a pgvector destination is a typed table or a vector-document
    # table. Decide which once; the Map, preflight, payload and job share it.
    from services.pgvector_layout import LAYOUT_DOCUMENT, plan_layout

    try:
        pgvector_layout = plan_layout(
            dst_conn, dst_info, dst_table, dest_exists, requested=vector_layout
        )
    except ValueError as exc:
        return _tool_result(tool, success=False, error=str(exc))

    if callable_plan:
        try:
            src_info = _peek_callable_source(src_conn, callable_plan)
        except Exception as exc:
            _LOG.warning("plan_transfer callable peek failed: %s", exc, exc_info=True)
            return _tool_result(
                tool,
                success=False,
                error=f"Could not execute the procedure extract: {exc}",
            )
        sample_rows = list(src_info.get("sample_rows") or [])
    else:
        if src_read.error is not None:
            exc = src_read.error
            _LOG.warning("plan_transfer source introspect failed: %s", exc, exc_info=exc)
            return _tool_result(tool, success=False, error=f"Could not read the source: {exc}")
        src_info, sample_rows = src_read.value
        if not src_info["ok"] or not src_info["columns"]:
            return _tool_result(
                tool,
                success=False,
                error=_source_read_error(
                    src_conn, src_table, str(src_info["error"] or ""),
                    types_unread=bool((src_info.get("raw") or {}).get("native_types_unavailable")),
                ),
            )
    if dest_exists is None and not dst_info.get("ok"):
        # D436: a destination that refused the sign-in is that finding, not an
        # unread schema with a mapping review on every column.
        from services.credential_finding import credential_finding

        finding = credential_finding(
            dst_info.get("error"),
            engine=str(dst_info.get("db_type") or dst_conn.get("type") or ""),
            auth_mode=str(dst_conn.get("auth_mode") or ""),
        )
        if finding:
            return _tool_result(
                tool,
                success=False,
                error=f"Destination connection {dst_conn.get('name') or dst_table}: {finding} Nothing was staged.",
            )

    src_names = [str(c.get("name")) for c in src_info["columns"] if c.get("name")]

    row_rules, rules_error = _ground_data_rules(
        source_filter=source_filter,
        upsert_key=upsert_key,
        dedupe_key=dedupe_key,
        source_columns=src_names,
        source_label=f"{src_conn.get('name')}.{src_table}",
        mode=mode,
        honor_requested_mode=requested_sync_mode,
    )
    if rules_error:
        return _tool_result(tool, success=False, error=rules_error)
    mode = row_rules["sync_mode"]
    from services.schema_fidelity import append_existing_key_disclosure

    # D395/R6/R8: append into a keyed table is allowed and disclosed, not refused.
    append_key_note = append_existing_key_disclosure(
        sync_mode=mode,
        table_exists=dest_exists is True,
        key_columns=[
            part.strip()
            for part in _source_primary_key(dst_info).split(",")
            if part.strip()
        ],
    )
    # A filter narrows what the run must move, so every gate that reasons about
    # "the rows about to be written" has to see the filtered sample.
    if row_rules["source_filter"]:
        from services.row_filter import apply_row_filter

        sample_rows = apply_row_filter(sample_rows, row_rules["source_filter"])

    samples = _column_samples(sample_rows, src_names)
    src_rows = _schema_rows(src_info["columns"], samples)
    # A list / chained value is a multi-step pipeline: it compiles to the
    # canonical shape recipe (one execution model with Studio Transform);
    # a single value stays a Map transform on the mapping.
    from services.column_transform_chain import split_column_transforms

    column_transforms, column_pipelines = split_column_transforms(column_transforms)
    zone_columns: set[str] = set()
    if source_timezone:
        from services.timezone_policy import (
            declare_zone_on_schema,
            stamp_zone_transform,
            validate_source_timezone,
        )

        source_timezone, zone_error = validate_source_timezone(source_timezone)
        if zone_error:
            return _tool_result(tool, success=False, error=zone_error)
        src_rows, zone_columns = declare_zone_on_schema(
            src_rows,
            source_timezone,
            source_db=str(src_info.get("db_type") or src_conn.get("type") or ""),
            source_kind=str(src_conn.get("kind") or "database"),
        )
        # The declaration is a fact about the source, so it travels with the
        # schema every gate reads — not just with the mapping.
        src_info["schema"] = {
            **(src_info.get("schema") or {}),
            **{r["name"]: r["inferred_type"] for r in src_rows if r["name"] in zone_columns},
        }
    if column_transforms:
        from services.timezone_policy import declare_transform_zones_on_schema

        zoned = declare_transform_zones_on_schema(src_rows, column_transforms)
        if zoned is not src_rows:
            src_rows = zoned
            src_info["schema"] = {
                **(src_info.get("schema") or {}),
                **{r["name"]: r["inferred_type"] for r in src_rows},
            }
    shape_recipe: dict[str, Any] = {}
    if column_pipelines:
        shaped = _shape_plan_image(
            column_pipelines, src_names, src_rows, sample_rows, _engine_format(src_info)
        )
        if isinstance(shaped, str):
            return _tool_result(tool, success=False, error=shaped)
        shape_recipe, src_rows, sample_rows, samples = shaped
        src_info["schema"] = {
            **(src_info.get("schema") or {}),
            **{r["name"]: r["inferred_type"] for r in src_rows},
        }
    library_recipe_id = str(transform_recipe_id or "").strip()
    library_recipe_version = 0
    library_recipe_hash = ""
    if library_recipe_id:
        # A saved recipe is the run. Compiling it here is what Confirm and
        # Execute both persist; an id with an empty shape_recipe shipped the
        # raw rows (D400). A recipe that cannot compile is refused before Confirm.
        if shape_recipe.get("steps"):
            return _tool_result(
                tool,
                success=False,
                error=(
                    f"Transform recipe {library_recipe_id} and column pipelines "
                    "are both set. Put every step in the library recipe, or "
                    "drop the recipe id, then stage the run again."
                ),
            )
        from services.transform_binding import resolve_recipe_binding

        recipe_mode = str(transform_recipe_version_mode or "pin").strip().lower() or "pin"
        try:
            bound = resolve_recipe_binding(
                library_recipe_id,
                version=(
                    (int(transform_recipe_version or 0) or None)
                    if recipe_mode == "pin"
                    else None
                ),
                params=transform_recipe_params if isinstance(transform_recipe_params, dict) else None,
                source_columns=src_names,
                workspace_id=str(src_conn.get("workspace_id") or "") or None,
            )
        except ValueError as exc:
            return _tool_result(tool, success=False, error=str(exc))
        applied = _apply_compiled_shape(
            bound.payload,
            src_names,
            src_rows,
            sample_rows,
            _engine_format(src_info),
        )
        if isinstance(applied, str):
            return _tool_result(tool, success=False, error=applied)
        src_rows, sample_rows, samples = applied
        shape_recipe = bound.payload
        library_recipe_version = bound.bound_version
        library_recipe_hash = bound.recipe_hash
        src_info["schema"] = {
            **(src_info.get("schema") or {}),
            **{r["name"]: r["inferred_type"] for r in src_rows},
        }
    from services.key_column_guard import with_key_flags

    # Rule 4: the mapper protects the destination's keys only if it sees them.
    dst_rows = with_key_flags(_schema_rows(dst_info.get("columns") or []), dst_info) or []
    # Document metadata keys are the source's own columns, not the physical
    # id/content/embedding/metadata columns of an existing document table.
    is_document = bool(pgvector_layout and pgvector_layout[0] == LAYOUT_DOCUMENT)
    map_dst_rows = [] if is_document else dst_rows
    map_dest_exists = False if is_document else dest_exists

    from services.mapping_pipeline import run_mapping_pipeline

    # Map is Datawrap's own work: it reads neither system. Left on the
    # sampling step, a slow Map was reported as the source (D189).
    # A table this run creates is typed from the source's declaration: a bare
    # ``numeric`` measured to DECIMAL(9,6) from today's rows created a column
    # the next run's larger values overflowed (D68). Same rule as Execute's
    # auto-map (source_schema_authority.declare_measured_decimals).
    map_src_rows = src_rows
    if map_dest_exists is not True:
        from services.source_schema_authority import (
            declare_measured_decimals,
            measured_decimal_columns,
        )

        declared = declare_measured_decimals(
            {r["name"]: r["inferred_type"] for r in src_rows},
            measured_decimal_columns((src_info.get("raw") or {}).get("columns")),
            _engine_format(dst_info),
        )
        map_src_rows = [{**r, "inferred_type": declared[r["name"]]} for r in src_rows]

    note_step(f"mapping the source columns onto {dst_table}")
    from services.oracle_session_scope import oracle_destination_scope

    # Map grades an Oracle zone pair on the destination session, as Validate
    # and Execute do: unbound, TIMESTAMPTZ into a new Oracle table read as
    # lossy at 0.70, under the Map floor Validate then enforced.
    with oracle_destination_scope(
        # A table this run creates reads back not-found; its connection is
        # still the session the run writes on. An unopened one stays unconfirmed.
        _engine_format(dst_info), dst_info.get("config") or None, probed=dst_info.get("oracle_pin"),
    ):
        mapping = run_mapping_pipeline(
            [r["name"] for r in src_rows],
            [r["name"] for r in map_dst_rows],
            source_schemas=map_src_rows,
            target_schemas=map_dst_rows,
            source_samples=samples,
            validation_mode=validation_mode,
            destination_db_type=_engine_format(dst_info),
            # The engine route maps under the source engine's identity
            # (``_auto_map``). Without it a BSON date read as a zoneless TIMESTAMP
            # and a PostgreSQL / Mongo VARCHAR as a code-page one, so the plan
            # demanded a risk contract for columns Execute stamps preserve (D147).
            source_db_type=_engine_format(src_info),
            schema_policy=schema_policy,
            sync_mode=mode,
            destination_table_exists=map_dest_exists,
            # Warehouse DDL is fact. Object stores, files, and procedure extracts
            # are a sample: marking them authoritative made the plan say TEXT
            # while the integrity check bound the profiled DECIMAL.
            source_types_authoritative=_plan_source_types_authoritative(
                src_conn, src_info, callable_plan
            ),
            use_llm=False,
        )
    mappings = list(mapping.get("mappings") or [])
    mappings, transform_refusal = _apply_column_transforms(mappings, column_transforms)
    if transform_refusal:
        return _tool_result(tool, success=False, error=transform_refusal)
    # D349: a redacted / omitted / masked / hashed document field protects the
    # columns the reader flattens out of it, and the plan names them.
    from services.flatten_protection import protect_planned_children

    flatten_protection = protect_planned_children(
        mappings,
        source_type=str(src_info.get("db_type") or src_conn.get("type") or ""),
        source_cfg=src_info.get("config"),
        sample_rows=sample_rows,
        introspected_lineage=(src_info.get("raw") or {}).get("flatten_lineage"),
        column_transforms=column_transforms,
        column_pipelines=column_pipelines,
    )
    if flatten_protection.refusal:
        return _tool_result(tool, success=False, error=flatten_protection.refusal)
    mappings = flatten_protection.mappings
    if zone_columns:
        mappings = stamp_zone_transform(mappings, source_timezone, zone_columns)

    contracts, identity_error = _identity_stream_contract(
        mode=mode,
        source_table=src_table,
        source_columns=src_names,
        mappings=mappings,
        operator_key=str(row_rules.get("upsert_key") or ""),
        catalog_key=_source_primary_key(src_info),
        cursor_column=cursor_column,
        cursor_semantics=cursor_semantics,
        cursor_lookback_days=cursor_lookback_days,
        source_type=str(src_info.get("db_type") or src_conn.get("type") or ""),
        dest_type=_engine_format(dst_info),
    )
    if identity_error:
        return _tool_result(tool, success=False, error=identity_error)
    from services.mirror_delete_notice import declare_contract_delete_mode

    contracts, delete_mode_error = declare_contract_delete_mode(contracts, mode, delete_mode)
    if delete_mode_error:
        return _tool_result(tool, success=False, error=delete_mode_error)
    row_rules["stream_contracts"] = contracts
    if contracts and not row_rules.get("upsert_key") and contracts[0].get("primary_key"):
        row_rules["upsert_key"] = _primary_key_csv(contracts[0].get("primary_key"))
    if contracts and contracts[0].get("cursor_field"):
        row_rules["cursor_column"] = str(contracts[0]["cursor_field"])
    if contracts and contracts[0].get("cursor_semantics"):
        row_rules["cursor_semantics"] = str(contracts[0]["cursor_semantics"])
    if contracts and contracts[0].get("cursor_inferred"):
        row_rules["cursor_inferred"] = True

    try:
        pii_ack = _pii_acknowledgement(pii_acknowledgement)
        ddl_ack = _ddl_acknowledgement(ddl_acknowledgement)
    except ValueError as exc:
        return _tool_result(tool, success=False, error=str(exc))

    blocked_for_contract: set[str] = set()
    preflight: dict[str, Any] = {}
    keep_last_file = False
    for _contract_pass in (1, 2):
        if risk_acceptance:
            try:
                from services.oracle_empty_not_null import destination_binding

                mappings = _sign_required_risk_contracts(
                    mappings,
                    risk_acceptance,
                    table=dst_table,
                    force_columns=blocked_for_contract or None,
                    destination=destination_binding(connector_id=dst_conn.get("id"), table=dst_table),
                )
            except ValueError as exc:
                return _tool_result(tool, success=False, error=str(exc))

        # The gates probe the destination (login, privileges, catalog) as well
        # as the source: a timeout here must not accuse the source alone (D187).
        note_step(
            "running the preflight checks",
            src_conn,
            role="source",
            also=(("destination", dst_conn),),
        )
        from services.preflight_source_kind import file_overwrite_keep_last

        source_config = _stamp_callable_source_config(
            _endpoint_dict(src_info.get("endpoint")),
            callable_plan,
        )
        # Only a declared dedupe_key collapses copies, by that key (R4). A
        # primary_key or upsert_key on an overwrite names the identity; its
        # in-file repeats still block on the duplicate-identity gate.
        dedupe_named = str(dedupe_key or "").strip()
        keep_last_file = file_overwrite_keep_last(
            source_kind="database",
            source_format=_engine_format(src_info),
            sync_mode=mode,
            dedupe_key=dedupe_named,
        )
        if keep_last_file:
            # A file has a row order. Overwrite plus the operator's key keeps
            # the last copy and says so. A table is not stamped (no ORDER BY).
            from services.duplicate_policy import multi_stream_keep_last_refusal

            multi = multi_stream_keep_last_refusal(_engine_format(src_info), contracts)
            if multi:
                return _tool_result(tool, success=False, error=multi)
            from services.dedupe_equality import CHOICE_KEY, DESTINATION, EXACT

            equality = str(dedupe_key_equality or "").strip().lower()
            if equality not in {"", EXACT, DESTINATION}:
                return _tool_result(tool, success=False, error=(
                    f"Unknown dedupe_key_equality {dedupe_key_equality!r}. Use exact or destination."))
            source_config = {
                **source_config,
                "in_file_dedupe": "keep_last",
                "dedupe_key": dedupe_named,
                **({CHOICE_KEY: equality} if equality else {}),
            }
        elif str(dedupe_key or "").strip():
            from services.preflight_source_kind import dedupe_key_unhonoured_reason

            reason = dedupe_key_unhonoured_reason(
                source_kind="database",
                source_format=_engine_format(src_info),
                sync_mode=mode,
                dedupe_key=str(dedupe_key or ""),
                mode_was_explicit=bool(requested_sync_mode),
            )
            if reason:
                return _tool_result(tool, success=False, error=reason)
        preflight = _run_preflight(
            src_conn=src_conn,
            dst_conn=dst_conn,
            src_table=src_table,
            dst_table=dst_table,
            src_rows=src_rows,
            sample_rows=sample_rows,
            mappings=mappings,
            mode=mode,
            schema_policy=schema_policy,
            validation_mode=validation_mode,
            src_db_type=_engine_format(src_info),
            source_config=source_config,
            dest_db_type=_engine_format(dst_info),
            dest_exists=map_dest_exists,
            source_primary_key=(
                _primary_key_csv(contracts[0].get("primary_key"))
                if contracts
                else _source_primary_key(src_info)
            ),
            write_via_staging=bool(write_via_staging),
            source_read_mode=str((callable_plan or {}).get("mode") or ""),
            source_filter=row_rules["source_filter"] or None,
            stream_contracts=row_rules["stream_contracts"] or None,
            pii_ack=pii_ack,
            schema_drift_acknowledged=bool(schema_drift_acknowledged),
            ddl_ack=ddl_ack,
            shape_recipe=shape_recipe or None,
            foreign_keys=fk_policy,
            fk_risk_acknowledged=bool(fk_risk_acknowledged),
        )
        if (
            _contract_pass == 2
            or not risk_acceptance
            or _is_execute_cleared(preflight)
        ):
            break
        blocked_for_contract = _fidelity_columns_from_preflight(preflight, mappings)
        if not blocked_for_contract:
            break

    mapping = _regrade_signed_coercions(
        mapping,
        mappings,
        dest_db_type=_engine_format(dst_info),
        dest_exists=map_dest_exists,
        source_db_type=_engine_format(src_info),
        dest_config=dst_info.get("config") or None,
        oracle_pin=dst_info.get("oracle_pin"),
        samples=samples,
        validation_mode=validation_mode,
        schema_policy=schema_policy,
    )
    preflight = _apply_final_coercion_blockers(
        preflight, mapping,
        dest_kind=_engine_format(dst_info), validation_mode=validation_mode,
    )

    contract_refusal = _plan_contract_refusal(
        contract_id,
        require_signed_contract,
        source_format=str(src_info.get("db_type") or ""),
        destination_format=str(dst_info.get("db_type") or ""),
        column_types={r["name"]: r["inferred_type"] for r in src_rows},
    )
    if contract_refusal:
        preflight = _block_plan_on_contract(preflight, contract_refusal)

    mappings = _carry_proven_width_narrowings(mappings, preflight)
    conversions = _type_conversions(mappings)
    unmapped = [
        r["name"]
        for r in src_rows
        if not any((m.get("source_column") or m.get("source")) == r["name"] for m in mappings)
    ]
    proof = mapping.get("mapping_proof") or {}
    from services.pgvector_layout import (
        attach_contract_to_preflight,
        plan_destination_contract,
    )

    contract = plan_destination_contract(
        pgvector_layout, dst_conn, mappings, {r["name"]: r["inferred_type"] for r in src_rows},
        dst_info=dst_info,
    )
    if contract:
        preflight = attach_contract_to_preflight(preflight, contract)

    from services.row_filter import null_dropping_warnings

    _remember_plan_dedupe(
        source_connector_id=str(src_conn.get("id") or source_connector_id or ""),
        source_connector_name=str(src_conn.get("name") or source_connector_name or ""),
        source_table=str(src_table or ""),
        dest_connector_id=str(dst_conn.get("id") or dest_connector_id or ""),
        dest_connector_name=str(dst_conn.get("name") or dest_connector_name or ""),
        dest_table=str(dst_table or ""),
        sync_mode=str(mode or ""),
        dedupe_key=dedupe_named if keep_last_file else "",
        dedupe_key_equality=str(dedupe_key_equality or "") if keep_last_file else "",
    )

    return _tool_result(
        tool,
        success=True,
        output={
            "action": "plan_transfer",
            "risk": "safe",
            "source": {
                "connector_id": str(src_conn.get("id") or ""),
                "connector_name": src_conn.get("name"),
                "type": src_info.get("db_type"),
                "schema": str(src_conn.get("schema") or ""),
                "table": src_table,
                "column_count": len(src_rows),
                "source_read_mode": str((callable_plan or {}).get("mode") or "table"),
                "procedure_call": (
                    callable_plan["text"]
                    if callable_plan and callable_plan["mode"] == "procedure"
                    else ""
                ),
                "source_query": (
                    callable_plan["text"]
                    if callable_plan and callable_plan["mode"] == "query"
                    else ""
                ),
                "procedure_params": (callable_plan or {}).get("params") or {},
            },
            "destination": {
                "connector_id": str(dst_conn.get("id") or ""),
                "connector_name": dst_conn.get("name"),
                "type": dst_info.get("db_type"),
                "schema": str(dst_conn.get("schema") or ""),
                "table": dst_table,
                "database": str(dst_conn.get("database") or ""),
                "column_count": len(dst_rows),
                "table_exists": dest_exists,
                # UX-19: why the destination could not be read, so the answer names it.
                **({"read_error": str(dst_info.get("error") or "")[:400]}
                   if dest_exists is None and not dst_info.get("ok") and dst_info.get("error") else {}),
                **({"vector_layout": contract["layout"]} if contract else {}),
                **({"foreign_keys_mode": fk_policy} if fk_policy != "carry" else {}),
            },
            "fk_risk_acknowledged": bool(fk_risk_acknowledged),
            # D209: the physical shape the job creates, column by column.
            **({"destination_contract": contract} if contract else {}),
            # Mirror: what happens to destination rows whose key left the source.
            **({"mirror_delete": preflight["mirror_delete"]} if preflight.get("mirror_delete") else {}),
            # Display lists below are truncated for readability; execution must
            # use this untouched list or wide tables would lose columns.
            "engine_mappings": mappings,
            # D349: columns flattened from a protected field, and what they inherit.
            **(
                {"inherited_protection": flatten_protection.inherited}
                if flatten_protection.inherited
                else {}
            ),
            # Multi-step column transforms, compiled to the recipe Execute runs.
            **(
                {
                    "shape_recipe": shape_recipe,
                    "approved_shape_recipe_hash": library_recipe_hash or _recipe_hash(shape_recipe),
                    "column_pipelines": column_pipelines,
                }
                if shape_recipe
                else {}
            ),
            **(
                {
                    "transform_recipe_id": library_recipe_id,
                    "transform_recipe_version": library_recipe_version,
                    "transform_recipe_version_mode": str(
                        transform_recipe_version_mode or "pin"
                    ).strip().lower()
                    or "pin",
                    "transform_recipe_params": dict(transform_recipe_params or {}),
                }
                if library_recipe_id
                else {}
            ),
            "column_types": {r["name"]: r["inferred_type"] for r in src_rows},
            # How the source decided a field's type when it had to choose (a
            # Kafka field mixing JSON numbers and numeric strings, D203).
            **(
                {"source_type_notes": str(_src_note)}
                if (_src_note := ((src_info.get("raw") or {}).get("warning") or ""))
                else {}
            ),
            "sync_mode": mode,
            # The published (GET /transfer/capabilities, schedule) name (D429).
            "sync_mode_canonical": _canonical_mode_name(mode),
            "sync_mode_requested": (sync_mode or "").strip(),
            **(
                {
                    "in_file_dedupe": "keep_last",
                    "dedupe_key": str(dedupe_key or "").strip(),
                    **(
                        {"dedupe_key_equality": str(dedupe_key_equality).strip().lower()}
                        if str(dedupe_key_equality or "").strip()
                        else {}
                    ),
                    "in_file_dedupe_note": (
                        "Overwrite keeps the last row of each "
                        f"{str(dedupe_key or '').strip()}. "
                        "Inside one file, last is the last row. Across a folder, "
                        "last is the file with the greatest modified time, then "
                        "the file name. Earlier copies of that key are not written."
                    ),
                }
                if keep_last_file
                else {}
            ),
            **(
                {
                    "sync_mode_alias_note": (
                        f"{(sync_mode or '').strip()} with cursor_column "
                        f"{cursor_column} is an incremental upsert: each run reads "
                        "only rows past the saved watermark."
                        if mode == "incremental_upsert" and cursor_column
                        else f"{(sync_mode or '').strip()} and {mode} are the same "
                        "upsert write, not a second copy."
                    )
                }
                if (sync_mode or "").strip()
                and (sync_mode or "").strip().lower().replace("-", "_").replace(" ", "_")
                != mode
                else {}
            ),
            "schema_policy": schema_policy,
            "validation_mode": validation_mode,
            "source_filter": row_rules["source_filter"],
            "warnings": null_dropping_warnings(row_rules["source_filter"])
            + ([append_key_note] if append_key_note else [])
            + _plan_sample_size_warnings(
                str(src_conn.get("kind") or "database"),
                _engine_format(src_info),
                sample_rows,
            ),
            "stream_contracts": row_rules["stream_contracts"],
            "data_rules": _data_rules_preview(row_rules, applied_rules, cadence),
            "mapped_count": len(mappings),
            "unmapped_source_columns": unmapped[:20],
            "type_conversions": conversions[:_MAX_PREVIEW_MAPPINGS],
            "lossy_conversions": _risky_conversions(conversions),
            "mappings": [
                {
                    "source": m.get("source_column") or m.get("source"),
                    "target": m.get("target_column") or m.get("target"),
                    "confidence": m.get("confidence"),
                    "transform": m.get("transform") or "",
                }
                for m in mappings[:_MAX_PREVIEW_MAPPINGS]
            ],
            "mapping_proof": {
                "dest_mode": proof.get("dest_mode"),
                "identity_score": proof.get("identity_score"),
                "risks": (proof.get("risks") or [])[:10],
            },
            "quality_issues": (mapping.get("quality_issues") or [])[:10],
            "coercion_issues": (mapping.get("coercion_issues") or [])[:10],
            # What the source introspection could not see, as data: e.g. HubSpot
            # custom objects unavailable without their scope (D270).
            "source_notes": _source_notes(src_info),
            # Disclosed, not refused: destination columns compared under the
            # database default collation (a table DataFlow created before it
            # stamped collations, or one created without a COLLATE clause).
            "destination_notes": sorted({
                str(m.get("destination_note") or "")
                for m in mappings
                if m.get("destination_note")
            })[:20],
            "preflight": preflight,
            # Align with Execute unlock — passed alone must not invent safe_to_start,
            # and an uncleared block-severity coercion on the final mappings
            # is never reported beside safe_to_start=true (D234).
            "safe_to_start": _is_execute_cleared(preflight)
            and not _uncleared_coercion_blocks(mapping),
            **_preview_bound_contract(contract_id, require_signed_contract),
            **({"contract_blocker": contract_refusal} if contract_refusal else {}),
        },
    )


_UNREACHABLE_MARKERS = (
    "timeout expired",
    "timed out",
    "could not connect",
    "connection refused",
    "connection reset",
    "did not answer",
    "unreachable",
    "name or service not known",
    "no route to host",
    "unavailable or does not exist",
    "unable to connect",
    "adaptive server is unavailable",
    "getaddrinfo",
)


def _source_notes(src_info: dict[str, Any]) -> list[dict[str, Any]]:
    """Structured notes the source introspection attached (never only prose)."""
    raw = src_info.get("raw") if isinstance(src_info.get("raw"), dict) else {}
    notes: list[dict[str, Any]] = []
    if raw.get("custom_objects_unavailable"):
        notes.append({"code": "custom_objects_unavailable", "message": str(raw.get("warning") or "")})
    elif raw.get("warning"):
        notes.append({"code": "introspection_warning", "message": str(raw["warning"])})
    return notes


def _source_read_error(
    src_conn: dict[str, Any], src_table: str, detail: str, *, types_unread: bool = False
) -> str:
    """Why the source could not be read, naming the source system (D169).

    A source that never answered read "Could not read `orders` ... Ask me to
    list tables": the advice for a missing table, for a host that is down.
    ``types_unread``: the signed-in catalog read did not finish, so native
    column types are unknown; nothing was classified and the remedy is a
    retry of the plan (D440). A rejected sign-in is never that: it names the
    credential first.
    """
    target = describe_target(src_conn)
    name = src_conn.get("name") or "the source"
    where = f"{name} ({target})" if target else str(name)
    from services.credential_finding import credential_finding

    finding = credential_finding(
        detail, engine=str(src_conn.get("type") or ""), auth_mode=str(src_conn.get("auth_mode") or "")
    )
    if finding:
        # D436: a rejected sign-in names the credential, not "list tables".
        return f"Source connection {name}: {finding} Nothing was staged."
    if types_unread:
        return f"Source {where}, `{src_table}`: {detail.strip()} Retry the plan. Nothing was staged."
    from services.error_taxonomy import (
        SQLSERVER_OBJECT_OR_AUTH,
        sqlserver_error_numbers,
        sqlserver_is_network_failure,
    )

    # pymssql appends "DB-Lib error" to a missing table (208) and a bad login
    # (18456). Those are not a dead host (D366).
    numbers = sqlserver_error_numbers(detail)
    unreachable = bool(numbers) and sqlserver_is_network_failure(detail)
    if not numbers and any(marker in detail.lower() for marker in _UNREACHABLE_MARKERS):
        unreachable = True
    if any(n in SQLSERVER_OBJECT_OR_AUTH for n in numbers):
        unreachable = False
    if unreachable:
        return (
            f"source unreachable/slow: {where} did not answer while reading "
            f"`{src_table}` ({detail.strip()}). Check the host and port, the "
            "firewall or VPN, and that the database is up, then try again. "
            "Nothing was staged."
        )
    return (
        f"Could not read the source `{src_table}` on {where}"
        + (f": {detail.strip()}" if detail.strip() else "")
        + '. Ask me to "list tables on that connector".'
    )


def _unapplied_rules_error(questions: list[str]) -> str:
    """Refuse the run and hand back the exact missing detail.

    Staging a transfer that ignores a stated rule would move rows the operator
    excluded, and it would look like success. So the run is refused, not
    degraded.
    """
    head = (
        "I can set up this transfer, but I will not run it while part of what you "
        "asked for would be dropped:"
    )
    return head + "\n" + "\n".join(f"• {q}" for q in questions[:4])


def _column_arg(value: Any) -> str:
    """A tool argument naming columns: one string, or a list of names.

    MCP clients send either. A list must not be stringified into ``"['id']"``.
    """
    if isinstance(value, (list, tuple)):
        return ",".join(str(part).strip() for part in value if str(part).strip())
    return str(value or "").strip()


def _data_rules_preview(
    row_rules: dict[str, Any],
    applied_rules: list[str] | None,
    cadence: str,
) -> dict[str, Any]:
    """The row rules the confirm preview and a schedule both read."""
    preview: dict[str, Any] = {
        "applied": [str(r) for r in (applied_rules or [])],
        "upsert_key": row_rules.get("upsert_key") or "",
        "row_filter": row_rules.get("filter_description") or "",
        # Chat stages one run; a cadence is a Schedules object, so it is
        # echoed back as an unmet request rather than silently honoured.
        "cadence_not_scheduled": str(cadence or ""),
    }
    if row_rules.get("cursor_column"):
        preview["cursor_column"] = row_rules["cursor_column"]
    if row_rules.get("cursor_semantics"):
        preview["cursor_semantics"] = row_rules["cursor_semantics"]
    return preview


def _ground_data_rules(
    *,
    source_filter: dict[str, Any] | None,
    upsert_key: str,
    dedupe_key: str,
    source_columns: list[str],
    source_label: str,
    mode: str,
    honor_requested_mode: bool = False,
) -> tuple[dict[str, Any], str]:
    """Bind spoken row rules to real source columns, or refuse.

    Every column named in a filter or a key must exist in the introspected
    source. An unknown column cannot be silently ignored: the run would move
    more rows than the operator asked for, and reconcile green while doing it.
    """
    from services.sync_cursor import normalize_sync_mode as engine_sync_mode
    from .transfer_rules import filter_columns

    # Pilot says cdc_incremental / incremental_upsert. The gates and the CDC
    # runner speak cdc / incremental_deduped. Leaving the alias here downgraded
    # CDC to upsert and then blocked it for a table cursor the log does not use.
    if (mode or "").strip():
        mode = engine_sync_mode(mode)
    spec = dict(source_filter or {})
    known = {c.lower(): c for c in source_columns}
    out: dict[str, Any] = {
        "source_filter": {},
        "stream_contracts": [],
        "upsert_key": "",
        "filter_description": "",
        "sync_mode": mode,
    }

    def resolve(column: str, role: str) -> tuple[str, str]:
        actual = known.get(column.strip().lower(), "")
        if actual:
            return actual, ""
        listed = ", ".join(source_columns[:12]) or "none readable"
        return "", (
            f"{source_label} has no column `{column}`, so I cannot apply the {role} "
            f"you asked for — running without it would move rows you excluded. "
            f"Columns I can see: {listed}."
        )

    if spec:
        for column in filter_columns(spec):
            _, err = resolve(column, "row filter")
            if err:
                return out, err
        # Bind to the source's own spelling: the filter runs against read rows,
        # whose keys carry the DDL's case.
        spec = _rebind_filter_columns(spec, known)
        # ``>`` / ``>=`` … are spellings of gt / gte …: the plan and the run
        # carry the word form; an unknown operator is refused with the list.
        from services.row_filter import canonical_filter_spec

        try:
            spec = canonical_filter_spec(spec)
        except ValueError as exc:
            return out, f"source_filter: {exc}"
        out["source_filter"] = spec
        out["filter_description"] = _describe_row_filter(spec)

    key = (upsert_key or dedupe_key or "").strip()
    if key:
        parts = [part.strip() for part in key.replace(";", ",").split(",") if part.strip()]
        bound: list[str] = []
        for part in parts:
            actual, err = resolve(part, "upsert key")
            if err:
                return out, err
            bound.append(actual)
        out["upsert_key"] = ",".join(bound)
        # A key with no spoken mode means upsert: the operator named an
        # identity and left the mode at the non-destructive default. CDC,
        # SCD2, and mirror already require a key — do not downgrade them.
        # incremental_append is cursor-bounded insert. A key the operator
        # attached to a mode they named (overwrite, append) is recorded and
        # the mode stays. Rewriting that to upsert also inferred updated_at.
        from services.preflight_cursor_gate import MODES_REQUIRING_PRIMARY_KEY

        if (
            not honor_requested_mode
            and mode not in MODES_REQUIRING_PRIMARY_KEY
            and mode != "incremental_append"
        ):
            out["sync_mode"] = normalize_sync_mode("upsert")
    return out, ""


def _primary_key_csv(raw: Any) -> str:
    """Join a contract key without inventing ``i,d`` from the string ``id``.

    A cursor-only incremental_append contract has no ``primary_key`` key.
    Indexing it raised KeyError, and the error humanizer then told the
    operator the run needed an identity column.
    """
    if raw is None:
        return ""
    if isinstance(raw, (list, tuple)):
        return ",".join(str(part).strip() for part in raw if str(part).strip())
    return str(raw).strip()


def _identity_stream_contract(
    *,
    mode: str,
    source_table: str,
    source_columns: list[str],
    mappings: list[dict[str, Any]],
    operator_key: str,
    catalog_key: str,
    cursor_column: str = "",
    cursor_semantics: str = "",
    cursor_lookback_days: int = 0,
    source_type: str = "",
    dest_type: str = "",
) -> tuple[list[dict[str, Any]], str]:
    """The stream contract Execute and preflight both read.

    The operator's key wins. Otherwise a mode that requires identity uses the
    source catalog key when every column is mapped. No column named ``id`` is
    invented. CDC's cursor is the log position (``cdc_position``), not a
    guessed ``updated_at``. An incremental cursor is the column the operator
    named. When they name none and the source has exactly one conventional
    modification-timestamp column, that column is selected and declared
    ``modification_timestamp`` — the plan says so. Two candidates are not a
    guess, a missing column is not invented, and a named cursor with no
    semantics stays undeclared so the gate can still refuse it.

    An Elasticsearch document needs an ``_id`` in every mode. The plan's g6
    gate counts the source catalog key as that identity, so the contract
    carries it too: Execute (its own preflight and the writer) reads the same
    key, instead of refusing a run Validate passed (D300). Insert and append
    index with ``op_type=create``, so a key already present fails loudly (R6).
    """
    from services.preflight_cursor_gate import MODES_REQUIRING_PRIMARY_KEY
    from services.primary_key import _is_elasticsearch_kind, mapped_catalog_upsert_key
    from services.sync_cursor import normalize_sync_mode as engine_sync_mode

    if (mode or "").strip():
        mode = engine_sync_mode(mode)
    mapping_rows: list[dict[str, Any]] = []
    for item in mappings or []:
        row = item
        if not isinstance(row, dict):
            dump = getattr(row, "model_dump", None)
            row = dump() if callable(dump) else {}
        if not isinstance(row, dict):
            continue
        src = str(row.get("source") or row.get("source_column") or "").strip()
        tgt = str(row.get("target") or row.get("target_column") or src).strip()
        if src and tgt:
            mapping_rows.append({"source": src, "target": tgt})

    def _fully_mapped(cols: list[str]) -> bool:
        if not cols:
            return False
        sources, _targets = mapped_catalog_upsert_key(cols, mapping_rows)
        return [s.lower() for s in sources] == [c.lower() for c in cols]

    chosen: list[str] = []
    if operator_key:
        chosen = [part for part in operator_key.split(",") if part]
        if not _fully_mapped(chosen):
            return [], (
                f"Upsert key `{operator_key}` is not in the column mapping, "
                "so the write cannot merge on it. Map that column, or name a "
                "key that is mapped."
            )
    elif catalog_key and (
        mode in MODES_REQUIRING_PRIMARY_KEY or _is_elasticsearch_kind(dest_type)
    ):
        known = {col.lower(): col for col in source_columns}
        parts = [part.strip() for part in catalog_key.split(",") if part.strip()]
        if parts and all(part.lower() in known for part in parts):
            bound = [known[part.lower()] for part in parts]
            if _fully_mapped(bound):
                chosen = bound
    cursor = ""
    semantics = ""
    inferred = False
    poll_cursor = ""
    poll_semantics = ""
    if mode == "cdc":
        # The log is the cursor. A table column here would make the snapshot
        # reader filter on it and skip rows the log had already captured.
        semantics = "cdc_position"
        # A source with no readable change log falls back to polling a column
        # (D28). The operator's column rides separately so the fallback uses it
        # instead of the primary key, which no UPDATE ever moves.
        raw_poll = (cursor_column or "").strip()
        if raw_poll:
            known = {col.lower(): col for col in source_columns}
            poll_cursor = known.get(raw_poll.lower(), "")
            if not poll_cursor:
                listed = ", ".join(source_columns[:12]) or "none readable"
                return [], (
                    f"Source has no column `{raw_poll}`, so I cannot poll on "
                    f"it. Columns I can see: {listed}."
                )
            from services.cursor_semantics import CURSOR_SEMANTICS

            raw_poll_sem = (cursor_semantics or "").strip().lower()
            if raw_poll_sem and raw_poll_sem not in CURSOR_SEMANTICS:
                return [], (
                    f"Unknown cursor semantics '{raw_poll_sem}' — declare one of: "
                    + ", ".join(sorted(CURSOR_SEMANTICS))
                )
            poll_semantics = raw_poll_sem
    else:
        raw_cursor = (cursor_column or "").strip()
        if raw_cursor:
            known = {col.lower(): col for col in source_columns}
            actual = known.get(raw_cursor.lower(), "")
            if not actual:
                listed = ", ".join(source_columns[:12]) or "none readable"
                return [], (
                    f"Source has no column `{raw_cursor}`, so I cannot advance "
                    f"on it. Columns I can see: {listed}."
                )
            cursor = actual
        raw_sem = (cursor_semantics or "").strip().lower()
        if raw_sem:
            from services.cursor_semantics import CURSOR_SEMANTICS

            if raw_sem not in CURSOR_SEMANTICS:
                return [], (
                    f"Unknown cursor semantics '{raw_sem}' — declare one of: "
                    + ", ".join(sorted(CURSOR_SEMANTICS))
                )
            semantics = raw_sem
        elif not cursor:
            from services.cursor_semantics import (
                MODIFICATION_TIMESTAMP,
                sole_modification_timestamp_column,
            )
            from services.copy_kafka_common import kafka_family_name
            from services.preflight_cursor_gate import MODES_REQUIRING_CURSOR

            picked = ""
            # Kafka has no table cursor. Inferring updated_at from the payload
            # made the plan look safe and the first run refuse to page (D404).
            # The consumer-group offset is the cursor.
            if (
                mode in MODES_REQUIRING_CURSOR
                and kafka_family_name(source_type) != "kafka"
            ):
                picked = sole_modification_timestamp_column(source_columns)
            if picked:
                cursor = picked
                semantics = MODIFICATION_TIMESTAMP
                inferred = True
    if not chosen and not cursor:
        return [], ""
    contract: dict[str, Any] = {
        "name": source_table or "stream",
        "selected": True,
    }
    if chosen:
        contract["primary_key"] = chosen
    if cursor:
        contract["cursor_field"] = cursor
    if semantics:
        contract["cursor_semantics"] = semantics
    if cursor_lookback_days and int(cursor_lookback_days) > 0:
        # business_date's re-read window (D48): it was advertised but could
        # not be declared, so the verdict always refused the date cursor.
        contract["cursor_lookback_days"] = int(cursor_lookback_days)
    if inferred:
        contract["cursor_inferred"] = True
    if mode:
        # Execute prefers the contract mode. The canonical token is what the
        # CDC branch and the progress check compare against.
        contract["sync_mode"] = mode
    if mode == "cdc":
        # Debezium default: snapshot when no resume exists, then tail the log.
        contract["snapshot_mode"] = "initial"
        if poll_cursor:
            contract["poll_cursor_field"] = poll_cursor
            if poll_semantics:
                contract["poll_cursor_semantics"] = poll_semantics
    return [contract], ""


def _rebind_filter_columns(
    spec: dict[str, Any],
    known: dict[str, str],
) -> dict[str, Any]:
    """Rewrite filter column names to the source's own spelling."""
    node = dict(spec)
    for joiner in ("and", "or"):
        if joiner in node:
            node[joiner] = [
                _rebind_filter_columns(child, known)
                for child in (node.get(joiner) or [])
                if isinstance(child, dict)
            ]
            return node
    for field in ("column", "field"):
        raw = str(node.get(field) or "").strip()
        if raw:
            node[field] = known.get(raw.lower(), raw)
    return node


def _describe_row_filter(spec: dict[str, Any] | None) -> str:
    """One-line echo of the filter for the confirm preview."""
    node = spec or {}
    for joiner in ("and", "or"):
        if joiner in node:
            parts = [_describe_row_filter(c) for c in (node.get(joiner) or []) if c]
            return f" {joiner} ".join(p for p in parts if p)
    column = node.get("column") or node.get("field") or ""
    if not column:
        return ""
    op = str(node.get("operator") or node.get("op") or "eq")
    if op in {"is_null", "is_not_null"}:
        return f"{column} {op.replace('_', ' ')}"
    value = node.get("value")
    shown = ", ".join(str(v) for v in value) if isinstance(value, list) else str(value)
    return f"{column} {op} {shown}"


def _source_primary_key(src_info: dict[str, Any]) -> str:
    """The source's declared identity, as a comma-joined composite key.

    Studio collects this on the Map screen; a chat request has no such screen,
    so the catalog is the only place the Pilot can learn it — and it is the
    better source anyway, since the source already declared it.
    """
    raw = src_info.get("raw") if isinstance(src_info.get("raw"), dict) else {}
    cols = [str(c).strip() for c in (raw.get("primary_key_columns") or []) if str(c).strip()]
    return ",".join(cols)


def _preflight_issue_lines(details: dict[str, Any]) -> list[str]:
    """The sentences an operator can act on, not the gate's count summary."""
    lines: list[str] = []
    for issue in (details.get("issues") or [])[:1]:
        text = str(issue).strip()
        if text:
            lines.append(text)
    for row in (details.get("issues_detail") or [])[:2]:
        if not isinstance(row, dict):
            continue
        for failure in (row.get("sample_failures") or [])[:1]:
            if not isinstance(failure, dict):
                continue
            reason = str(failure.get("reason") or "").strip()
            if reason and reason not in lines:
                lines.append(reason)
    return lines[:3]


def _align_confirmed_preflight(payload: dict[str, Any]) -> None:
    """Hash the request Confirm will execute, not the narrower plan subset.

    A fingerprint that does not cover destination schema, database, extra,
    duplicate policy, backfill, reversibility, acknowledgments, contracts and
    locales does not match this hash, so reuse is skipped (D308).
    """
    run_id = str(payload.get("preflight_run_id") or "").strip()
    if not run_id:
        return
    try:
        from services.confirmed_transfer import transfer_request_from_ack
        from services.staged_preflight import align_staged_preflight

        # The builder Confirm uses, so both sides hash the same request (D308).
        align_staged_preflight(run_id, transfer_request_from_ack(payload))
    except Exception:
        _LOG.debug("staged preflight was not aligned to the confirm request", exc_info=True)


def _run_preflight(
    *,
    src_conn: dict[str, Any],
    dst_conn: dict[str, Any],
    src_table: str,
    dst_table: str,
    src_rows: list[dict[str, Any]],
    sample_rows: list[dict[str, Any]],
    mappings: list[dict[str, Any]],
    mode: str,
    schema_policy: str,
    validation_mode: str,
    src_db_type: str,
    source_config: dict[str, Any],
    dest_db_type: str,
    dest_exists: bool | None,
    source_primary_key: str = "",
    write_via_staging: bool = False,
    source_read_mode: str = "",
    source_filter: dict[str, Any] | None = None,
    stream_contracts: list[dict[str, Any]] | None = None,
    source_kind: str = "database",
    known_row_count: int | None = None,
    pii_ack: dict[str, str] | None = None,
    schema_drift_acknowledged: bool = False,
    ddl_ack: dict[str, str] | None = None,
    shape_recipe: dict[str, Any] | None = None,
    foreign_keys: str = "",
    fk_risk_acknowledged: bool = False,
) -> dict[str, Any]:
    """Run the real 9 gates and persist the run so the operator can cite it."""
    from services.fk_parent_preflight import with_fk_route_option
    from services.population_fit_scan import STUDIO_FIT_SCAN_SECONDS
    from services.preflight_run_store import save_preflight_run
    from services.preflight_service import (
        apply_policy_gates,
        confidence_threshold_for_mode,
        inspect_destination_for_preflight,
        run_file_preflight,
        run_transfer_policy_gates,
    )

    def _probe_destination() -> dict[str, Any]:
        try:
            return inspect_destination_for_preflight(
                **_dest_probe_target(dst_conn, dest_db_type, dst_table)
            )
        except Exception as exc:
            _LOG.warning("destination probe failed: %s", exc, exc_info=True)
            return {"connected": False, "error": str(exc)}

    columns = [r["name"] for r in src_rows]
    column_types = {r["name"]: r["inferred_type"] for r in src_rows}
    # G7 capacity sizes batches from the real volume, so send the exact count
    # rather than the sample size, which would understate a large table.
    population_counted = False
    count_needed = known_row_count is None and (source_read_mode or "").strip().lower() not in {
        "procedure",
        "query",
    }
    # The destination probe (login, privileges, catalog) and the source row
    # count read different systems: they overlap (D187).
    probe_run, count_run = parallel_steps(
        [
            Step(
                f"probing destination {dst_table} (connection, privileges, catalog)",
                _probe_destination,
                dst_conn,
                "destination",
            ),
            Step(
                f"counting rows in source table {src_table}",
                (lambda: _bounded_row_count(src_conn, src_table)) if count_needed else (lambda: (None, "")),
                src_conn if count_needed else None,
                "source" if count_needed else "",
            ),
        ]
    )
    dest_probe = (
        probe_run.value
        if isinstance(probe_run.value, dict)
        else {
            "connected": False,
            "error": (
                "the destination did not answer the preflight probe in time"
                if probe_run.timed_out
                else str(probe_run.error or "destination probe failed")
            ),
        }
    )
    row_count_basis = "exact"
    if known_row_count is not None:
        row_count = max(0, int(known_row_count))
        population_counted = True
    elif not count_needed:
        # COUNT(*) against a procedure stream name would hit a colliding table.
        row_count = len(sample_rows)
        row_count_basis = "sample"
    else:
        counted, row_count_basis = count_run.value if isinstance(count_run.value, tuple) else (None, "")
        if counted is None:
            row_count = len(sample_rows)
            row_count_basis = "sample"
        else:
            row_count = counted
            # Only an exact COUNT is the population; an estimate sizes batches.
            population_counted = row_count_basis == "exact"

    try:
        policy_gates = run_transfer_policy_gates(
            sync_mode=mode,
            schema_policy=schema_policy,
            validation_mode=validation_mode,
            stream_contracts=list(stream_contracts or []),
            backfill_new_fields=False,
            source_columns=columns,
            catalog_primary_key_columns=[
                part.strip()
                for part in str(source_primary_key or "").split(",")
                if part.strip()
            ] or None,
            mappings=mappings,
            source_table=src_table,
            dest_type=dest_db_type,
            source_type=src_db_type,
            source_kind=source_kind or "database",
            # G12 must match Studio / Execute — Pilot cannot soft-skip staging policy.
            write_via_staging=bool(write_via_staging),
            source_read_mode=source_read_mode,
            source_endpoint=source_config,
            source_config=source_config if isinstance(source_config, dict) else None,
            destination_endpoint=dst_conn,
            # D438: the plan names an added column holding values on copied rows.
            added_column_context={
                "columns": list((dest_probe.get("column_types") or {}).keys()),
                "table": dst_table, "config": dest_probe.get("_probe_cfg") or None,
            } if dest_probe.get("connected") else None,
        )
        # These must mirror ``UniversalTransferEngine`` exactly. The source
        # config and table are what enable the live coercion probe; without
        # them the pilot would promise "safe to start" and the engine would
        # then block the run, which is worse than refusing up front.
        # Never invent can_create=True when privilege probe omitted the flag.
        can_create = dest_probe.get("can_create_table")
        from services.db_type_utils import dest_schema_is_recreated_on_overwrite
        from services.sync_cursor import is_overwrite_sync

        dest_recreated = is_overwrite_sync(mode) and dest_schema_is_recreated_on_overwrite(
            dest_db_type
        )
        dest_types = dest_probe.get("column_types") or {}
        destination_live_column_types = (
            dict(dest_types) if dest_recreated and dest_types else None
        )
        # The inspect above is what Gate-2 uses to say the table exists. The
        # collision probe has to use that same connection. Dropping it made
        # every append into a readable table warn that the destination was
        # unavailable, then Execute discovered the duplicate.
        measured_exists = dest_probe.get("table_exists")
        table_exists = measured_exists if isinstance(measured_exists, bool) else dest_exists

        from services.schema_drift import strip_client_widen_stamps

        result = run_file_preflight(
            destination_connector_id=str(dst_conn.get("id") or ""),
            columns=columns,
            column_types=column_types,
            column_nullability={r["name"]: bool(r.get("nullable", True)) for r in src_rows},
            row_count=row_count,
            # Approved-widen stamps are planning's to set, never a client's.
            mappings=strip_client_widen_stamps(mappings),
            destination_connected=bool(dest_probe.get("connected")),
            # The probe's own reason (e.g. a TLS handshake against a plaintext
            # Redis) is the operator's fix; "not reachable" alone is not.
            destination_error=None
            if dest_probe.get("connected")
            else (dest_probe.get("error") or dest_probe.get("message") or None),
            sample_rows=sample_rows,
            sync_mode=mode,
            schema_policy=schema_policy,
            validation_mode=validation_mode,
            destination_column_types=dest_types,
            destination_live_column_types=destination_live_column_types,
            destination_column_nullability=dest_probe.get("column_nullability") or {},
            destination_column_defaults=dest_probe.get("column_defaults") or {},
            destination_identity_columns=dest_probe.get("identity_columns") or [],
            destination_generated_columns=dest_probe.get("generated_columns") or [],
            destination_table_exists=table_exists,
            destination_can_create=can_create if isinstance(can_create, bool) else None,
            # Connectivity is not INSERT. Dropping the probe here made Gate-2
            # say "write access" for a role that can only SELECT, and Execute
            # then failed with the denial the probe had already measured.
            destination_can_write=(
                dest_probe.get("can_write")
                if isinstance(dest_probe.get("can_write"), bool)
                else None
            ),
            privilege_probe=(
                dest_probe.get("privilege_probe")
                if isinstance(dest_probe.get("privilege_probe"), dict)
                else None
            ),
            redshift_staging_probe=(
                dest_probe.get("redshift_staging_probe")
                if isinstance(dest_probe.get("redshift_staging_probe"), dict)
                else None
            ),
            destination_db_type=dest_db_type,
            destination_table=dst_table,
            destination_pk_columns=(
                dest_probe.get("primary_key_columns") or dest_probe.get("pk_columns")
            ),
            destination_unique_keys=list(dest_probe.get("unique_keys") or []),
            destination_indexes_meta=dest_probe.get("indexes_meta"),
            destination_foreign_keys=list(dest_probe.get("foreign_keys") or []),
            destination_check_constraints=list(dest_probe.get("check_constraints") or []),
            # D139: an existing DynamoDB table's HASH/RANGE contract. Without
            # it g6 refused every run into a table DataFlow had created.
            destination_dynamo_key_schema=list(dest_probe.get("dynamo_key_schema") or []),
            destination_dynamo_index_attributes=dict(
                dest_probe.get("dynamo_index_attributes") or {}
            ),
            destination_config=with_fk_route_option(
                dest_probe.get("_probe_cfg"), foreign_keys
            ),
            fk_risk_acknowledged=bool(fk_risk_acknowledged),
            source_kind=source_kind or "database",
            source_format=src_db_type,
            source_table=src_table,
            source_connector_id=str(src_conn.get("id") or ""),
            source_config=source_config,
            confidence_threshold=confidence_threshold_for_mode(validation_mode),
            # An MCP request has a client timeout (-32001). The population walk
            # behind g3f read every row of the source on this thread — 148 s for
            # 200k Oracle rows (D145). Studio's budget applies here too: rows
            # past it stay unproven (PARTIAL) and write-time checks still bind.
            # ...and never past the tool's own deadline less what the gates
            # after it still need (D187): the scan stops PARTIAL instead.
            fit_scan_seconds=step_seconds(
                STUDIO_FIT_SCAN_SECONDS, reserve=_AFTER_FIT_SCAN_RESERVE_SECONDS
            ),
            # Key-addressed destinations (Mongo, Redis, vector stores) refuse a
            # write they cannot address. Studio carries the key on a stream
            # contract; the Pilot has no Map screen to fill one in, so without
            # this the gate asked the operator to set a key the source catalog
            # had already declared.
            contract_primary_key=source_primary_key or None,
            source_filter=source_filter or None,
            stream_contracts=list(stream_contracts or []),
            compliance_acknowledged=bool(pii_ack),
            ddl_changes_acknowledged=bool(ddl_ack),
            acknowledgment_actor=(pii_ack or ddl_ack or {}).get("approved_by", ""),
            acknowledgment_reason=(pii_ack or ddl_ack or {}).get("reason", ""),
            schema_drift_acknowledged=bool(schema_drift_acknowledged),
            source_population_counted=population_counted,
            # The population walk is shaped by the same recipe Execute runs.
            shape_recipe=shape_recipe,
            rows_are_population=(
                (source_read_mode or "").strip().lower() in {"query", "procedure"}
                and not sample_rows
            ),
            population_rows=(
                []
                if (source_read_mode or "").strip().lower() in {"query", "procedure"}
                and not sample_rows
                else None
            ),
        )
        result = apply_policy_gates(
            result,
            policy_gates,
            validation_mode=validation_mode,
            destination_db_type=dest_db_type,
        )
        result = save_preflight_run(
            result,
            source_label=f"{src_conn.get('name')}.{src_table}",
            dest_label=f"{dst_conn.get('name')}.{dst_table}",
            validation_mode=validation_mode,
            route=f"{src_conn.get('type')}->{dst_conn.get('type')}",
        )
        from services.staged_preflight import (
            destination_schema_version,
            preflight_input_fingerprint,
            remember_staged_preflight,
        )

        remember_staged_preflight(
            str(result.get("run_id") or ""),
            preflight_input_fingerprint(
                source_connector_id=str(src_conn.get("id") or ""),
                source_table=src_table,
                source_schema=str(src_conn.get("schema") or ""),
                source_database=str(src_conn.get("database") or ""),
                source_format=src_db_type,
                source_extra=source_config if isinstance(source_config, dict) else {},
                destination_connector_id=str(dst_conn.get("id") or ""),
                destination_table=dst_table,
                destination_schema=str(dst_conn.get("schema") or ""),
                destination_database=str(dst_conn.get("database") or ""),
                destination_db_type=dest_db_type,
                destination_extra=dst_conn.get("extra") if isinstance(dst_conn.get("extra"), dict) else {},
                mappings=mappings,
                sync_mode=mode,
                schema_policy=schema_policy,
                validation_mode=validation_mode,
                source_filter=source_filter,
                shape_recipe=shape_recipe,
                stream_contracts=list(stream_contracts or []),
                compliance_acknowledged=bool(pii_ack),
                schema_drift_acknowledged=bool(schema_drift_acknowledged),
                fk_risk_acknowledged=bool(fk_risk_acknowledged),
                ddl_changes_acknowledged=bool(ddl_ack),
                acknowledgment_actor=(pii_ack or ddl_ack or {}).get("approved_by", ""),
                acknowledgment_reason=(pii_ack or ddl_ack or {}).get("reason", ""),
            ),
            result,
            # The table staging checked, so the version is that table's
            # shape and not "" (no table: never reusable, D308 round 7).
            schema_version=destination_schema_version(
                {**dst_conn, "table": dst_table} if isinstance(dst_conn, dict) else dst_conn
            ),
        )
    except Exception as exc:
        _LOG.warning("preflight failed: %s", exc, exc_info=True)
        # A preflight that could not run is never reported as a pass.
        return {
            "passed": False,
            "error": str(exc),
            "gates": [],
            "blockers": [{"id": "preflight", "message": f"Preflight could not run: {exc}"}],
        }

    # Confirm is gated on the proof bundle's transfer_decision, so the slim
    # projection has to carry it. Dropping it did not make Confirm stricter, it
    # made the decision unreadable: _transfer_decision saw nothing and every run
    # fell back to "review", so no Pilot transfer could ever be confirmed however
    # clean it was. Only the decision travels; the rest of the bundle stays out
    # of the chat payload.
    proof_bundle = result.get("proof_bundle")
    decision = (
        (proof_bundle or {}).get("transfer_decision")
        if isinstance(proof_bundle, dict)
        else None
    )
    # The width narrowings Validate proved travel too: staging stamps them on
    # the run's mappings so Execute agrees with this verdict.
    accepted_widths = (
        (proof_bundle or {}).get("accepted_width_narrowings")
        if isinstance(proof_bundle, dict)
        else None
    )
    return {
        "run_id": result.get("run_id"),
        "passed": bool(result.get("passed")),
        "readiness_score": result.get("readiness_score"),
        "passed_count": result.get("passed_count"),
        "total_gates": result.get("total_gates"),
        "gates": [
            {"id": g.get("id"), "status": g.get("status"), "message": g.get("message")}
            for g in (result.get("gates") or [])
        ],
        "blockers": [
            {
                "id": b.get("id") or b.get("gate_id"),
                "message": b.get("message"),
                # Only the fix travels from the details blob: without it the chat
                # refusal names a problem and no way out of it.
                "details": {
                    "recommended_fix": ((b.get("details") or {}).get("recommended_fix") or ""),
                    # The gate summary is "1 type coercion issue(s)". The issue
                    # sentence names the column; the sample reason names the value.
                    "issues": _preflight_issue_lines(b.get("details") or {}),
                },
                # The options the gate offers (e.g. g3o's signed "Create note as
                # NULL-able"), so the operator can name one in risk_acceptance.
                "suggested_actions": list(
                    b.get("suggested_actions")
                    or (b.get("details") or {}).get("suggested_actions")
                    or []
                ),
            }
            for b in (result.get("blockers") or [])
        ][:10],
        "warnings": (result.get("warnings") or [])[:10],
        **({"mirror_delete": result["mirror_delete"]} if result.get("mirror_delete") else {}),
        # A guessed file encoding travels so staging can show it (round 10).
        **({"source_encoding": result["source_encoding"]} if result.get("source_encoding") else {}),
        "proof_bundle": {
            **({"transfer_decision": decision} if isinstance(decision, dict) else {}),
            **(
                {"accepted_width_narrowings": dict(accepted_widths)}
                if isinstance(accepted_widths, dict) and accepted_widths
                else {}
            ),
        },
        # How the source volume G7 sized from was measured: "exact" COUNT(*),
        # "catalog_estimate" when the count did not fit its step budget, or
        # "sample" (D187).
        "source_row_count": row_count,
        "source_row_count_basis": row_count_basis,
    }


def _stamp_callable_source_config(
    source_config: dict[str, Any],
    callable_plan: dict[str, Any] | None,
) -> dict[str, Any]:
    """Put CALL/SELECT fields on the preflight/execute source cfg."""
    cfg = dict(source_config or {})
    # ``endpoint_to_dict`` carries the driver as ``format``. The SQL URL
    # builder and the procedure dialect both read ``type``.
    if not str(cfg.get("type") or "").strip():
        driver = str(cfg.get("format") or cfg.get("db_type") or "").strip()
        if driver:
            cfg["type"] = driver
    if not callable_plan:
        return cfg
    extra = dict(cfg.get("extra") or {}) if isinstance(cfg.get("extra"), dict) else {}
    extra["source_read_mode"] = callable_plan["mode"]
    if callable_plan["mode"] == "procedure":
        extra["procedure_call"] = callable_plan["text"]
        cfg["procedure_call"] = callable_plan["text"]
    else:
        extra["source_query"] = callable_plan["text"]
        cfg["source_query"] = callable_plan["text"]
    extra["procedure_params"] = callable_plan.get("params") or {}
    cfg["source_read_mode"] = callable_plan["mode"]
    cfg["procedure_params"] = extra["procedure_params"]
    cfg["extra"] = extra
    return cfg


def _peek_callable_source(conn: dict[str, Any], plan: dict[str, Any]) -> dict[str, Any]:
    """Execute CALL/SELECT once for schema — never introspect a colliding table."""
    from services.procedure_source import close_callable_spool, read_callable_batch
    from src.transfer.models import endpoint_to_dict

    from .schema_tools import _endpoint_from_connector

    endpoint = _endpoint_from_connector(conn, table=str(plan.get("stream_name") or ""))
    cfg = _stamp_callable_source_config(endpoint_to_dict(endpoint), plan)
    try:
        batch = read_callable_batch(cfg, offset=0, limit=50, peek=True)
    finally:
        close_callable_spool()
    headers = list(batch.headers or [])
    if not headers:
        raise ValueError("Procedure extract returned no columns")
    sample_rows: list[dict[str, Any]] = []
    for row in batch.rows or []:
        if isinstance(row, dict):
            sample_rows.append(dict(row))
        else:
            sample_rows.append(
                {
                    headers[i]: (row[i] if i < len(row) else "")
                    for i in range(len(headers))
                }
            )
    schema = {}
    meta = getattr(batch, "meta", None) or {}
    native = meta.get("native_types") if isinstance(meta, dict) else {}
    if isinstance(native, dict):
        schema = {str(k): str(v) for k, v in native.items()}
    columns = [
        {
            "name": h,
            "inferred_type": schema.get(h, "VARCHAR"),
            "nullable": True,
        }
        for h in headers
    ]
    return {
        "ok": True,
        "columns": columns,
        "schema": schema,
        "db_type": str(conn.get("type") or conn.get("format") or ""),
        "cfg": cfg,
        "endpoint": endpoint,
        "sample_rows": sample_rows,
        "error": "",
        "raw": {},
    }


def _endpoint_dict(endpoint: Any) -> dict[str, Any]:
    """Serialise an endpoint the way the engine hands it to preflight."""
    if endpoint is None:
        return {}
    try:
        from src.transfer.models import endpoint_to_dict

        return dict(endpoint_to_dict(endpoint) or {})
    except Exception as exc:
        _LOG.info("endpoint serialisation unavailable: %s", exc)
        return {}


#: Longest a plan spends on an exact COUNT(*) before it sizes from the
#: catalog estimate instead (D187). The estimate is labelled, never exact.
ROW_COUNT_STEP_SECONDS = 8.0

#: What the gates after the population fit scan (uniqueness probe, save) keep.
_AFTER_FIT_SCAN_RESERVE_SECONDS = 14.0


def _bounded_row_count(conn: dict[str, Any], table: str) -> tuple[int | None, str]:
    """``(rows, basis)``: an exact COUNT(*) within its step budget, else the
    catalog estimate (``basis="catalog_estimate"``), else ``(None, "")``."""
    run = bounded_step(
        f"counting rows in source table {table}",
        lambda: _exact_row_count(conn, table),
        seconds=ROW_COUNT_STEP_SECONDS,
        conn=conn,
        role="source",
    )
    if not run.timed_out and run.error is None and run.value is not None:
        return int(run.value), "exact"
    from .aggregate_tools import _estimate_table_row_counts

    estimate = _estimate_table_row_counts(conn, [table]).get(table)
    if estimate is not None and estimate >= 0:
        return int(estimate), "catalog_estimate"
    return None, ""


def _exact_row_count(conn: dict[str, Any], table: str) -> int | None:
    """Server-side COUNT(*) through the shared aggregation engine."""
    from .aggregate_tools import aggregate_connector_data

    try:
        res = aggregate_connector_data(
            connector_id=str(conn.get("id") or ""),
            table=table,
            metric="count",
        )
        if res.success:
            return int((res.output or {}).get("value") or 0)
    except Exception as exc:
        _LOG.info("row count unavailable for %s: %s", table, exc)
    return None


def _sample_rows(conn: dict[str, Any], table: str, limit: int = 50) -> list[dict[str, Any]]:
    """Real source rows for the sampling gates — never synthesised.

    G5 dry-run and G9 integrity judge actual values. Feeding them invented rows
    would turn preflight into theatre, so an unavailable sample yields an empty
    list and lets those gates report SKIP honestly.
    """
    from connectors.header_union import SCHEMALESS_SOURCE_TYPES
    from services.preflight_sample import PREVIEW_UNFAITHFUL_SOURCE_TYPES, engine_sample_rows
    from src.transfer.connector_capabilities import resolve_driver_type

    from .query_tools import sample_connector_object

    # A document store's preview is its raw JSON; Execute reads it through the
    # reader, which stamps a BSON date as the UTC instant it is. Judging the
    # preview's zoneless text refused the instant carrier ("TIMESTAMPTZ refuses
    # naive wall-clock") for a column Execute loads cleanly (D147). A MySQL
    # TIMESTAMP is the same case: the reader attaches UTC, the raw preview query
    # returns its digits naive, and a CDC plan has no table walk to correct it
    # (D171). The gates judge the rows Execute will read.
    if resolve_driver_type(str(conn.get("type") or "")) in (
        SCHEMALESS_SOURCE_TYPES | PREVIEW_UNFAITHFUL_SOURCE_TYPES
    ):
        read = engine_sample_rows(
            source_kind="database",
            source_format=str(conn.get("type") or ""),
            source_connector_id=str(conn.get("id") or ""),
            source_table=table,
            limit=limit,
        ).rows
        if read:
            return read
    try:
        res = sample_connector_object(
            connector_id=str(conn.get("id") or ""),
            table=table,
            limit=limit,
            analyze=False,
            # Every sampled row, not the 25-row display preview (D189).
            full_rows=True,
        )
        if res.success:
            rows = list((res.output or {}).get("rows") or [])
            if rows:
                return rows
        else:
            _LOG.warning("preview sampler failed for %s: %s", table, res.error)
    except Exception as exc:
        _LOG.warning("preview sampler failed for %s: %s", table, exc)
    # The query sampler and the Execute reader are different paths; a failure
    # in the first must not leave Map and Gate-8 judging no rows.
    return engine_sample_rows(
        source_kind="database",
        source_format=str(conn.get("type") or ""),
        source_connector_id=str(conn.get("id") or ""),
        source_table=table,
        limit=limit,
    ).rows


def _require_signed_flag(contract_id: str, require_signed_contract: Any) -> bool:
    """Selecting a contract defaults require-signed the same way Studio does."""
    cid = str(contract_id or "").strip()
    if require_signed_contract is None:
        return bool(cid)
    if isinstance(require_signed_contract, str):
        return require_signed_contract.strip().lower() in {"1", "true", "yes", "on"}
    return bool(require_signed_contract)


def _preview_bound_contract(
    contract_id: str = "",
    require_signed_contract: Any = None,
) -> dict[str, Any]:
    """Read-only bind for plan_transfer. Never invents. Never raises.

    OPEN / unsigned / missing still appear so the operator can see why Confirm
    would refuse. Staging uses ``_stage_bound_contract`` instead.
    """
    cid = str(contract_id or "").strip()
    require = _require_signed_flag(cid, require_signed_contract)
    from services.contract_store import bound_contract_preview, contract_visible, get_contract_store

    preview = bound_contract_preview(cid, require_signed=require)
    if not cid:
        return preview
    contract = get_contract_store().get_contract(cid)
    if contract is not None and not contract_visible(contract):
        contract = None  # another workspace's contract does not exist here
    preview["contract_status"] = (
        str(getattr(contract.status, "value", contract.status)).upper()
        if contract is not None
        else "not_found"
    )
    return preview


def _plan_contract_refusal(
    contract_id: str = "",
    require_signed_contract: Any = None,
    *,
    source_format: str = "",
    destination_format: str = "",
    column_types: dict[str, str] | None = None,
) -> str:
    """Why Confirm would refuse this contract bind; ``""`` when it would not.

    Same bind check as staging (QA MX3-02) plus the contract's route/schema
    compatibility the engine enforces after Confirm (QA MX3-18).
    """
    try:
        _stage_bound_contract(contract_id, require_signed_contract)
    except ValueError as exc:
        _LOG.warning("plan_transfer: contract bind %r refused: %s", contract_id, exc)
        return str(exc)
    if not str(contract_id or "").strip():
        return ""
    from src.transfer.contract_engine import contract_route_refusal

    return contract_route_refusal(
        contract_id,
        source_format=source_format,
        destination_format=destination_format,
        column_types=column_types,
    )


def _block_plan_on_contract(preflight: dict[str, Any], refusal: str) -> dict[str, Any]:
    """Turn the plan's verdict into block for a contract bind Confirm refuses."""
    out = dict(preflight)
    bundle = dict(out.get("proof_bundle") or {})
    bundle["transfer_decision"] = {
        **dict(bundle.get("transfer_decision") or {}),
        "decision": "block",
        "reason": refusal,
    }
    out["proof_bundle"] = bundle
    out["blockers"] = [
        *(out.get("blockers") or []),
        {
            "id": "contract_bind",
            "severity": "block",
            "message": refusal,
            "fix": (
                "Bind a SIGNED contract that matches this route, re-sign the "
                "contract, or turn off require_signed_contract."
            ),
        },
    ]
    return out


def _stage_bound_contract(
    contract_id: str = "",
    require_signed_contract: Any = None,
) -> dict[str, Any]:
    """Fail-closed SIGNED bind at Pilot staging. Empty id leaves enforce unset.

    Selecting a contract defaults ``require_signed`` the same way Studio and
    ScheduleForm do. Confirm is not offered for an unsigned bind.
    """
    cid = str(contract_id or "").strip()
    require = _require_signed_flag(cid, require_signed_contract)
    from services.contract_store import assert_contract_breaker_allows, bound_contract_preview
    from services.schedule_store import assert_signed_contract

    assert_signed_contract(cid, require_signed=require)
    if cid:
        assert_contract_breaker_allows(cid)
    return bound_contract_preview(cid, require_signed=require)


@_share_catalog_reads
def start_transfer(
    source_connector_id: str = "",
    source_connector_name: str = "",
    source_table: str = "",
    dest_connector_id: str = "",
    dest_connector_name: str = "",
    dest_table: str = "",
    sync_mode: str = "",
    schema_policy: str = "manual_review",
    validation_mode: str = "balanced",
    limit: int = 0,
    source_timezone: str = "",
    source_read_mode: str = "",
    procedure_call: str = "",
    source_query: str = "",
    procedure_params: Any = None,
    contract_id: str = "",
    require_signed_contract: Any = None,
    source_filter: dict[str, Any] | None = None,
    upsert_key: str = "",
    primary_key: str = "",
    dedupe_key: str = "",
    dedupe_key_equality: str = "",
    transform_recipe_id: str = "",
    transform_recipe_version: int = 0,
    transform_recipe_version_mode: str = "pin",
    transform_recipe_params: dict[str, Any] | None = None,
    cursor_column: str = "",
    cursor_semantics: str = "",
    cursor_lookback_days: int = 0,
    rule_questions: list[str] | None = None,
    applied_rules: list[str] | None = None,
    cadence: str = "",
    all_tables: bool = False,
    risk_acceptance: dict[str, Any] | None = None,
    pii_acknowledgement: dict[str, Any] | None = None,
    column_transforms: dict[str, Any] | None = None,
    schema_drift_acknowledged: bool = False,
    shared_destination_acknowledged: bool = False,
    ddl_acknowledgement: dict[str, Any] | None = None,
    vector_layout: str = "",
    delete_mode: str = "",
    foreign_keys: str = "",
    fk_risk_acknowledged: bool = False,
):
    """Stage a transfer for explicit Confirm. This never moves data by itself."""
    tool = "start_transfer"
    from services.planned_dedupe import PlannedDedupeUnresolved, dedupe_for_start

    # The plan already named the key. A start that does not repeat it still
    # collapses on that key (DW-D402). An explicit key, or a different mode,
    # is the caller's own decision.
    asked_sync_mode = sync_mode
    try:
        planned_key, planned_equality, planned_mode = dedupe_for_start(
            source_connector_id=source_connector_id,
            source_connector_name=source_connector_name,
            source_table=source_table,
            dest_connector_id=dest_connector_id,
            dest_connector_name=dest_connector_name,
            dest_table=dest_table,
            sync_mode=sync_mode,
            dedupe_key=dedupe_key,
            dedupe_key_equality=dedupe_key_equality,
        )
    except PlannedDedupeUnresolved as exc:
        return _tool_result(tool, success=False, error=str(exc))
    inherited_sync_mode = ""
    inherited_dedupe_key = ""
    if not str(dedupe_key or "").strip() and planned_key:
        dedupe_key = planned_key
        inherited_dedupe_key = planned_key
        if not str(dedupe_key_equality or "").strip():
            dedupe_key_equality = planned_equality
        if not str(asked_sync_mode or "").strip() and planned_mode:
            sync_mode = planned_mode
            inherited_sync_mode = planned_mode
    planned = plan_transfer(
        source_connector_id=source_connector_id,
        source_connector_name=source_connector_name,
        source_table=source_table,
        dest_connector_id=dest_connector_id,
        dest_connector_name=dest_connector_name,
        dest_table=dest_table,
        sync_mode=sync_mode,
        schema_policy=schema_policy,
        validation_mode=validation_mode,
        source_timezone=source_timezone,
        source_read_mode=source_read_mode,
        procedure_call=procedure_call,
        source_query=source_query,
        procedure_params=procedure_params,
        source_filter=source_filter,
        upsert_key=upsert_key or primary_key,
        primary_key=primary_key,
        dedupe_key=dedupe_key,
        dedupe_key_equality=dedupe_key_equality,
        transform_recipe_id=transform_recipe_id,
        transform_recipe_version=transform_recipe_version,
        transform_recipe_version_mode=transform_recipe_version_mode,
        transform_recipe_params=transform_recipe_params,
        cursor_column=cursor_column,
        cursor_semantics=cursor_semantics,
        cursor_lookback_days=cursor_lookback_days,
        rule_questions=rule_questions,
        applied_rules=applied_rules,
        cadence=cadence,
        all_tables=all_tables,
        risk_acceptance=risk_acceptance,
        pii_acknowledgement=pii_acknowledgement,
        column_transforms=column_transforms,
        schema_drift_acknowledged=schema_drift_acknowledged,
        ddl_acknowledgement=ddl_acknowledgement,
        vector_layout=vector_layout,
        delete_mode=delete_mode,
        foreign_keys=foreign_keys,
        fk_risk_acknowledged=fk_risk_acknowledged,
        # The plan evaluates the bound contract against this route (QA MX3-18).
        contract_id=contract_id,
        require_signed_contract=require_signed_contract,
    )
    if not planned.success:
        return _tool_result(tool, success=False, error=planned.error)

    plan = planned.output or {}
    # plan_transfer refuses this too. Checking again here means a caller that
    # reaches start without that plan gate still cannot stage the raw name
    # (R4-D10). The writer would otherwise create a different spelling.
    from connectors.sql_identifiers import unsafe_destination_identifier_reason

    staged_dest = plan.get("destination") if isinstance(plan.get("destination"), dict) else {}
    ident_err = unsafe_destination_identifier_reason(
        str(staged_dest.get("type") or ""),
        str(staged_dest.get("table") or dest_table or ""),
    )
    if ident_err:
        return _tool_result(tool, success=False, error=ident_err)

    preflight = plan.get("preflight") or {}
    if not _is_execute_cleared(preflight):
        decision = _transfer_decision(preflight) or ("blocked" if not preflight.get("passed") else "review")
        blockers = preflight.get("blockers") or []
        if not preflight.get("passed"):
            # A refusal without the exit is the dead end operators write in about:
            # the engine already resolved the fix per root cause, so it travels
            # with the refusal instead of staying in a payload nobody reads.
            # UX-19: named by the same reconciled blockers the plan shows, and a
            # "remap" fix is not offered for types that were never read.
            from .transfer_answer import refusal_sentence, unread_conversions

            unread = bool(unread_conversions(plan))
            fixes = "; ".join(
                fix
                for fix in (
                    str((b.get("details") or {}).get("recommended_fix") or "").strip()
                    for b in blockers[:4]
                    if not (unread and "fidelity" in str(b.get("id") or ""))
                )
                if fix
            )
            if unread:
                fixes = "; ".join(filter(None, [
                    "check the destination table name and the connection's grants so its columns can be read, "
                    "then re-run Validate",
                    fixes,
                ]))
            err = (
                refusal_sentence(plan, preflight)
                + (f" (run {preflight.get('run_id')})." if preflight.get("run_id") else ".")
                + (f" To proceed: {fixes}" if fixes else "")
            )
        elif str(preflight.get("run_id") or "").startswith("pf_local_"):
            err = (
                "Local / browser-only preflight cannot unlock Confirm — "
                "re-run Validate against the API until decision is approve."
            )
        else:
            reason = str(
                ((preflight.get("proof_bundle") or {}).get("transfer_decision") or {}).get("reason")
                or ""
            ).strip()
            err = (
                f"Preflight is {decision}-grade, not approve — Confirm is blocked "
                "until Studio Execute would unlock "
                + (f"(run {preflight.get('run_id')})." if preflight.get("run_id") else ".")
                + (f" Reason: {reason}" if reason else "")
            )
        return _tool_result(
            tool,
            success=False,
            output={**plan, "action": "plan_transfer"},
            error=err,
        )

    source = plan["source"]
    destination = plan["destination"]
    engine_mappings = plan.get("engine_mappings") or []
    if not engine_mappings:
        return _tool_result(
            tool,
            success=False,
            error="No column mapping was produced, so there is nothing safe to run.",
        )
    payload = {
        "source": {
            "kind": "database",
            # ``format`` is what tells the engine this is a database read; without
            # it the run falls through to the file path and finds no records.
            "format": source.get("type") or "",
            "connector_id": source["connector_id"],
            "schema": source.get("schema") or "",
            "table": source["table"],
            "source_read_mode": source.get("source_read_mode") or "table",
            "procedure_call": source.get("procedure_call") or "",
            "source_query": source.get("source_query") or "",
            "procedure_params": source.get("procedure_params") or {},
        },
        "destination": {
            "kind": "database",
            "format": destination.get("type") or "",
            "connector_id": destination["connector_id"],
            "schema": destination.get("schema") or "",
            "table": destination["table"],
            # D209: the job builds the layout the plan showed; the FK route
            # option rides the same destination options.
            **(
                {
                    "extra": {
                        k: destination[k]
                        for k in ("vector_layout", "foreign_keys_mode")
                        if destination.get(k)
                    }
                }
                if destination.get("vector_layout") or destination.get("foreign_keys_mode")
                else {}
            ),
        },
        "fk_risk_acknowledged": bool(plan.get("fk_risk_acknowledged")),
        "mappings": engine_mappings,
        "column_types": plan.get("column_types") or {},
        "sync_mode": plan.get("sync_mode"),
        "schema_policy": plan.get("schema_policy"),
        "validation_mode": plan.get("validation_mode"),
        "limit": max(0, int(limit or 0)),
        # Row rules the operator stated: the run must carry them, or the rows it
        # writes are not the rows that were asked for.
        "source_filter": plan.get("source_filter") or {},
        "stream_contracts": plan.get("stream_contracts") or [],
        # A multi-step column transform is a recipe: Confirm must run the one
        # Validate approved, under its hash.
        "shape_recipe": plan.get("shape_recipe") or {},
        "approved_shape_recipe_hash": plan.get("approved_shape_recipe_hash") or "",
        "transform_recipe_id": plan.get("transform_recipe_id") or "",
        "transform_recipe_version": int(plan.get("transform_recipe_version") or 0),
        "transform_recipe_version_mode": plan.get("transform_recipe_version_mode") or "pin",
        "transform_recipe_params": plan.get("transform_recipe_params") or {},
        # Chat can never turn the gates off.
        "skip_preflight": False,
        "preflight_run_id": preflight.get("run_id"),
        "schema_drift_acknowledged": bool(schema_drift_acknowledged),
    }
    if plan.get("in_file_dedupe") == "keep_last":
        for side in ("source", "destination"):
            extra = dict((payload[side].get("extra") or {}))
            extra["in_file_dedupe"] = "keep_last"
            if str(plan.get("dedupe_key") or "").strip():
                extra["dedupe_key"] = str(plan.get("dedupe_key") or "").strip()
            if plan.get("dedupe_key_equality"):
                extra["dedupe_key_equality"] = str(plan["dedupe_key_equality"])
            payload[side]["extra"] = extra
    pii_ack = _pii_acknowledgement(pii_acknowledgement)
    if pii_ack:
        # Execute re-runs Validate: the same ack and its trail ride on the job.
        payload["compliance_acknowledged"] = True
        payload["acknowledgment_actor"] = pii_ack["approved_by"]
        payload["acknowledgment_reason"] = pii_ack["reason"]
    ddl_ack = _ddl_acknowledgement(ddl_acknowledgement)
    if ddl_ack:
        # Execute re-runs Validate and the writer gates the index on this
        # approval (D101): the disclosed DDL and who approved it ride on the job.
        payload["ddl_changes_acknowledged"] = True
        payload.setdefault("acknowledgment_actor", ddl_ack["approved_by"])
        payload.setdefault("acknowledgment_reason", ddl_ack["reason"])
    if payload.get("schema_drift_acknowledged"):
        # Studio requires a signed reason. MCP sends the boolean alone.
        # Confirm and the job record still name who accepted the drift.
        if not str(payload.get("acknowledgment_actor") or "").strip():
            payload["acknowledgment_actor"] = "operator"
        if not str(payload.get("acknowledgment_reason") or "").strip():
            payload["acknowledgment_reason"] = "Accept drift for this run"
    try:
        bound = _stage_bound_contract(contract_id, require_signed_contract)
    except ValueError as exc:
        return _tool_result(tool, success=False, error=str(exc))
    payload.update(bound)
    # Belt-and-suspenders: ignore any injected/mutated skip even if schema drifts.
    payload["skip_preflight"] = False  # hard deny - Pilot never bypasses Validate
    preview = {
        "source": f"{source['connector_name']}.{source['table']}",
        "destination": f"{destination['connector_name']}.{destination['table']}",
        "sync_mode": plan.get("sync_mode"),
        "source_read_mode": source.get("source_read_mode") or "table",
        "procedure_call": source.get("procedure_call") or "",
        "source_query": source.get("source_query") or "",
        "mapped_columns": plan.get("mapped_count"),
        "unmapped_source_columns": plan.get("unmapped_source_columns"),
        "lossy_conversions": len(plan.get("lossy_conversions") or []),
        "destination_table_exists": destination.get("table_exists"),
        "preflight_run_id": preflight.get("run_id"),
        "readiness_score": preflight.get("readiness_score"),
        "validation_mode": plan.get("validation_mode"),
        "schema_policy": plan.get("schema_policy"),
    }
    stored_as_text = _stored_as_text(
        list(plan.get("engine_mappings") or plan.get("mappings") or []),
        str(destination.get("type") or ""),
    )
    if stored_as_text:
        preview["stored_as_text"] = stored_as_text
    if pii_ack:
        preview["pii_acknowledgement"] = dict(pii_ack)
    rules_preview = plan.get("data_rules") or {}
    if rules_preview.get("row_filter"):
        preview["row_filter"] = rules_preview["row_filter"]
    if rules_preview.get("upsert_key"):
        preview["upsert_key"] = rules_preview["upsert_key"]
    if rules_preview.get("cursor_column"):
        preview["cursor_column"] = rules_preview["cursor_column"]
    if rules_preview.get("cursor_semantics"):
        preview["cursor_semantics"] = rules_preview["cursor_semantics"]
    if rules_preview.get("cursor_inferred"):
        col = rules_preview.get("cursor_column") or "the watermark"
        preview["cursor_inferred"] = True
        preview["cursor_assumption"] = (
            f"{col} is the only modification-timestamp column on the source, "
            "so this incremental upsert advances on it as modification_timestamp. "
            "That assumes the source maintains the column on every change. "
            "Pass cursor_column and cursor_semantics to choose a different watermark."
        )
    if inherited_dedupe_key:
        preview["dedupe_key_inherited"] = inherited_dedupe_key
        preview["dedupe_key_scope"] = (
            "This key was remembered from the last plan on this volume and "
            "expires 24 hours after that plan. It is not shared with other "
            "replicas. A run more than 24 hours later does not dedupe unless "
            "dedupe_key or plan_id is sent."
        )
    if inherited_sync_mode:
        preview["sync_mode_inherited"] = inherited_sync_mode
        preview["sync_mode"] = inherited_sync_mode
    if payload.get("limit"):
        preview["row_limit"] = payload["limit"]
    if rules_preview.get("cadence_not_scheduled"):
        # Said plainly in the confirm preview: this run is one-off. Nothing here
        # creates the schedule the operator asked for.
        preview["cadence_not_scheduled"] = rules_preview["cadence_not_scheduled"]
    if bound.get("contract_id"):
        preview["contract_id"] = bound["contract_id"]
        preview["require_signed_contract"] = bound["require_signed_contract"]
        preview["enforce_contract"] = True
        if bound.get("breaker_state"):
            preview["breaker_state"] = bound["breaker_state"]

    from .ack_ledger import get_ack_ledger, stamp_caller_workspace

    payload = stamp_caller_workspace(payload)
    _align_confirmed_preflight(payload)
    ack_id = get_ack_ledger().put(
        kind="start_transfer",
        payload=payload,
        preview=preview,
    )
    overwrite = plan.get("sync_mode") == "full_refresh_overwrite"
    label = (
        f"Transfer {preview['source']} → {preview['destination']} "
        f"({plan.get('sync_mode')})"
    )
    return _tool_result(
        tool,
        success=True,
        output={
            "action": "start_transfer",
            "label": label,
            "risk": "mutate",
            "requires_confirm": True,
            "ack_id": ack_id,
            "preview": preview,
            "destructive": overwrite,
            # The full mapping now lives in the ledger; the chat payload keeps
            # only what the operator needs to read before confirming.
            "plan": {k: v for k, v in plan.items() if k != "engine_mappings"},
        },
    )
