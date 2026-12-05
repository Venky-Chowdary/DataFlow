from __future__ import annotations

import json
import logging
import tempfile
import time
from typing import Any, Callable

from preflight.constants import (
    is_schemaless_dest,
    non_sql_write_kind,
    object_store_put_creates_key,
)
from preflight.models import (
    ColumnSchema,
    GateId,
    GateResult,
    GateStatus,
    PreflightContext,
)
from preflight.risk_contract import (
    mapping_is_lossy,
    mapping_is_structural_review,
    mapping_requires_risk_contract,
    mapping_risk_cleared,
)

GateFn = Callable[[PreflightContext], GateResult]


def _row_cell(row: Any, name: str, default: Any = "") -> Any:
    """Read ``name`` from a sample row, folding Oracle/Snowflake/DB2 keys.

    Peek headers are ``AMOUNT`` while Map source is ``amount``. ``row.get``
    then looks like an empty cell and G8 reports EMPTY_VALUE_NOT_NULLABLE.
    """
    if not isinstance(row, dict) or not name:
        return default
    try:
        from services.column_case import lookup_row_value

        return lookup_row_value(row, name, default)
    except Exception:
        return row.get(name, default)


def _source_column(ctx: PreflightContext, name: str) -> Any:
    cols = list(getattr(ctx.plan.source, "columns", None) or [])
    key = str(name or "")
    for col in cols:
        if str(getattr(col, "name", "") or "") == key:
            return col
    folded = key.casefold()
    hits = [
        col
        for col in cols
        if str(getattr(col, "name", "") or "").casefold() == folded
    ]
    return hits[0] if len(hits) == 1 else None


def _plan_keeps_last(ctx: Any) -> bool:
    plan = getattr(ctx, "plan", None)
    token = str(getattr(plan, "in_file_dedupe", "") or "")
    try:
        from services.primary_key import operator_collapses_in_file_duplicates

        return operator_collapses_in_file_duplicates(
            getattr(plan, "sync_mode", "") or "",
            token,
        )
    except Exception:
        return token.strip().lower().replace("-", "_") == "keep_last"


def _dedupe_key_targets(ctx: Any) -> list[str]:
    """The declared dedupe key as the mapped rows name it (target columns), or []."""
    plan = getattr(ctx, "plan", None)
    raw = str(getattr(plan, "dedupe_key", "") or "")
    keys = [part.strip() for part in raw.replace(";", ",").split(",") if part.strip()]
    if not keys:
        return []
    by_source: dict[str, str] = {}
    for m in getattr(plan, "mappings", None) or []:
        src, tgt = str(getattr(m, "source", "") or ""), str(getattr(m, "target", "") or "")
        if src and tgt:
            by_source.setdefault(src, tgt)
            by_source.setdefault(src.lower(), tgt)
    return [by_source.get(k) or by_source.get(k.lower()) or k for k in keys]


def _file_groups(rows: list[dict[str, Any]]) -> list[list[dict[str, Any]]]:
    """One group per file when the sample was tagged. Otherwise one batch."""
    tagged = any(isinstance(row, dict) and "_df_file" in row for row in rows)
    if not tagged:
        return [list(rows)]
    groups: dict[str, list[dict[str, Any]]] = {}
    order: list[str] = []
    for row in rows:
        tag = str(row.get("_df_file") or "") if isinstance(row, dict) else ""
        if tag not in groups:
            order.append(tag)
            groups[tag] = []
        groups[tag].append(row)
    return [groups[tag] for tag in order]


def _count_target_key_duplicates(
    rows: list[dict[str, Any]],
    key_column: str,
    *,
    keep_last: bool,
    in_scope,
    key_of,
) -> int:
    """Count repeated keys inside each file. A key shared only across files is last-wins."""
    duplicates = 0
    for group in _file_groups(rows):
        scan = group
        if keep_last and key_column:
            from services.duplicate_policy import collapse_keep_last

            scan, _dropped = collapse_keep_last(group, [key_column])
        seen: set[str] = set()
        for row in scan:
            if not in_scope(row):
                continue
            val = key_of(row)
            if val and val in seen:
                duplicates += 1
            if val:
                seen.add(str(val))
    return duplicates


def _risk_cleared(m: Any) -> bool:
    """Continue-policy Risk Contract only — boolean risk_acknowledged never clears."""
    return mapping_risk_cleared(m)


def _holds_out(mode: str, reason: str | None = None, *, record_batch: bool) -> bool:
    """The validation mode's holdout policy (``services.validation_mode_contract``).

    ``record_batch`` is required: balanced holds a numeric-cast or calendar
    refusal out only on a file. Without the policy module nothing is held out
    (fail closed).
    """
    try:
        from services.validation_mode_contract import mode_holds_out_refusal
    except ImportError:
        return False
    return mode_holds_out_refusal(mode, reason, record_batch=record_batch)


def _record_batch_source(ctx: Any) -> bool:
    try:
        from services.preflight_source_kind import source_is_record_batch
    except ImportError:
        return False
    return bool(source_is_record_batch(
        getattr(ctx.plan.source, "kind", ""), getattr(ctx.plan.source, "db_type", "")
    ))


def _probe_columns(ctx: Any) -> dict[str, dict]:
    try:
        return dict((ctx.coercion_report() or {}).get("by_source") or {})
    except Exception:  # noqa: BLE001 - no probe: no per-column verdict
        return {}


def _column_holdout(by_source: dict[str, dict], source: str, mode: str, *, record_batch: bool) -> str:
    """The probe's one per-column verdict (``holdout_kind``) — G3, G5 and G8 read it.

    A column the probe did not grade (no row in ``by_source``) falls back to the
    mode alone, as before: lenient holds its refusals out, nothing else does.
    """
    entry = by_source.get(source)
    if isinstance(entry, dict):
        return str(entry.get("holdout_kind") or "")
    return "cast_failure" if _holds_out(mode, record_batch=record_batch) else ""


def _probe_refused_columns(by_source: dict[str, dict]) -> set[str]:
    """Columns whose refused cells the mode's policy does NOT hold out (wrong mapping)."""
    return {
        str(source)
        for source, col in (by_source or {}).items()
        if isinstance(col, dict)
        and int(col.get("failed") or 0) > 0
        and col.get("severity") == "block"
        and not col.get("holdout_kind")
    }


def _line_names_column(line: Any, columns: set[str]) -> bool:
    """A dry-run / reconcile line about one of ``columns`` ("[row N ][holdout ]src→tgt: …")."""
    import re

    text = str(line)
    return any(re.search(rf"(?:^|\s){re.escape(col)}\s*(?:→|->)", text) for col in columns)


def _lines_name_columns(lines: list[Any], columns: set[str]) -> bool:
    return bool(columns) and any(_line_names_column(line, columns) for line in lines)


def _split_refused(lines: list[Any], refused: set[str]) -> tuple[list[Any], list[Any]]:
    """``(still_held, refused_lines)``: a holdout line about a probe-refused column
    is a refusal — a gate never says "will quarantine" for it (review)."""
    if not refused:
        return list(lines), []
    held = [line for line in lines if not _line_names_column(line, refused)]
    return held, [line for line in lines if _line_names_column(line, refused)]


def _mapping_contract_present(m: Any) -> bool:
    """A Risk Contract payload is present, verified or not.

    File loads quarantine a bad cell when the mapping has no contract. A
    present contract, including FAIL_JOB and a tampered signature, keeps the
    fail-closed disposition ``resolve_write_action_for_mapping`` already uses.
    """
    if isinstance(m, dict):
        raw = m.get("risk_contract") or m.get("riskContract")
    else:
        raw = getattr(m, "risk_contract", None)
    return isinstance(raw, dict)


def _document_instant_sample_truncation(
    ctx: Any, source: str, source_type: str, target_type: str, dest_kind: str
) -> Any:
    """First sample cell the document instant would truncate, else ``None``.

    The writer refuses that cell; naming it here keeps Validate from passing a
    run whose rows the write then quarantines.
    """
    try:
        from services.document_instant import (
            cell_exceeds_document_instant,
            is_document_instant_token,
        )
        from services.type_system import (
            LOGICAL_DATE,
            LOGICAL_DATETIME,
            normalize_logical_type,
        )
    except ImportError:  # pragma: no cover — standalone package
        return None
    if not is_document_instant_token(dest_kind, target_type):
        return None
    if normalize_logical_type(source_type) not in {LOGICAL_DATE, LOGICAL_DATETIME}:
        return None
    for row in getattr(ctx, "sample_rows", None) or []:
        value = row.get(source) if isinstance(row, dict) else None
        if value is not None and cell_exceeds_document_instant(value):
            return value
    return None


def _dest_accepts_empty_string(dest_type: str) -> bool:
    """True when ``''`` is a present NOT NULL value, not SQL NULL invent.

    ``note_empty TEXT NOT NULL`` / ``VARCHAR(n) NOT NULL`` must keep empty
    string identity. Numeric/date/bool empty string is still NULL invent.
    """
    try:
        from services.type_system import LOGICAL_STRING, LOGICAL_TEXT, normalize_logical_type

        return normalize_logical_type(dest_type) in {LOGICAL_STRING, LOGICAL_TEXT}
    except ImportError:  # pragma: no cover — standalone package
        text = (dest_type or "").upper().split("COLLATE", 1)[0]
        return any(
            tok in text
            for tok in ("TEXT", "VARCHAR", "CHAR", "CLOB", "STRING", "NVARCHAR", "NTEXT")
        ) and "INTERVAL" not in text


def _sample_is_sql_null_for_not_null(val: Any, dest_type: str) -> bool:
    """G3 NOT NULL: reader-null only. Empty string stays a string value."""
    if val is None:
        return True
    try:
        from services.value_serializer import is_reader_null_cell

        if is_reader_null_cell(val):
            return True
    except ImportError:  # pragma: no cover — standalone package
        pass
    if isinstance(val, str) and val.strip() == "":
        return not _dest_accepts_empty_string(dest_type)
    return False

# Offline fallback when apps.api type_system cannot be imported (package-only).
# Hosted Validate must use is_lossy_coercion / is_precision_collapse_coercion.

def _effective_source_type(source_type: str, transform: str | None) -> str:
    """The source type an operator-declared zone makes true.

    Falls back to the declared type when the hosted type system is unavailable —
    this package runs standalone, and guessing here would be worse than leaving
    the stricter verdict in place.
    """
    try:
        from services.timezone_policy import effective_source_type
    except ImportError:  # pragma: no cover — standalone package
        return source_type
    return effective_source_type(source_type, transform)


LOSSY_COERCIONS = {
    ("VARCHAR", "INTEGER"),
    ("VARCHAR", "TIMESTAMP"),
    ("VARCHAR", "BOOLEAN"),
    ("TEXT", "DATE"),
    ("FLOAT", "INTEGER"),
    ("DOUBLE", "INTEGER"),
    ("REAL", "INTEGER"),
    ("DECIMAL", "INTEGER"),
    ("NUMERIC", "INTEGER"),
    ("NUMBER", "INTEGER"),
    ("TIMESTAMP", "DATE"),
    # IEEE / fixed-point — kept even when host type_system is unavailable.
    ("FLOAT", "DECIMAL"),
    ("DOUBLE", "DECIMAL"),
    ("REAL", "DECIMAL"),
    ("FLOAT", "NUMERIC"),
    ("DOUBLE", "NUMERIC"),
    ("DECIMAL", "FLOAT"),
    ("DECIMAL", "DOUBLE"),
    ("NUMERIC", "FLOAT"),
    ("INTEGER", "FLOAT"),
    ("INTEGER", "DOUBLE"),
    ("BIGINT", "FLOAT"),
    ("BIGINT", "DOUBLE"),
}


def evidence_scope(
    *,
    kind: str,
    sample_rows: int | None = None,
    available_rows: int | None = None,
    columns: int | None = None,
    coverage: str = "sample",
    note: str = "",
) -> dict[str, Any]:
    """Structured evidence scope for Validate gate cards (sample vs full vs pending)."""
    scope: dict[str, Any] = {
        "kind": kind,
        "coverage": coverage,  # full_schema | sample | full_selected | pending | n/a
    }
    if sample_rows is not None:
        scope["sample_rows"] = int(sample_rows)
    if available_rows is not None:
        scope["available_rows"] = int(available_rows)
    if columns is not None:
        scope["columns"] = int(columns)
    if note:
        scope["note"] = note
    return scope


def _first_sample_reason(issues_detail: list[dict]) -> str:
    """The first sampled cell's own refusal, for the gate headline.

    "1 type coercion issue(s)" alone hid the precise cause (a DST-gap wall
    clock, a BC date) behind a generic count (D52).
    """
    for detail in issues_detail or []:
        if not isinstance(detail, dict) or detail.get("severity") == "warn":
            continue
        for failure in detail.get("sample_failures") or []:
            if isinstance(failure, dict):
                reason = str(failure.get("reason") or "").strip()
            else:
                reason = str(failure or "").strip()
            if reason:
                col = str(detail.get("source") or "").strip()
                head = f"{col}: " if col else ""
                return f" — {head}{reason[:240]}"
    return ""


def _with_scope(details: dict[str, Any] | None, scope: dict[str, Any]) -> dict[str, Any]:
    out = dict(details or {})
    out["evidence_scope"] = scope
    return out


def gate_g1_source(ctx: PreflightContext) -> GateResult:
    start = time.perf_counter()
    src = ctx.plan.source
    cols = len(src.columns or [])
    est = int(getattr(src, "row_count_estimate", 0) or 0)
    scope = evidence_scope(
        kind="source_connectivity",
        columns=cols or None,
        available_rows=est or None,
        coverage="n/a",
        note="Connectivity / parse — not a full-table data scan",
    )
    if src.error:
        return _block(
            GateId.G1_SOURCE,
            f"Source error: {src.error}",
            start,
            _with_scope({}, scope),
        )
    if not src.connected and src.kind != "file":
        return _block(GateId.G1_SOURCE, "Source not connected", start, _with_scope({}, scope))
    if src.kind == "file" and not src.parseable:
        return _block(
            GateId.G1_SOURCE,
            "File not parseable or corrupt",
            start,
            _with_scope({}, scope),
        )
    if not src.columns:
        return _block(
            GateId.G1_SOURCE,
            "No columns detected in source",
            start,
            _with_scope({}, scope),
        )
    return _pass(
        GateId.G1_SOURCE,
        f"Source readable — {len(src.columns)} columns",
        start,
        _with_scope({"columns": cols, "row_count_estimate": est}, scope),
    )


def write_refusal_reasons(probe: dict) -> list[dict]:
    """Every named reason the destination refuses the write, in check order.

    ``status: denied`` + ``detail`` is the privilege probe's own (engine-specific)
    refusal; ``write_refusals`` are other checks (embedding provider, …) that
    refuse the write while the privileges may be fine. ``write_refusal`` (one
    dict) is the earlier single-reason spelling.
    """
    out: list[dict] = []
    seen: set[str] = set()

    def add(check: str, detail: object) -> None:
        text = str(detail or "").strip()
        if text and text not in seen:
            seen.add(text)
            out.append({"check": check, "detail": text})

    if str(probe.get("status") or "").strip() == "denied":
        add(str(probe.get("method") or "privilege"), probe.get("detail"))
    listed = probe.get("write_refusals")
    single = probe.get("write_refusal")
    for item in [*(listed if isinstance(listed, list) else []), single]:
        if isinstance(item, dict):
            add(str(item.get("check") or "write"), item.get("detail"))
    return out


def gate_g2_destination(ctx: PreflightContext) -> GateResult:
    start = time.perf_counter()
    dest = ctx.plan.destination
    probe = dict(dest.privilege_probe or {}) if isinstance(getattr(dest, "privilege_probe", None), dict) else {}
    staging = (
        dict(dest.redshift_staging_probe or {})
        if isinstance(getattr(dest, "redshift_staging_probe", None), dict)
        else {}
    )
    details: dict = {
        "table_exists": dest.table_exists,
        "can_create_table": dest.can_create_table,
        "can_write": dest.can_write,
    }
    if probe:
        details["privilege_probe"] = probe
    if staging:
        details["redshift_staging_probe"] = staging

    if dest.error:
        return _block(
            GateId.G2_DESTINATION,
            f"Destination error: {dest.error}",
            start,
            _with_scope(details, evidence_scope(kind="destination_connectivity", coverage="n/a")),
        )
    if not dest.connected:
        return _block(
            GateId.G2_DESTINATION,
            "Destination not reachable",
            start,
            _with_scope(details, evidence_scope(kind="destination_connectivity", coverage="n/a")),
        )

    status = str(probe.get("status") or "").strip()
    # Create-new cannot trust connectivity-only fallback — fail closed until the
    # privilege catalog is readable or the target table already exists.
    # table_exists=None (unknown) must not be treated as create-new.
    if status == "unavailable" and dest.table_exists is False:
        detail = str(probe.get("detail") or "privilege catalog unavailable").strip()
        return _block(
            GateId.G2_DESTINATION,
            "Privilege catalog unavailable for create-new destination — cannot prove "
            f"CREATE ({detail}). Re-validate when grants are readable, or target an "
            "existing table.",
            start,
            _with_scope(details, evidence_scope(kind="destination_connectivity", coverage="n/a")),
        )
    if status == "unavailable" and dest.table_exists is None:
        detail = str(probe.get("detail") or "privilege catalog unavailable").strip()
        return _block(
            GateId.G2_DESTINATION,
            "Destination table existence unknown and privilege catalog unavailable — "
            f"cannot prove CREATE or INSERT ({detail}). Re-check table/schema and grants.",
            start,
            _with_scope(details, evidence_scope(kind="destination_connectivity", coverage="n/a")),
        )

    can_write = bool(dest.can_write)
    # DW-D445: a check outside the privilege probe (vector embedding provider)
    # used to flip can_write and surface as "INSERT privilege denied" while the
    # probe itself said can_write=true. Every check that refuses the write names
    # itself, and the gate lists them all — a pgvector type or read-only key
    # denial is never hidden behind the first refusal found (review L3).
    refusals = write_refusal_reasons(probe)
    if refusals:
        details["can_write"] = False
        details["write_refusals"] = refusals
        message = refusals[0]["detail"]
        if len(refusals) > 1:
            message += " Also: " + " Also: ".join(r["detail"] for r in refusals[1:])
        return _block(
            GateId.G2_DESTINATION,
            message,
            start,
            _with_scope(details, evidence_scope(kind="destination_connectivity", coverage="n/a")),
        )
    # Fail closed: a writable probe never overrides can_write=False (review M2).
    # When nothing named why, say that the verdicts disagree instead of
    # inventing a privilege the probe did not report missing.
    if not can_write and status == "ok" and probe.get("can_write") is True:
        dest_kind = str(getattr(dest, "db_type", "") or getattr(dest, "kind", "") or "destination")
        return _block(
            GateId.G2_DESTINATION,
            f"Write not proven: the {dest_kind} privilege probe reports the destination "
            "writable, but a later destination check refused the write without naming "
            "a reason. Datawrap does not write on a contradicted check — re-run Validate; "
            "if it repeats, report it with this job.",
            start,
            _with_scope(details, evidence_scope(kind="destination_connectivity", coverage="n/a")),
        )

    if not can_write:
        if dest.table_exists is False and not dest.can_create_table:
            return _block(
                GateId.G2_DESTINATION,
                "Insufficient privileges to CREATE the destination table "
                "(connected, but schema CREATE / CREATE privilege denied)",
                start,
                _with_scope(details, evidence_scope(kind="destination_connectivity", coverage="n/a")),
            )
        if dest.table_exists is None:
            return _block(
                GateId.G2_DESTINATION,
                "Destination table existence unknown — cannot prove CREATE or INSERT "
                "privileges. Re-check table/schema name and credentials.",
                start,
                _with_scope(details, evidence_scope(kind="destination_connectivity", coverage="n/a")),
            )
        dest_kind = str(getattr(dest, "db_type", "") or getattr(dest, "kind", "") or "")
        if non_sql_write_kind(dest_kind):
            return _block(
                GateId.G2_DESTINATION,
                "Insufficient write permissions (connected, but the credentials "
                f"lack write access to this {dest_kind} destination)",
                start,
                _with_scope(details, evidence_scope(kind="destination_connectivity", coverage="n/a")),
            )
        return _block(
            GateId.G2_DESTINATION,
            "Insufficient write permissions "
            "(connected, but INSERT privilege denied on the destination table)",
            start,
            _with_scope(details, evidence_scope(kind="destination_connectivity", coverage="n/a")),
        )

    # INSERT grant alone must not green-light create-new. Unknown/false create with
    # a missing table is a hard block — otherwise Validate APPROVE invents DDL.
    # Object stores are the exception: a missing key is created by PUT when
    # object write is already proven. can_create_table there means bucket or
    # container CREATE (storage.buckets.create), which objectAdmin does not have
    # and which the writer does not need.
    object_put = object_store_put_creates_key(
        getattr(dest, "db_type", "") or getattr(dest, "kind", "")
    )
    if dest.table_exists is False and not dest.can_create_table and not (
        object_put and can_write
    ):
        return _block(
            GateId.G2_DESTINATION,
            "Destination table is missing and CREATE is not proven "
            "(INSERT may be allowed on other objects, but create-new DDL is denied/unknown)",
            start,
            _with_scope(details, evidence_scope(kind="destination_connectivity", coverage="n/a")),
        )

    staging_status = str(staging.get("status") or "").strip()
    if staging_status == "denied":
        detail = str(staging.get("detail") or "Redshift COPY staging bucket denied").strip()
        return _block(
            GateId.G2_DESTINATION,
            detail,
            start,
            _with_scope(details, evidence_scope(kind="destination_connectivity", coverage="n/a")),
        )

    create_note = ""
    if dest.table_exists is False and dest.can_create_table:
        create_note = "; CREATE table allowed"
    elif dest.table_exists is False and object_put and can_write:
        create_note = "; missing object is created by PUT"
    elif dest.table_exists is True:
        create_note = "; target table exists"
    elif dest.table_exists is None:
        create_note = "; table existence unknown"

    staging_note = ""
    if staging_status == "ok":
        staging_note = "; COPY staging bucket writable"
    elif staging_status == "not_configured":
        staging_note = "; COPY FROM S3 not configured (PostgreSQL-wire insert remains valid)"
    elif staging_status == "unavailable" and staging.get("detail"):
        staging_note = f"; COPY staging probe unavailable — {staging['detail']}"

    method = str(probe.get("method") or "").strip()
    if status == "unavailable" and probe.get("detail"):
        msg = (
            f"Destination reachable with write access{create_note}{staging_note} "
            f"(privilege catalog unavailable — {probe['detail']}; "
            "append/upsert to existing table only)"
        )
    elif method:
        msg = f"Destination writable via {method}{create_note}{staging_note}"
    else:
        msg = f"Destination reachable with write access{create_note}{staging_note}"
    return _pass(
        GateId.G2_DESTINATION,
        msg,
        start,
        _with_scope(
            details,
            evidence_scope(
                kind="destination_connectivity",
                coverage="n/a",
                note="Privilege / connectivity probe — not a data scan",
            ),
        ),
    )


def _document_instant_reason(
    source_type: str, target_type: str, dest_db: str
) -> str:
    """Why a temporal column will not survive a document store's ``date``.

    That token is an instant, not a calendar day, so the generic
    "datetime→date, time-of-day truncation" wording is wrong here — the clock
    survives. Only two things do not, and an operator cannot act on the finding
    without being told which.
    """
    try:
        from services.type_system import (
            DOCUMENT_INSTANT_FRACTIONAL_DIGITS,
            is_document_instant_token,
            parse_temporal_fractional_precision,
        )
        from services.type_system import (
            datetime_timezone_polarity as _polarity,
        )
    except Exception:
        return ""
    if not is_document_instant_token(dest_db, target_type):
        return ""
    if _polarity(source_type) == "ntz":
        return (
            "zoneless source into a UTC instant carrier — this store has no "
            "wall-clock type, so the instant is stamped rather than carried. "
            "Declare the source zone, or sign a Migration Risk Contract to "
            "accept UTC"
        )
    src_p = parse_temporal_fractional_precision(source_type)
    if src_p is not None and int(src_p) > DOCUMENT_INSTANT_FRACTIONAL_DIGITS:
        return (
            f"sub-millisecond truncation — the carrier counts milliseconds "
            f"({DOCUMENT_INSTANT_FRACTIONAL_DIGITS} fractional digits) and the "
            f"source declares {int(src_p)}"
        )
    return ""


def _json_number_refusals(ctx: Any, source: str) -> list[str]:
    """JSON_NUMBER_NOT_EXACT reasons the value-aware probe recorded (D206)."""
    try:
        report = ctx.coercion_report() or {}
    except Exception:  # noqa: BLE001 - no report is no evidence
        return []
    col = (report.get("by_source") or {}).get(source) if isinstance(report, dict) else None
    if not isinstance(col, dict):
        return []
    out: list[str] = []
    for failure in col.get("sample_failures") or []:
        reason = str((failure or {}).get("reason") or "")
        if reason.startswith("JSON_NUMBER_NOT_EXACT") and reason not in out:
            out.append(reason)
    return out[:1]


def gate_g3_schema_contract(ctx: PreflightContext) -> GateResult:
    start = time.perf_counter()
    dest_by_name = {c.name.lower(): c for c in ctx.plan.destination.target_columns}
    issues: list[str] = []

    # Schemaless document stores (MongoDB, DynamoDB, Redis) do not enforce a
    # column-level type contract — but declared BSON/AttributeValue affinity
    # still matters (ObjectId↛NUMBER). Never invent green PASS from SKIP alone.
    dest_kind = (ctx.plan.destination.db_type or "").lower()
    schemaless = is_schemaless_dest(dest_kind)
    if schemaless:
        affinity_issues: list[str] = []
        affinity_warnings: list[str] = []
        affinity_detail: list[dict] = []
        try:
            from services.type_system import assess_bson_affinity
        except ImportError:
            assess_bson_affinity = None  # type: ignore[assignment]

        if assess_bson_affinity is not None:
            src_by_name = {c.name.lower(): c for c in ctx.plan.source.columns}
            for m in ctx.plan.mappings:
                if _is_intentional_omit_mapping(m) or not m.target:
                    continue
                source_col = src_by_name.get((m.source or "").lower())
                if not source_col:
                    continue
                src_type = source_col.inferred_type or ""
                dest_col = dest_by_name.get((m.target or "").lower())
                tgt_type = (
                    getattr(m, "target_type", None)
                    or (dest_col.inferred_type if dest_col else None)
                    or src_type
                )
                risks = assess_bson_affinity(
                    src_type,
                    str(tgt_type or src_type),
                    destination_db_type=dest_kind,
                )
                for risk in risks:
                    label = f"{m.source} → {m.target}: {risk.get('message') or risk.get('kind')}"
                    detail = {
                        "source": m.source,
                        "target": m.target,
                        "source_type": src_type,
                        "target_type": tgt_type,
                        "kind": risk.get("kind"),
                        "severity": risk.get("severity"),
                        "message": risk.get("message"),
                        "risk_acknowledged": _risk_cleared(m),
                    }
                    affinity_detail.append(detail)
                    if risk.get("severity") == "block":
                        if _risk_cleared(m):
                            affinity_warnings.append(label + " (risk contract)")
                        else:
                            affinity_issues.append(
                                label + " — sign Migration Risk Contract or remap"
                            )
                    else:
                        affinity_warnings.append(label)
                # D206: a JSON number BSON cannot hold (int past int64, wider
                # than Decimal128). The value-aware probe found it; the writer
                # refuses the same cell, so Validate must not pass it.
                for reason in _json_number_refusals(ctx, m.source):
                    label = f"{m.source}: {reason}"  # no type arrow: not a type-path collapse
                    affinity_detail.append({
                        "source": m.source,
                        "target": m.target,
                        "source_type": src_type,
                        "target_type": tgt_type,
                        "kind": "json_number_not_exact",
                        "severity": "block",
                        # A sampled value the carrier cannot hold, not a
                        # declared type-path collapse (the path is fine).
                        "probe_cast_only": True,
                        "message": label,
                        "risk_acknowledged": _risk_cleared(m),
                    })
                    if _risk_cleared(m):
                        affinity_warnings.append(label + " (risk contract)")
                    else:
                        affinity_issues.append(label)
                truncated = _document_instant_sample_truncation(
                    ctx, m.source, src_type, str(tgt_type or src_type), dest_kind
                )
                if truncated is not None:
                    label = (
                        f"{m.source} → {m.target}: sample value {truncated!r} has "
                        "digits below the millisecond; this store keeps milliseconds"
                    )
                    affinity_detail.append({
                        "source": m.source,
                        "target": m.target,
                        "source_type": src_type,
                        "target_type": tgt_type,
                        "kind": "document_instant_truncation",
                        "severity": "block",
                        "message": label,
                        "risk_acknowledged": _risk_cleared(m),
                    })
                    if _risk_cleared(m):
                        affinity_warnings.append(label + " (risk contract)")
                    else:
                        affinity_issues.append(
                            label + " — map to a string, or sign a Migration Risk "
                            "Contract to accept millisecond truncation"
                        )

        if affinity_issues:
            return GateResult(
                gate_id=GateId.G3_SCHEMA_CONTRACT,
                status=GateStatus.BLOCK,
                message=(
                    f"Schemaless BSON affinity blocked {len(affinity_issues)} mapping(s) "
                    f"on {dest_kind}: {str(affinity_issues[0])[:240]}"
                ),
                details=_with_scope(
                    {
                        "schemaless": True,
                        "dest_kind": dest_kind,
                        "issues": affinity_issues,
                        "warnings": affinity_warnings,
                        "issues_detail": affinity_detail,
                        "bson_affinity": True,
                    },
                    evidence_scope(
                        kind="schema_contract",
                        coverage="declared_types",
                        note="Schemaless dest — BSON/AttributeValue affinity (no DDL)",
                    ),
                ),
                duration_ms=(time.perf_counter() - start) * 1000,
            )

        # Honesty: affinity cleared (or no types) ≠ proven DDL type safety.
        note = (
            f"Schemaless destination — BSON affinity checked ({len(affinity_detail)} risk(s)); "
            "no DDL type contract"
            if affinity_detail or affinity_warnings
            else "Schemaless destination — no DDL type contract to validate"
        )
        return GateResult(
            gate_id=GateId.G3_SCHEMA_CONTRACT,
            status=GateStatus.SKIP,
            message=note,
            details=_with_scope(
                {
                    "schemaless": True,
                    "dest_kind": dest_kind,
                    "warnings": affinity_warnings,
                    "issues_detail": affinity_detail,
                    "bson_affinity": bool(affinity_detail or affinity_warnings),
                },
                evidence_scope(
                    kind="schema_contract",
                    coverage="n/a" if not affinity_detail else "declared_types",
                    note="Document / key-value store — BSON affinity when types known",
                ),
            ),
            duration_ms=(time.perf_counter() - start) * 1000,
        )

    source_kind = ""
    try:
        source_kind = (ctx.plan.source.db_type or "").lower()
    except Exception:
        source_kind = ""
    mode = (getattr(ctx.plan, "validation_mode", "") or "strict").strip().lower()
    # A lenient S3→S3 (or other object-store) file copy moves bytes. Cell
    # values are not a schema contract, and g3 must not block the copy on a
    # declared coercion (R8-003). Strict and database routes still type-check.
    if (
        mode == "lenient"
        and object_store_put_creates_key(source_kind)
        and object_store_put_creates_key(dest_kind)
    ):
        return _pass(
            GateId.G3_SCHEMA_CONTRACT,
            "Object-store file copy — cell values are not type-checked",
            start,
            _with_scope(
                {
                    "object_store_copy": True,
                    "validation_mode": mode,
                    "source_kind": source_kind,
                    "dest_kind": dest_kind,
                    "rule_id": "g3_schema_contract.object_store_copy",
                },
                evidence_scope(
                    kind="schema_contract",
                    coverage="n/a",
                    note="Lenient object-store copy does not cast cell values",
                ),
            ),
        )

    try:
        from services.type_system import (
            blocking_string_width_narrowing,
            decimal_precision_would_truncate,
            decimal_scale_would_truncate,
            is_lossy_coercion,
            is_nested_document_collapse,
            is_nested_shape_collapse,
            is_precision_collapse_coercion,
            normalize_logical_type,
            vector_dim_mismatch,
            vector_dim_unknown_for_native,
        )
    except ImportError:
        blocking_string_width_narrowing = None
        is_lossy_coercion = None
        is_nested_document_collapse = None
        is_nested_shape_collapse = None
        is_precision_collapse_coercion = None
        decimal_scale_would_truncate = None
        decimal_precision_would_truncate = None
        normalize_logical_type = None
        vector_dim_mismatch = None
        vector_dim_unknown_for_native = None

    # Value-aware report (host-injected). When sample rows exist we can predict
    # the *real* write outcome per value instead of guessing from declared types.
    report = {}
    try:
        report = ctx.coercion_report() or {}
    except Exception:
        report = {}
    by_source: dict[str, dict] = report.get("by_source", {}) if isinstance(report, dict) else {}
    value_aware = bool(report.get("sampled_rows")) if isinstance(report, dict) else False
    proven_width_narrowings = getattr(ctx, "proven_width_narrowings", {}) or {}
    accepted_width_narrowings: list[dict[str, Any]] = []
    accepted_width_pairs: set[tuple[str, str]] = set()

    warnings: list[str] = []
    issues_detail: list[dict] = []
    examined = 0
    skipped_missing_dest = 0

    for m in ctx.plan.mappings:
        if _is_intentional_omit_mapping(m) or not m.target:
            continue
        target = dest_by_name.get(m.target.lower())
        source_col = _source_column(ctx, m.source)
        if not source_col:
            continue
        # Create-new / empty dest / ADD column: still enforce stamped target_type.
        # Never PASS by skipping every mapping when dest columns are empty.
        if not target:
            stamped = (getattr(m, "target_type", None) or "").strip()
            if not stamped:
                skipped_missing_dest += 1
                label = f"{m.source} → {m.target}"
                issues.append(
                    f"{label} — destination column missing and no stamped "
                    "target_type; cannot prove type contract"
                )
                continue
            target = ColumnSchema(name=m.target, inferred_type=stamped)
        examined += 1
        # A declared source zone is the operator supplying the fact the source
        # never recorded, so from here the column really does carry an instant.
        # Judging the type path on the undeclared type would leave the transfer
        # blocked for a problem the declaration already answered.
        source_type_declared = _effective_source_type(
            source_col.inferred_type, getattr(m, "transform", "")
        )
        pair = (source_type_declared.upper(), target.inferred_type.upper())
        # Prefer type_system SSOT when available; LOSSY_COERCIONS is offline fallback only.
        # Sample cells travel with the type pair so an ASCII load into a
        # Latin-1 VARCHAR is not a declared collapse (DEF-R20-001). No sample
        # leaves population unset and the unread pair stays a collapse.
        _sample_rows = list(getattr(ctx, "sample_rows", None) or [])
        try:
            from services.column_case import column_population

            # Case-fold the source name. row.get("amount") misses AMOUNT and
            # the unread population stays a Latin-1 collapse.
            _code_page_population = column_population(_sample_rows, m.source)
        except Exception:
            _code_page_population = (
                [
                    row.get(m.source) if isinstance(row, dict) else None
                    for row in _sample_rows[:500]
                ]
                if _sample_rows
                else None
            )
        if is_lossy_coercion:
            lossy = bool(
                is_lossy_coercion(
                    source_type_declared,
                    target.inferred_type,
                    dest_db=dest_kind,
                    source=m.source,
                    target=m.target,
                    proven=proven_width_narrowings,
                    dest_table_exists=getattr(
                        ctx.plan.destination, "table_exists", None
                    ),
                    population=_code_page_population,
                )
            )
        else:
            lossy = pair in LOSSY_COERCIONS
        # Declared type loss (not probe-only domain wraps) — samples cannot soft-pass.
        declared_lossy = bool(lossy)
        # Fractional scale that exceeds destination DECIMAL caps is silent truncation
        # unless the mapping target is already a lossless text sink.
        platform_decimal_trunc = False
        if (
            normalize_logical_type
            and normalize_logical_type(target.inferred_type) not in {"string", "text", "json"}
        ):
            if decimal_scale_would_truncate and decimal_scale_would_truncate(
                source_col.inferred_type, dest_kind
            ):
                platform_decimal_trunc = True
                lossy = True
                pair = (
                    source_col.inferred_type.upper(),
                    f"{target.inferred_type.upper()} [scale truncates]",
                )
            if (
                decimal_precision_would_truncate
                and decimal_precision_would_truncate(
                    source_col.inferred_type, dest_kind
                )
            ):
                platform_decimal_trunc = True
                lossy = True
                pair = (
                    source_col.inferred_type.upper(),
                    f"{target.inferred_type.upper()} [precision clamps]",
                )
        # Embedding width drift / unknown native VECTOR dims — never invent 1536.
        if (
            not lossy
            and vector_dim_mismatch
            and vector_dim_mismatch(source_col.inferred_type, target.inferred_type)
        ):
            lossy = True
            pair = (source_col.inferred_type.upper(), f"{target.inferred_type.upper()} [vector dim mismatch]")
        if (
            not lossy
            and vector_dim_unknown_for_native
            and normalize_logical_type
            and vector_dim_unknown_for_native(source_col.inferred_type, dest_kind)
            and normalize_logical_type(target.inferred_type) == "vector"
        ):
            lossy = True
            pair = (source_col.inferred_type.upper(), f"{target.inferred_type.upper()} [vector dim unknown]")
        # Both sides may normalize to the same logical family (datetime) while
        # still collapsing TZ polarity / IEEE precision — treat as lossy.
        _dest_exists = getattr(ctx.plan.destination, "table_exists", None)
        if (
            not lossy
            and is_precision_collapse_coercion
            and is_precision_collapse_coercion(
                source_type_declared,
                target.inferred_type,
                dest_db=str(
                    getattr(getattr(ctx.plan, "destination", None), "db_type", "")
                    or getattr(getattr(ctx.plan, "destination", None), "kind", "")
                    or ""
                ),
                dest_table_exists=_dest_exists,
                population=_code_page_population,
                source=m.source,
                target=m.target,
                proven=proven_width_narrowings,
            )
        ):
            lossy = True
        width_proof = proven_width_narrowings.get(
            (str(m.source).casefold(), str(m.target).casefold())
        )
        if (
            width_proof
            and blocking_string_width_narrowing
            and not blocking_string_width_narrowing(
                m.source,
                m.target,
                source_type_declared,
                target.inferred_type,
                dest_db=dest_kind,
                proven=proven_width_narrowings,
            )
        ):
            pair_key = (str(m.source).casefold(), str(m.target).casefold())
            if pair_key not in accepted_width_pairs:
                accepted_width_pairs.add(pair_key)
                accepted_width_narrowings.append(
                    {
                        "source": m.source,
                        "target": m.target,
                        **dict(width_proof),
                    }
                )
        # Nested STRUCT/MAP field contract or nested→document collapse.
        nested_collapse = bool(
            is_nested_shape_collapse
            and is_nested_shape_collapse(
                source_col.inferred_type,
                target.inferred_type,
                dest_db=dest_kind,
            )
        )
        if not lossy and nested_collapse:
            lossy = True
        # ObjectId → unbounded TEXT keeps the hex value but the destination no
        # longer enforces the ObjectId domain — Accept risk, never silent green.
        objectid_text_domain = False
        try:
            from services.specialty_fit import objectid_text_domain_polarity

            objectid_text_domain = objectid_text_domain_polarity(
                source_col.inferred_type, target.inferred_type
            )
        except ImportError:
            objectid_text_domain = False
        if objectid_text_domain:
            lossy = True
        # Coercion probe may block wire values even when declared types look
        # safe (naive DATETIME→TIMESTAMPTZ, empty cells, bad casts). Examine
        # those columns. Do not relabel a safe widening (INTEGER→BIGINT) as
        # "Lossy coercion" just because a sample cell failed — that sent
        # operators to a fidelity Risk Contract for a nullability problem.
        probe_only = False
        probe_early = by_source.get(m.source) if value_aware else None
        if not lossy and probe_early and probe_early.get("unmeasured_loss"):
            # Instant kept, offset label not stored (e.g. offset text into a
            # MySQL DATETIME): disclosed, as the declared instant routes are
            # (D136, accuracy review finding 8). Not a block.
            warnings.append(f"{m.source} → {m.target}: {probe_early['unmeasured_loss']}")
        if not lossy and probe_early:
            sev = str(probe_early.get("severity") or "").lower()
            if sev == "block" or bool(probe_early.get("has_blocking_failures")):
                probe_only = True
            elif int(probe_early.get("json_scalar_wraps") or 0) > 0:
                # Bare scalar→JSON string is a domain change even when declared
                # types are not lossy (e.g. INTEGER→VARIANT). Examine wrap path.
                lossy = True
        if not lossy and not probe_only:
            continue

        if probe_only and not (
            declared_lossy
            or platform_decimal_trunc
            or nested_collapse
            or objectid_text_domain
        ):
            fix = str((probe_early or {}).get("suggested_fix") or "").strip()
            failures = (probe_early or {}).get("sample_failures") or []
            reason = ""
            if failures and isinstance(failures[0], dict):
                reason = str(failures[0].get("reason") or "").strip()
            label = fix or reason or (
                f"Sample value does not fit {m.target} ({target.inferred_type})"
            )
        else:
            label = (
                f"Lossy coercion: {m.source} ({source_col.inferred_type}) → "
                f"{m.target} ({target.inferred_type})"
            )
        # Surface scale / vector annotations so operators see the real risk.
        if pair and len(pair) == 2 and "[" in str(pair[1]):
            note = str(pair[1]).split("[", 1)[-1].rstrip("]")
            if note:
                label = f"{label} — {note}"

        # IEEE→fixed, datetime→date, timestamptz→NTZ, DECIMAL(p,s) narrow,
        # platform DECIMAL caps: never sample soft-pass.
        _dest_db = str(
            getattr(getattr(ctx.plan, "destination", None), "db_type", "")
            or getattr(getattr(ctx.plan, "destination", None), "kind", "")
            or ""
        )
        fidelity_collapse = bool(
            (
                is_precision_collapse_coercion
                and is_precision_collapse_coercion(
                    source_type_declared,
                    target.inferred_type,
                    dest_db=_dest_db,
                    dest_table_exists=_dest_exists,
                    population=_code_page_population,
                    source=m.source,
                    target=m.target,
                    proven=proven_width_narrowings,
                )
            )
            or platform_decimal_trunc
        )
        if fidelity_collapse:
            if "float" in source_col.inferred_type.lower() and "decimal" in (
                target.inferred_type.lower()
            ):
                label = f"{label} — float→decimal (IEEE precision risk; not soft-passed by samples)"
            elif "decimal" in source_col.inferred_type.lower() and "float" in (
                target.inferred_type.lower()
            ):
                label = (
                    f"{label} — decimal→float (IEEE magnitude/scale loss; "
                    "not soft-passed by samples)"
                )
            elif _document_instant_reason(
                source_col.inferred_type, target.inferred_type, _dest_db
            ):
                label = (
                    f"{label} — "
                    + _document_instant_reason(
                        source_col.inferred_type, target.inferred_type, _dest_db
                    )
                )
            elif normalize_logical_type and normalize_logical_type(
                target.inferred_type
            ) == "date":
                label = f"{label} — datetime→date (time-of-day truncation; not soft-passed by samples)"
            elif "ntz" in target.inferred_type.lower() or "without time zone" in (
                target.inferred_type.lower()
            ):
                label = f"{label} — timestamptz→ntz (timezone polarity drop; not soft-passed by samples)"
            elif "decimal" in source_col.inferred_type.lower() and "decimal" in (
                target.inferred_type.lower()
            ):
                label = (
                    f"{label} — DECIMAL(p,s) narrowing / platform cap "
                    "(scale or integer-digit capacity shrinks; not soft-passed by samples)"
                )
            elif "unsigned" in source_col.inferred_type.lower() or "uint" in (
                source_col.inferred_type.lower()
            ):
                label = (
                    f"{label} — UNSIGNED→signed integer overflow risk "
                    "(not soft-passed by samples; widen to BIGINT/DECIMAL)"
                )
            elif platform_decimal_trunc:
                label = (
                    f"{label} — destination DECIMAL platform cap "
                    "(not soft-passed by samples)"
                )
            else:
                # Specialty polarity (ObjectId→TEXT, …) must not be mislabeled
                # as VARCHAR width narrowing — OBJECTID logical family is string.
                try:
                    from services.type_system import (
                        specialty_carrier_base,
                        specialty_carrier_would_collapse,
                        blocking_string_width_narrowing,
                    )

                    if specialty_carrier_would_collapse(
                        source_col.inferred_type, target.inferred_type
                    ):
                        spec = specialty_carrier_base(source_col.inferred_type) or "specialty"
                        label = (
                            f"{label} — {spec} specialty polarity collapse "
                            "(prefer VARCHAR(24)/BINARY(12) for ObjectId; "
                            "bare TEXT/VARCHAR drops carrier domain)"
                        )
                    elif (
                        normalize_logical_type
                        and normalize_logical_type(source_col.inferred_type)
                        in {"string", "text"}
                        and normalize_logical_type(target.inferred_type)
                        in {"string", "text"}
                        and blocking_string_width_narrowing(
                            m.source,
                            m.target,
                            source_type_declared,
                            target.inferred_type,
                            dest_db=dest_kind,
                            proven=proven_width_narrowings,
                        )
                    ):
                        from services.population_fit_narrowing import unproven_width_message

                        label = (
                            f"{label} — "
                            f"{unproven_width_message(m.target, getattr(ctx, 'population_fit_report', None))}"
                        )
                except ImportError:
                    if normalize_logical_type and normalize_logical_type(
                        source_col.inferred_type
                    ) in {"string", "text"} and normalize_logical_type(
                        target.inferred_type
                    ) in {"string", "text"}:
                        label = (
                            f"{label} — VARCHAR/CHAR width narrowing "
                            "(declared capacity shrinks; not soft-passed by samples)"
                        )

        document_collapse = bool(
            is_nested_document_collapse
            and is_nested_document_collapse(
                source_col.inferred_type,
                target.inferred_type,
                # Without the dialect the helper fails closed, so ARRAY/MAP into
                # the destination's own document wire (Snowflake VARIANT, MySQL
                # JSON, PG JSONB) was reported as field-DDL loss and blocked
                # every schemaless source that had no struct_policy set.
                dest_db=dest_kind,
            )
        )
        field_shape_loss = bool(nested_collapse and not document_collapse)
        if document_collapse:
            label = (
                f"{label} — nested→document (STRUCT/MAP/ARRAY field DDL not preserved; "
                "Airbyte-style JSON/VARIANT path)"
            )
        elif field_shape_loss:
            label = (
                f"{label} — nested field/element contract mismatch "
                "(STRUCT/MAP/ARRAY shape)"
            )

        # Explicit Map struct_policy acknowledges document serialization.
        policy = (getattr(m, "struct_policy", None) or "").strip().lower()
        intentional_json = policy in {
            "store_as_json",
            "flatten_top_level_keys",
            "flatten_deep",
            "explode_rows",
        }

        # With sampled values we only hard-block when a real value cannot be
        # coerced. A declared-type mismatch whose values all coerce cleanly (or
        # are placeholder text that becomes NULL) is downgraded to a warning —
        # this is what stops schemaless sources (MongoDB widened to TEXT) from
        # producing a wall of false coercion blocks.
        # Exception: fidelity_collapse / nested field mismatch always block.
        # nested→document blocks unless struct_policy acknowledges the path.
        #
        # Create-new UUID→STRING/TEXT or exact CHAR/VARCHAR(36) wire: domain not
        # enforced at destination — Accept risk (never silent-green UUID→UUID).
        uuid_string_create_new = False
        uuid_exact_wire_domain = False
        if (
            not field_shape_loss
            and (
                getattr(m, "create_new", False)
                or ctx.plan.destination.table_exists is False
            )
            and normalize_logical_type
            and normalize_logical_type(source_col.inferred_type) == "uuid"
        ):
            try:
                from services.type_system import (
                    uuid_exact_wire_carrier,
                    uuid_would_collapse,
                )

                if uuid_exact_wire_carrier(target.inferred_type) and (
                    normalize_logical_type(target.inferred_type) != "uuid"
                ):
                    uuid_exact_wire_domain = True
                elif fidelity_collapse and uuid_would_collapse(
                    source_col.inferred_type, target.inferred_type
                ):
                    uuid_string_create_new = True
            except ImportError:
                uuid_string_create_new = False
                uuid_exact_wire_domain = False

        probe = by_source.get(m.source) if value_aware else None
        # ObjectId→bare TEXT/VARCHAR: hex wire is value-lossless; domain polarity
        # still needs Accept risk (not a silent hard-block on existing PG TEXT).
        objectid_text_polarity = False
        if not field_shape_loss:
            try:
                from services.type_system import (
                    specialty_carrier_base,
                    specialty_carrier_would_collapse,
                )

                objectid_source = (
                    specialty_carrier_base(source_col.inferred_type) == "OBJECTID"
                )
                objectid_text_polarity = objectid_source and (
                    (
                        fidelity_collapse
                        and specialty_carrier_would_collapse(
                            source_col.inferred_type, target.inferred_type
                        )
                    )
                    or objectid_text_domain
                )
            except ImportError:
                objectid_text_polarity = False

        if uuid_exact_wire_domain and not uuid_string_create_new:
            # DW-D72: VARCHAR(36)/CHAR(36) on an engine with no UUID type is the
            # strictest carrier. It round-trips. Do not force a risk contract
            # or drop G4. Bare VARCHAR/STRING still blocks below.
            try:
                from services.dest_dialect_facts import dest_has_no_uuid_type

                _typeless_uuid = dest_has_no_uuid_type(_dest_db)
            except Exception:
                _typeless_uuid = False
            if _typeless_uuid:
                warnings.append(
                    f"{label} — create-new stores UUID as {target.inferred_type} "
                    "(exact 36-char wire; the engine has no UUID type)"
                )
                uuid_exact_wire_domain = False
                uuid_string_create_new = False
        if uuid_string_create_new or uuid_exact_wire_domain:
            # Domain polarity needs Accept risk — never soft-pass create-new
            # UUID→STRING/CHAR(36) while Map CTA stays silent.
            risk_ack = _risk_cleared(m)
            uuid_label = (
                f"{label} — create-new stores UUID as {target.inferred_type} "
                "(UUID domain is not enforced at destination)"
            )
            detail = {
                "source": m.source,
                "target": m.target,
                "column": m.source,
                "source_type": source_col.inferred_type,
                "target_type": target.inferred_type,
                "severity": "warn" if risk_ack else "block",
                "fidelity_collapse": True,
                "uuid_string_create_new": True,
                "uuid_exact_wire_domain": uuid_exact_wire_domain,
                "risk_acknowledged": risk_ack,
                "reason": uuid_label,
                "message": uuid_label,
                "sampled": (probe or {}).get("sampled", 0) if probe else 0,
                "failed": (probe or {}).get("failed", 0) if probe else 0,
                "sentinel_nulls": (probe or {}).get("sentinel_nulls", 0) if probe else 0,
                "sample_failures": (probe or {}).get("sample_failures", []) if probe else [],
                "suggested_fix": (
                    "Sign a Migration Risk Contract (continue policy) for UUID "
                    "string-wire polarity, or choose a destination with native UUID."
                ),
                "suggested_target_type": (probe or {}).get("suggested_target_type") if probe else None,
                "suggested_transform": (probe or {}).get("suggested_transform") if probe else None,
            }
            issues_detail.append(detail)
            if risk_ack:
                warnings.append(uuid_label + " (risk contract)")
            else:
                issues.append(
                    uuid_label + " — sign Migration Risk Contract or remap to native UUID"
                )
        elif objectid_text_polarity:
            risk_ack = _risk_cleared(m)
            oid_label = (
                f"{label} — ObjectId→TEXT keeps hex values; ObjectId domain "
                "is not enforced at destination"
            )
            detail = {
                "source": m.source,
                "target": m.target,
                "column": m.source,
                "source_type": source_col.inferred_type,
                "target_type": target.inferred_type,
                "severity": "warn" if risk_ack else "block",
                "fidelity_collapse": True,
                "objectid_text_polarity": True,
                "risk_acknowledged": risk_ack,
                "reason": oid_label,
                "message": oid_label,
                "sampled": (probe or {}).get("sampled", 0) if probe else 0,
                "failed": (probe or {}).get("failed", 0) if probe else 0,
                "sentinel_nulls": (probe or {}).get("sentinel_nulls", 0) if probe else 0,
                "sample_failures": (probe or {}).get("sample_failures", []) if probe else [],
                "suggested_fix": (
                    "Sign a Migration Risk Contract for ObjectId→TEXT, or remap to "
                    "VARCHAR(24) / BINARY(12)."
                ),
                "suggested_target_type": "VARCHAR(24)",
                "suggested_transform": None,
            }
            issues_detail.append(detail)
            if risk_ack:
                warnings.append(oid_label + " (risk contract)")
            else:
                issues.append(
                    oid_label + " — sign Migration Risk Contract or remap to VARCHAR(24)"
                )
        elif fidelity_collapse or field_shape_loss:
            # Declared fidelity + nested shape collapses honor verified continue-
            # policy Risk Contract (same SSOT as G8 holdouts / write quarantine).
            # Without a contract, nested shape and declared collapses hard-block.
            risk_ack = _risk_cleared(m)
            collapse_warn = bool(risk_ack)
            if collapse_warn:
                warnings.append(
                    label
                    + (
                        " (risk contract — nested shape accepted; remap preferred)"
                        if field_shape_loss
                        else " (risk contract)"
                    )
                )
            else:
                issues.append(
                    label
                    if field_shape_loss or not fidelity_collapse
                    else (label + " — sign Migration Risk Contract or remap")
                )
            detail = {
                "source": m.source,
                "target": m.target,
                "column": m.source,
                "source_type": source_col.inferred_type,
                "target_type": target.inferred_type,
                "severity": "warn" if collapse_warn else "block",
                "fidelity_collapse": fidelity_collapse,
                "nested_shape_collapse": field_shape_loss,
                "risk_acknowledged": risk_ack,
                # Holdout only when samples/transforms fail — clean lossy casts still write.
                "contracted_holdout": False,
                "reason": label,
                "message": label,
                "sampled": 0,
                "failed": 0,
                "sentinel_nulls": 0,
                "sample_failures": [],
                "suggested_fix": (
                    "Accept risk on Map, or remap to a fidelity-preserving type."
                    if fidelity_collapse or field_shape_loss
                    else ""
                ),
                "suggested_target_type": None,
                "suggested_transform": None,
            }
            if probe is not None:
                detail.update({
                    "sampled": probe.get("sampled", 0),
                    "failed": probe.get("failed", 0),
                    "sentinel_nulls": probe.get("sentinel_nulls", 0),
                    "sample_failures": probe.get("sample_failures", []),
                    "suggested_fix": probe.get("suggested_fix", "") or detail["suggested_fix"],
                    "suggested_target_type": probe.get("suggested_target_type"),
                    "suggested_transform": probe.get("suggested_transform"),
                })
            else:
                # Schema-contract specialty / width collapses: guide remap.
                try:
                    from services.type_system import (
                        specialty_carrier_would_collapse,
                        create_new_mapping_target_type,
                    )

                    if specialty_carrier_would_collapse(
                        source_col.inferred_type, target.inferred_type
                    ):
                        suggested = create_new_mapping_target_type(
                            source_col.inferred_type,
                            getattr(ctx.plan.destination, "db_type", "") or "",
                        )
                        detail["suggested_target_type"] = suggested
                        detail["suggested_fix"] = (
                            f"Remap target type to {suggested} (or create-new "
                            "with that DDL) — bare TEXT/VARCHAR drops specialty domain."
                        )
                except ImportError:
                    pass
            issues_detail.append(detail)
        elif document_collapse and not intentional_json:
            # Nested→document: struct_policy OR signed continue-policy Risk Contract.
            risk_ack = _risk_cleared(m)
            if risk_ack:
                warnings.append(
                    label + " (risk contract — nested document accepted; prefer struct_policy)"
                )
                if probe is not None:
                    issues_detail.append({
                        "source": m.source,
                        "target": m.target,
                        "source_type": source_col.inferred_type,
                        "target_type": target.inferred_type,
                        "severity": "warn",
                        "nested_document_collapse": True,
                        "risk_acknowledged": True,
                        "contracted_holdout": int(probe.get("failed") or 0) > 0,
                        "sampled": probe.get("sampled", 0),
                        "failed": probe.get("failed", 0),
                        "sentinel_nulls": probe.get("sentinel_nulls", 0),
                        "sample_failures": probe.get("sample_failures", []),
                        "suggested_fix": (
                            "Set struct_policy=store_as_json or map to native STRUCT/OBJECT"
                        ),
                        "suggested_target_type": probe.get("suggested_target_type"),
                        "suggested_transform": probe.get("suggested_transform"),
                    })
            else:
                issues.append(
                    label + " — set Map struct_policy to store_as_json (or flatten) to proceed"
                )
                if probe is not None:
                    issues_detail.append({
                        "source": m.source,
                        "target": m.target,
                        "source_type": source_col.inferred_type,
                        "target_type": target.inferred_type,
                        "severity": "block",
                        "nested_document_collapse": True,
                        "sampled": probe.get("sampled", 0),
                        "failed": probe.get("failed", 0),
                        "sentinel_nulls": probe.get("sentinel_nulls", 0),
                        "sample_failures": probe.get("sample_failures", []),
                        "suggested_fix": "Set struct_policy=store_as_json or map to native STRUCT/OBJECT",
                        "suggested_target_type": probe.get("suggested_target_type"),
                        "suggested_transform": probe.get("suggested_transform"),
                    })
        elif document_collapse and intentional_json:
            warnings.append(label + f" — acknowledged via struct_policy={policy}")
        elif probe is not None:
            severity = probe.get("severity", "ok")
            risk_ack = _risk_cleared(m)
            # Head-sample "ok" must never soft-pass declared lossy without a
            # verified continue-policy Migration Risk Contract.
            force_block = bool(declared_lossy and not risk_ack)
            # Signed continue policy matches write/G8: sample cast failures hold
            # out (warn) — do not re-lock Validate after the operator signed.
            if risk_ack and severity == "block":
                severity = "warn"
            # The probe decides an invalid-calendar holdout once, from each
            # failure's refusal reason (services.coercion_probe, QA browser 3);
            # the gate only words it.
            calendar_holdout = bool(
                probe.get("holdout_kind") == "invalid_calendar" and not force_block
            )
            json_wraps = int(probe.get("json_scalar_wraps") or 0)
            detail = {
                "source": m.source,
                "target": m.target,
                "source_type": source_col.inferred_type,
                "target_type": target.inferred_type,
                "severity": "block" if force_block or severity == "block" else severity,
                "sampled": probe.get("sampled", 0),
                "failed": probe.get("failed", 0),
                "sentinel_nulls": probe.get("sentinel_nulls", 0),
                "json_scalar_wraps": json_wraps,
                "sample_failures": probe.get("sample_failures", []),
                "suggested_fix": probe.get("suggested_fix", "")
                or (
                    "Sign a Migration Risk Contract, widen the destination type, or remap"
                    if force_block
                    else (
                        "Sign a Migration Risk Contract if wrapping bare scalars as "
                        "JSON strings is intentional, or emit real JSON objects/arrays upstream."
                        if json_wraps
                        else ""
                    )
                ),
                "suggested_target_type": probe.get("suggested_target_type"),
                "suggested_transform": probe.get("suggested_transform"),
                "risk_acknowledged": risk_ack,
                "contracted_holdout": bool(
                    risk_ack and int(probe.get("failed") or 0) > 0
                ),
                "calendar_holdout": calendar_holdout,
                "declared_lossy": bool(declared_lossy),
                "probe_cast_only": bool(probe_only and not declared_lossy),
                "fidelity_collapse": bool(
                    declared_lossy and not probe_only
                ),
            }
            issues_detail.append(detail)
            if force_block:
                issues.append(
                    label
                    + " — declared lossy; sign Migration Risk Contract or remap "
                    "(samples cannot soft-pass)"
                )
            elif severity == "block":
                issues.append(label)
            elif json_wraps:
                wrap_label = (
                    label
                    + " — bare scalar(s) wrapped as JSON string (domain change)"
                )
                if risk_ack:
                    warnings.append(wrap_label + " (risk contract)")
                else:
                    issues.append(
                        wrap_label + " — sign Migration Risk Contract if intentional"
                    )
                    detail["severity"] = "block"
                    detail["suggested_fix"] = (
                        "Accept risk on Map if wrapping bare scalars as JSON "
                        "strings is intentional, or emit real JSON objects/arrays upstream."
                    )
            elif calendar_holdout:
                warnings.append(
                    label
                    + f" — {int(probe.get('failed') or 0)} of {int(probe.get('sampled') or 0)} "
                    "sampled row(s) name no real calendar date (under one in five) and "
                    "will quarantine with that reason; the rest load"
                )
            else:
                warnings.append(label)
        elif value_aware:
            # Probe omits pure text sinks (no cast risk) — declared mismatch
            # stays a warn. Typed sinks with samples but no by_source row are
            # unproven: never invent "all values coerce" from absence.
            tgt_l = (
                normalize_logical_type(target.inferred_type)
                if normalize_logical_type
                else str(target.inferred_type or "").lower()
            )
            if tgt_l in {"string", "text", "json", "variant", "document"}:
                warnings.append(label)
            else:
                unproven = label + " — unproven (no per-column coercion probe)"
                # Typed sinks stay fail-closed in every validation mode.
                issues.append(unproven)
                issues_detail.append({
                    "source": m.source,
                    "target": m.target,
                    "source_type": source_col.inferred_type,
                    "target_type": target.inferred_type,
                    "severity": "block",
                    "probe_unproven": True,
                    "suggested_fix": (
                        "Re-run Validate so every mapped column receives a "
                        "coercion probe, or remap to a proven-compatible type."
                    ),
                })
        else:
            # No samples — declared lossy blocks unless verified Risk Contract.
            risk_ack = _risk_cleared(m)
            mode = (ctx.plan.validation_mode or "strict").strip().lower()
            if lossy and risk_ack:
                warnings.append(
                    label + " — declared lossy; risk contract (no samples)"
                )
            elif lossy and not risk_ack:
                issues.append(
                    label + " — declared lossy; sign Migration Risk Contract or remap"
                )
            elif mode in {"balanced", "review"}:
                warnings.append(label + " (declared; no samples — balanced warn)")
            else:
                # Non-lossy declared mismatch without samples — still fail-closed in strict.
                issues.append(label + " — no samples to prove coercion")

    # Destination NOT NULL contract (Airbyte required-field class): existing
    # typed columns that refuse NULL must not receive nullable sources / empty samples.
    sample_rows = list(getattr(ctx, "sample_rows", None) or [])
    for m in ctx.plan.mappings:
        if _is_intentional_omit_mapping(m) or not m.target:
            continue
        target = dest_by_name.get(str(m.target).lower())
        if not target or target.nullable:
            continue
        source_col = _source_column(ctx, m.source)
        src_nullable = True if source_col is None else bool(source_col.nullable)
        # STOP_COLUMN / CAST+COERCE invent NULL into the primary table — refuse on
        # NOT NULL destinations even when samples look clean (Validate≠write gap).
        if _risk_cleared(m) and _continue_policy_disposition(m) == "null_cell":
            label = (
                f"NOT NULL contract: {m.source} → {m.target} "
                f"({target.inferred_type}) rejects NULL invent — "
                "STOP_COLUMN / coerce continue-policy cannot bind NULL into a "
                "required column; remap, use QUARANTINE_ROW, or widen nullability"
            )
            issues.append(label)
            issues_detail.append({
                "source": m.source,
                "target": m.target,
                "source_type": source_col.inferred_type if source_col else "",
                "target_type": target.inferred_type,
                "severity": "block",
                "not_null_contract": True,
                "null_invent_policy_blocked": True,
                "suggested_fix": (
                    "Use QUARANTINE_ROW / SKIP_ROW, or remap so the destination "
                    "column is nullable / has a DEFAULT"
                ),
            })
            continue
        null_samples = 0
        for row in sample_rows[:200]:
            if not isinstance(row, dict):
                continue
            val = _row_cell(row, m.source, None)
            if _sample_is_sql_null_for_not_null(val, target.inferred_type):
                null_samples += 1
        if null_samples and _risk_cleared(m) and _continue_policy_disposition(m) == "holdout":
            # A signed continue-policy (QUARANTINE_ROW / SKIP_ROW / default
            # CAST_AND_CONTINUE) holds the NULL row out on the write; every
            # writer routes a NULL bound for a NOT NULL column through the
            # per-cell policy. Blocking here failed the whole job over the
            # one row the operator signed to quarantine (D25).
            warnings.append(
                f"NOT NULL contract: {m.source} → {m.target} "
                f"({target.inferred_type}) rejects NULL — {null_samples} "
                "empty/null sample value(s) held out by the signed Risk Contract"
            )
        elif null_samples:
            label = (
                f"NOT NULL contract: {m.source} → {m.target} "
                f"({target.inferred_type}) rejects NULL — "
                f"{null_samples} empty/null sample value(s)"
            )
            issues.append(label)
            issues_detail.append({
                "source": m.source,
                "target": m.target,
                "source_type": source_col.inferred_type if source_col else "",
                "target_type": target.inferred_type,
                "severity": "block",
                "not_null_contract": True,
                "null_samples": null_samples,
            })
        elif src_nullable and sample_rows:
            # Mongo/file introspect defaults nullable=True — clean samples must not
            # false-block every NOT NULL destination column.
            warnings.append(
                f"NOT NULL contract: {m.source} → {m.target} — source marked nullable; "
                f"{len(sample_rows[:200])} sample row(s) have no nulls"
            )
        elif src_nullable and not sample_rows:
            warnings.append(
                f"NOT NULL contract: {m.source} → {m.target} — source marked nullable "
                "(no samples to prove non-null)"
            )

    sample_n = int(report.get("sampled_rows") or 0) if isinstance(report, dict) else 0
    g3_scope = evidence_scope(
        kind="schema_contract",
        sample_rows=sample_n or None,
        columns=len(ctx.plan.mappings),
        coverage="sample" if sample_n else "full_schema",
        note=(
            f"{sample_n} preview rows · value-aware coercion"
            if sample_n
            else "Declared types only — no sample values"
        ),
    )

    # Fail-closed: never invent PASS when every mapping was skipped (empty dest,
    # missing stamps, or omit-only plans with unexamined create-new rows).
    active = [
        m
        for m in ctx.plan.mappings
        if not _is_intentional_omit_mapping(m) and getattr(m, "target", None)
    ]
    if active and examined == 0:
        return _block(
            GateId.G3_SCHEMA_CONTRACT,
            (
                f"Schema contract unproven — {len(active)} mapping(s) could not be "
                f"examined ({skipped_missing_dest} missing dest/target_type)"
            ),
            start,
            _with_scope(
                {
                    "issues": issues
                    or [
                        "No destination columns and no stamped target_type — "
                        "cannot prove schema contract"
                    ],
                    "issues_detail": issues_detail,
                    "warnings": warnings,
                    "examined": examined,
                    "skipped_missing_dest": skipped_missing_dest,
                    "rule_id": "g3_schema_contract.unexamined",
                    "remediation_kind": "confirm_destination_schema",
                },
                g3_scope,
            ),
        )

    if issues:
        # Lenient quarantines the bad cells and still loads the good rows.
        # A missing destination stamp (examined == 0) already returned above.
        refused_by_probe = _probe_refused_columns(by_source) & {
            str(d.get("source") or "") for d in issues_detail if isinstance(d, dict)
        }
        if _holds_out(mode, record_batch=_record_batch_source(ctx)) and not refused_by_probe:
            return _pass(
                GateId.G3_SCHEMA_CONTRACT,
                (
                    f"{len(issues)} type coercion issue(s) will quarantine; "
                    "good rows still load"
                ),
                start,
                _with_scope(
                    {
                        "issues": issues,
                        "issues_detail": issues_detail,
                        "warnings": warnings,
                        "accepted_width_narrowings": accepted_width_narrowings,
                        "rule_id": "g3_schema_contract.lenient_quarantine",
                        "quarantine": True,
                        "validation_mode": mode,
                    },
                    g3_scope,
                ),
            )
        # Sample-proven or strict declared write hazards always block Validate.
        # The count alone left the operator guessing which column and why
        # (a NULL into NOT NULL read as "type coercion"); name the first.
        first_issue = str(issues[0]).strip()[:240]
        return _block(
            GateId.G3_SCHEMA_CONTRACT,
            f"{len(issues)} type coercion issue(s)"
            + (
                _first_sample_reason(issues_detail)
                or (f": {first_issue}" if first_issue else "")
            ),
            start,
            _with_scope(
                {
                    "issues": issues,
                    "issues_detail": issues_detail,
                    "warnings": warnings,
                    "accepted_width_narrowings": accepted_width_narrowings,
                    "rule_id": "g3_schema_contract.lossy_coercion",
                    "remediation_kind": "change_target_type",
                },
                g3_scope,
            ),
        )
    if warnings:
        # Sentinel-null / wire-normalize risks are not "verified clean".
        has_null_loss = any(
            int(d.get("sentinel_nulls") or 0) > 0 for d in issues_detail
        )
        msg = (
            f"Schema contract — {len(warnings)} coercion risk(s) on sample "
            f"({'values may become NULL' if has_null_loss else 'review recommended'})"
        )
        return _pass(
            GateId.G3_SCHEMA_CONTRACT,
            msg,
            start,
            _with_scope(
                {
                    "warnings": warnings,
                    "issues_detail": issues_detail,
                    "accepted_width_narrowings": accepted_width_narrowings,
                },
                g3_scope,
            ),
        )
    return _pass(
        GateId.G3_SCHEMA_CONTRACT,
        "Schema contract valid",
        start,
        _with_scope(
            {"accepted_width_narrowings": accepted_width_narrowings},
            g3_scope,
        ),
    )


def _is_intentional_omit_mapping(m: Any) -> bool:
    if getattr(m, "intentional_omit", False):
        return True
    raw = str(getattr(m, "transform", None) or "").strip().lower()
    return raw in {"omit", "intentional_omit", "drop", "exclude"}


def _is_lossy_mapping(m: Any) -> bool:
    return mapping_is_lossy(m)


def _requires_risk_ack(m: Any) -> bool:
    """Lossy casts, type narrowing, and value-mutating transforms need a contract."""
    return mapping_requires_risk_contract(m)


def _is_structural_review_mapping(m: Any) -> bool:
    """STRUCT flatten / specialty identity cannot clear via bare user_override."""
    return mapping_is_structural_review(m)


def _mapping_field(m: Any, name: str, default: Any) -> Any:
    """A ColumnMapping attribute or a stored mapping row's key, typed like the model."""
    raw = m.get(name, default) if isinstance(m, dict) else getattr(m, name, default)
    if isinstance(default, bool):
        return bool(raw)
    if isinstance(default, float):
        try:
            return float(raw if raw is not None else default)
        except (TypeError, ValueError):
            return float(default)
    return raw if raw not in (None, "") else default


def g4_confidence_floor(threshold: Any) -> float:
    """G4's confidence floor for a plan's threshold. Client fail-closed: the Map
    threshold is the floor; never below 0.55, 0.85 when unset. One owner for the
    gate and for a schedule save (QA C10)."""
    return max(0.55, float(threshold or 0.85))


def _pair(m: Any) -> str:
    return f"{_mapping_field(m, 'source', '?')}→{_mapping_field(m, 'target', '?')}"


def mapping_confidence_layers(
    active: list[Any], confidence_floor: float
) -> list[tuple[str, str, list[str]]]:
    """G4's mapping findings, as ``(layer, message, names)``; empty means pass.

    One owner for the confidence floor and its clearances: the G4 gate judges a
    plan's ColumnMappings with it, and a schedule save judges the mapping rows
    it stores with it (QA C10), so a schedule cannot be saved that every run
    would refuse here. ``active`` excludes intentional omissions.
    """
    # Every layer is judged on every run and reported together. Returning on
    # the first one made the operator sign a contract for ``d`` only to be
    # refused next on ``amt``/``qty`` below the floor (D26).
    layers: list[tuple[str, str, list[str]]] = []

    # Lossy / mutate / narrowing cannot clear via bare user_override or boolean ack.
    risk_unacked = [
        m for m in active if _requires_risk_ack(m) and not _risk_cleared(m)
    ]
    if risk_unacked:
        names = [_pair(m) for m in risk_unacked]
        layers.append((
            "risk_unacknowledged",
            f"{len(risk_unacked)} mapping(s) require a signed Migration Risk Contract "
            "with a continue execution policy (lossy/narrowing/mutate)",
            names,
        ))

    # STRUCT flatten / specialty — boolean ack alone is insufficient.
    structural_unacked = [
        m
        for m in active
        if (
            (_mapping_field(m, "requires_review", False) or _is_structural_review_mapping(m))
            and _is_structural_review_mapping(m)
            and not _risk_cleared(m)
        )
    ]
    if structural_unacked:
        names = [_pair(m) for m in structural_unacked]
        layers.append((
            "structural_unacknowledged",
            f"{len(structural_unacked)} STRUCT/specialty mapping(s) require a "
            "signed Migration Risk Contract",
            names,
        ))

    # A verified continue-policy contract names this exact source → target
    # pair with an approver and a reason: an operator approval at least as
    # strong as ``user_override``. The plan signs one on any flagged mapping;
    # ignoring it here left a signed approval unable to clear (D197).
    low_confidence = [
        m
        for m in active
        if _mapping_field(m, "confidence", 0.0) < confidence_floor
        and not _mapping_field(m, "user_override", False)
        and not _requires_risk_ack(m)
        and not _risk_cleared(m)
    ]
    if low_confidence:
        names = [f"{_pair(m)} ({_mapping_field(m, 'confidence', 0.0):.2f})" for m in low_confidence]
        shown = ", ".join(names[:8])
        extra = f" (+{len(names) - 8} more)" if len(names) > 8 else ""
        layers.append((
            "low_confidence",
            f"{len(low_confidence)} mapping(s) below floor {confidence_floor}: {shown}{extra}",
            names,
        ))

    flagged = {id(m) for m in low_confidence}
    ambiguous = [
        m
        for m in active
        if _mapping_field(m, "requires_review", False)
        and id(m) not in flagged
        and not _mapping_field(m, "user_override", False)
        and not _requires_risk_ack(m)
        and not _is_structural_review_mapping(m)
        and not _risk_cleared(m)
    ]
    if ambiguous:
        names = [
            f"{_pair(m)} (gap {_mapping_field(m, 'score_gap', 1.0):.2f})"
            for m in ambiguous
        ]
        shown = ", ".join(names[:8])
        extra = f" (+{len(names) - 8} more)" if len(names) > 8 else ""
        layers.append((
            "ambiguous_mappings",
            f"{len(ambiguous)} ambiguous mapping(s) require review: {shown}{extra}",
            names,
        ))

    return layers


def gate_g4_mapping_confidence(ctx: PreflightContext) -> GateResult:
    start = time.perf_counter()
    # Client fail-closed: Map threshold is the G4 floor. Soft band (threshold−0.3)
    # previously let low-confidence exact-name remaps pass into Execute.
    confidence_floor = g4_confidence_floor(ctx.plan.confidence_threshold)
    active = [m for m in ctx.plan.mappings if not _is_intentional_omit_mapping(m)]
    g4_scope = evidence_scope(
        kind="mapping_confidence",
        columns=len(active),
        coverage="full_schema",
        note="All mapped columns · confidence classes (not a row scan)",
    )
    mapped_targets = {m.target.lower() for m in active if m.target}
    unmapped_required = [
        r for r in ctx.plan.required_targets if r.lower() not in mapped_targets
    ]
    if unmapped_required:
        return _block(
            GateId.G4_MAPPING_CONFIDENCE,
            f"Required fields unmapped: {', '.join(unmapped_required)}",
            start,
            _with_scope({"unmapped": unmapped_required}, g4_scope),
        )

    layers = mapping_confidence_layers(active, confidence_floor)

    if layers:
        head = layers[0][1]
        rest = "; ".join(msg for _key, msg, _names in layers[1:])
        return _block(
            GateId.G4_MAPPING_CONFIDENCE,
            head + (f" · also: {rest}" if rest else ""),
            start,
            _with_scope({key: names for key, _msg, names in layers}, g4_scope),
        )
    return _pass(
        GateId.G4_MAPPING_CONFIDENCE,
        f"All {len(active)} mappings meet confidence floor",
        start,
        _with_scope({}, g4_scope),
    )


def _issue_text(issue: Any) -> str:
    if isinstance(issue, str):
        return issue
    if isinstance(issue, dict):
        for key in ("message", "error", "reason", "detail"):
            val = issue.get(key)
            if val:
                col = issue.get("column") or issue.get("source") or issue.get("field")
                return f"{col}: {val}" if col else str(val)
        return str(issue)
    return str(issue)


def _block_message(prefix: str, issues: list[Any]) -> str:
    texts = [_issue_text(i) for i in issues if i]
    texts = [t for t in texts if t]
    if not texts:
        return f"{prefix} — unknown issue"
    head = texts[0]
    if len(texts) == 1:
        return f"{prefix}: {head}"
    return f"{prefix}: {head} (+{len(texts) - 1} more)"


def gate_g5_dry_run(ctx: PreflightContext) -> GateResult:
    start = time.perf_counter()
    passed, errors = ctx.run_dry_run()
    # Parity with G8: continue-policy Risk Contracts hold out cast failures —
    # they must not keep Sample dry-run blocked after Accept · cast & continue.
    from preflight.risk_contract import partition_transform_dry_run_errors

    hard_errors, contracted = partition_transform_dry_run_errors(
        list(errors or []),
        list(ctx.plan.mappings or []),
    )
    # The engine routes its own holdout lines ("holdout src→tgt") to
    # ``contracted``; a column the probe refused is never one of them.
    contracted, refused_lines = _split_refused(contracted, _probe_refused_columns(_probe_columns(ctx)))
    hard_errors = [*hard_errors, *refused_lines]
    details: dict[str, Any] = {
        "errors": list(hard_errors[:20]),
        "contracted_holdouts": list(contracted[:20]),
        "contracted_holdout_count": len(contracted),
    }
    if hard_errors:
        details["kind"] = "transform_errors"
    dry_meta = getattr(ctx, "_last_dry_run_meta", None)
    if isinstance(dry_meta, dict):
        details.update({k: v for k, v in dry_meta.items() if k not in details})

    scanned = int(details.get("sample_rows_scanned") or 0)
    available = int(details.get("sample_rows_available") or scanned or 0)
    g5_scope = evidence_scope(
        kind="transform_dry_run",
        sample_rows=scanned or None,
        available_rows=available or None,
        columns=len(ctx.plan.mappings),
        coverage="sample",
        note="Preview sample only — not a full-table transform proof",
    )
    details = _with_scope(details, g5_scope)

    if hard_errors:
        mode = (getattr(ctx.plan, "validation_mode", "") or "strict").strip().lower()
        structural = [
            line
            for line in hard_errors
            if str(line).lower().startswith("source column missing")
            or "no sample" in str(line).lower()
        ]
        refused_by_probe = _probe_refused_columns(_probe_columns(ctx))
        if (
            _holds_out(mode, record_batch=_record_batch_source(ctx))
            and not structural
            and not _lines_name_columns(hard_errors, refused_by_probe)
        ):
            # Mixed or bad cells are holdouts. The writer quarantines them.
            # The gate must not refuse the load before that write runs.
            details["contracted_holdouts"] = list(hard_errors[:20])
            details["contracted_holdout_count"] = len(hard_errors)
            details["errors"] = []
            details["kind"] = "quarantine"
            details["validation_mode"] = mode
            return _pass(
                GateId.G5_DRY_RUN,
                (
                    f"Sample cast failures on {len(hard_errors)} finding(s) will "
                    "quarantine; the rest of the file will load — not a clean pass"
                ),
                start,
                details,
            )
        details["issue_texts"] = [_issue_text(i) for i in hard_errors[:20]]
        return _block(
            GateId.G5_DRY_RUN,
            _block_message("Dry-run failed", hard_errors),
            start,
            details,
        )
    # Contracted-only failures: gate does not hard-block Execute, but must not
    # claim a clean "passed" — auditors reject "dry-run passed" beside holdouts.
    if contracted:
        details["note"] = (
            "Continue-policy Risk Contract holdouts on sample — hard transforms "
            "cleared; cast failures quarantine/hold out at write (not silent invent). "
            "This is not a clean transform pass."
        )
        details["transform_status"] = "completed_with_contracted_holdouts"
    elif not passed and not errors:
        # run_dry_run returned False with empty errors (rare adapter failure).
        return _block(
            GateId.G5_DRY_RUN,
            "Dry-run failed — no sample transform proof",
            start,
            details,
        )
    if contracted and not hard_errors:
        rows_bit = (
            f" ({int(details.get('sample_rows_scanned', 0))} preview rows)"
            if details.get("sample_rows_scanned")
            else ""
        )
        engine_holdouts = [
            line for line in contracted if str(line).lower().startswith("holdout ")
        ]
        if engine_holdouts and len(engine_holdouts) == len(contracted):
            message = (
                f"Sample cast failures on {len(engine_holdouts)} column(s) will "
                f"quarantine{rows_bit}; the rest of the file will load — "
                "not a clean pass"
            )
        else:
            message = (
                f"Sample transform completed with {len(contracted)} contracted "
                f"holdout(s){rows_bit} — not a clean pass; holdouts quarantine at write"
            )
        return _pass(
            GateId.G5_DRY_RUN,
            message,
            start,
            details,
        )
    if details.get("source_measured_empty"):
        details["evidence_scope"] = evidence_scope(
            kind="transform_dry_run",
            sample_rows=0,
            available_rows=0,
            columns=len(ctx.plan.mappings),
            coverage="full_selected",
            note="Source read returned 0 rows — nothing to transform",
        )
        return _pass(
            GateId.G5_DRY_RUN,
            "Source holds 0 rows (read, not assumed) — no value to transform; "
            "Execute creates the destination and reconciles 0 = 0",
            start,
            details,
        )
    return _pass(
        GateId.G5_DRY_RUN,
        (
            "Sample transform dry-run passed"
            + (
                f" ({int(details.get('sample_rows_scanned', 0))} preview rows)"
                if details.get("sample_rows_scanned")
                else ""
            )
        ),
        start,
        details,
    )


_DRIFT_DDL_NOISE = (
    "schema changed since last mapping revision",
    "source schema changed",
    "destination schema changed",
)


def _is_drift_noise_issue(text: str) -> bool:
    lower = (text or "").lower()
    return any(marker in lower for marker in _DRIFT_DDL_NOISE)


def _g6_sample_identity(ctx: PreflightContext, dest_kind: str) -> tuple[list[str], list[str]]:
    """Source and target columns of the identity the sample probe must check.

    A composite contract is every column. The comma-joined form is not one
    column name, and a partial composite does not fall through to a guessed id.
    """
    from services.primary_key import resolve_primary_key_columns

    return resolve_primary_key_columns(
        mappings=ctx.plan.mappings,
        source_columns=[c.name for c in ctx.plan.source.columns],
        dest_kind=dest_kind,
        validation_mode=ctx.plan.validation_mode,
        purpose="uniqueness",
        destination_pk_columns=getattr(ctx.plan, "destination_pk_columns", None) or None,
        contract_primary_key=getattr(ctx.plan, "contract_primary_key", None) or None,
        stream_contracts=getattr(ctx.plan, "stream_contracts", None),
        stream_name=str(getattr(ctx.plan, "stream_name", "") or ""),
    )


def _g6_identity_label(columns: list[str]) -> str | None:
    if not columns:
        return None
    if len(columns) == 1:
        return columns[0]
    return ", ".join(columns)


def _g6_mysql_key_refusal(ctx: PreflightContext, dest_kind: str) -> str | None:
    """Operator refusal when a create-new MySQL upsert key would land on a LOB.

    The writer refuses the same key before CREATE (A-1170); asking the same
    shared rule here moves that refusal to Validate, before the job starts.
    """
    if dest_kind not in {"mysql", "mariadb"} or ctx.plan.destination.table_exists is not False:
        return None
    try:
        from services.schema_fidelity import mysql_key_compatible_types
        from services.sync_cursor import requires_upsert
        from services.type_system import materialize_dest_ddl
    except ImportError:
        return None
    if not requires_upsert(str(ctx.plan.sync_mode or "")):
        return None
    _sources, key_targets = _g6_sample_identity(ctx, dest_kind)
    if not key_targets:
        return None
    declared = {c.name: c.inferred_type for c in ctx.plan.source.columns}
    target_cols: list[str] = []
    target_types: list[str] = []
    mappings: list[dict[str, str]] = []
    for m in ctx.plan.mappings:
        if not m.target:
            continue
        target_cols.append(m.target)
        target_types.append(
            m.target_type or materialize_dest_ddl(dest_kind, declared.get(m.source) or "string")
        )
        mappings.append({"source": m.source, "target": m.target})
    _types, refusal = mysql_key_compatible_types(
        table_name=str(getattr(ctx.plan, "stream_name", "") or ""),
        conflict_columns=list(key_targets),
        target_cols=target_cols,
        target_types=target_types,
        mappings=mappings,
        column_types=declared,
    )
    return refusal


def _g6_dynamodb_key_refusal(
    ctx: PreflightContext, dest_kind: str
) -> str | None:
    if dest_kind not in {"dynamodb", "amazon_dynamodb", "dynamo", "dyn"}:
        return None
    if ctx.plan.destination.table_exists is False:
        # Create-new: the writer builds the table from these columns and the
        # HASH key. Refuse here, before Confirm, when it cannot (D298).
        try:
            from connectors.dynamodb_writer import dynamodb_create_refusal
        except ImportError:
            return None
        _sources, key_targets = _g6_sample_identity(ctx, dest_kind)
        rows = [
            {
                "source": str(getattr(mapping, "source", "") or ""),
                "target": str(getattr(mapping, "target", "") or ""),
                "assignment_strategy": str(
                    getattr(mapping, "assignment_strategy", "") or ""
                ),
                "intentional_omit": bool(getattr(mapping, "intentional_omit", False)),
            }
            for mapping in (ctx.plan.mappings or [])
        ]
        return dynamodb_create_refusal(rows, conflict_columns=key_targets) or None
    if ctx.plan.destination.table_exists is not True:
        return None
    try:
        from connectors.dynamodb_schema import (
            DynamoTableSchema,
            key_contract_violations,
            log_key_refusal,
        )
    except ImportError:
        return None

    rows = list(getattr(ctx.plan, "destination_dynamo_key_schema", []) or [])
    if not rows:
        return "DynamoDB existing table key schema is unavailable — refuse Validate without a HASH/RANGE contract"
    try:
        schema = DynamoTableSchema.from_key_schema_rows(
            rows,
            getattr(ctx.plan, "destination_dynamo_index_attributes", {}) or {},
        )
    except (TypeError, ValueError) as exc:
        return f"DynamoDB existing table key schema is invalid — refuse Validate: {exc}"

    source_types = {
        str(column.name): str(column.inferred_type or "")
        for column in (ctx.plan.source.columns or [])
    }
    mappings = [
        {
            "source": str(getattr(mapping, "source", "") or ""),
            "target": str(getattr(mapping, "target", "") or ""),
            "source_type": getattr(mapping, "source_type", None)
            or source_types.get(str(getattr(mapping, "source", "") or "")),
            "target_type": getattr(mapping, "target_type", None),
            "dest_type": getattr(mapping, "dest_type", None),
            "intentional_omit": bool(
                getattr(mapping, "intentional_omit", False)
            ),
        }
        for mapping in (ctx.plan.mappings or [])
    ]
    violations = key_contract_violations(
        schema,
        mappings=mappings,
        column_types=source_types,
    )
    table = str(
        getattr(ctx.plan, "destination_table", "")
        or getattr(ctx.plan, "stream_name", "")
        or ""
    )
    for violation in violations:
        log_key_refusal(
            phase="validate",
            table=table,
            column=violation.column,
            key_role=violation.key_role,
            expected_scalar=violation.expected_scalar,
            reason=violation.reason,
        )
    return "; ".join(str(violation) for violation in violations) if violations else None


def _g6_mysql_row_limit_refusal(ctx: PreflightContext, dest_kind: str) -> dict[str, Any] | None:
    """DATA-17: a create-new MySQL table past 1117 / 1118 limits, refused here.

    The writer asks the same rule before CREATE; asking it at Validate means the
    run never starts only to die with the raw driver error.
    """
    if dest_kind not in {"mysql", "mariadb"} or ctx.plan.destination.table_exists is not False:
        return None
    try:
        from services.mysql_row_limits import mysql_create_limit_refusal
        from services.type_system import materialize_dest_ddl
    except ImportError:
        return None
    declared = {c.name: c.inferred_type for c in ctx.plan.source.columns}
    cols: list[str] = []
    types: list[str] = []
    for m in ctx.plan.mappings:
        if not m.target or _is_intentional_omit_mapping(m) or m.target in cols:
            continue
        cols.append(m.target)
        types.append(m.target_type or materialize_dest_ddl(dest_kind, declared.get(m.source) or "string"))
    _sources, key_targets = _g6_sample_identity(ctx, dest_kind)
    return mysql_create_limit_refusal(
        cols, types, key_cols=key_targets,
        table=str(getattr(ctx.plan.destination, "table", "") or getattr(ctx.plan, "stream_name", "") or ""),
    )


def gate_g6_target_ddl(ctx: PreflightContext) -> GateResult:
    start = time.perf_counter()

    def _scope(
        details: dict | None = None,
        *,
        coverage: str = "declared_ddl",
        note: str = "DDL / identity checks",
    ) -> dict[str, Any]:
        return _with_scope(
            details or {},
            evidence_scope(kind="target_ddl", coverage=coverage, note=note),
        )

    if not ctx.plan.destination.connected:
        return _block(
            GateId.G6_TARGET_DDL,
            "Gate-6 cannot prove target DDL — destination not connected (complete G2 first)",
            start,
            _scope(
                {"reason": ctx.plan.destination.error or "not_connected"},
                coverage="none",
                note="Refuse Execute unlock without destination connectivity for DDL proof",
            ),
        )

    dest_kind = (ctx.plan.destination.db_type or "").lower()
    # Elasticsearch has no relational DDL, so the schemaless branch below does
    # not run and a keyless overwrite used to pass with upsert_key ''. The
    # writer then created an empty index and rejected every row (D301). The
    # refusal is the writer's, before any index exists.
    try:
        from services.primary_key import (
            _is_elasticsearch_kind,
            elasticsearch_identity_refusal,
        )

        if _is_elasticsearch_kind(dest_kind):
            estimate = int(getattr(ctx.plan.source, "row_count_estimate", 0) or 0)
            es_refusal = elasticsearch_identity_refusal(
                ctx.plan.mappings,
                row_count=estimate or None,
                contract_primary_key=getattr(ctx.plan, "contract_primary_key", None),
                stream_contracts=getattr(ctx.plan, "stream_contracts", None),
                stream_name=str(getattr(ctx.plan, "stream_name", "") or ""),
            )
            if es_refusal:
                return _block(
                    GateId.G6_TARGET_DDL,
                    es_refusal,
                    start,
                    _scope(
                        {
                            "issues": [es_refusal],
                            "rule_id": "g6_target_ddl.elasticsearch_identity",
                            "remediation_kind": "set_primary_key",
                            "upsert_key": "",
                        },
                        coverage="declared_ddl",
                        note="Elasticsearch document identity required before index create",
                    ),
                )
    except Exception as exc:
        logging.getLogger(__name__).warning(
            "Elasticsearch identity gate skipped: %s", exc, exc_info=exc
        )
    schemaless = is_schemaless_dest(dest_kind)
    # Host apps must never fold fingerprint drift into DDL. Scrub defensively so
    # a stale process cannot block Redis/Mongo/Dynamo as "Target DDL incompatible".
    raw_issues = [str(i) for i in (ctx.plan.ddl_issues or [])]
    ddl_issues = [i for i in raw_issues if not _is_drift_noise_issue(i)]
    scrubbed = len(raw_issues) - len(ddl_issues)

    require_unique = True
    try:
        from services.primary_key import sync_requires_unique_identity

        require_unique = sync_requires_unique_identity(
            getattr(ctx.plan, "sync_mode", "") or "",
            dest_kind=dest_kind,
        )
    except Exception:
        require_unique = True

    # Append/overwrite: strip inferred-PK uniqueness noise from host DDL issues so
    # operators who already chose Full refresh · Append are not told to "switch sync mode".
    if not require_unique:
        before = len(ddl_issues)
        ddl_issues = [
            i
            for i in ddl_issues
            if "duplicate" not in i.lower()
            and "primary key candidate" not in i.lower()
            and "unique constraint" not in i.lower()
        ]
        scrubbed += before - len(ddl_issues)

    if schemaless:
        # Document stores have no CREATE/ALTER contract. Only identity-key
        # uniqueness in the sample can fail this gate.
        pk_sources: list[str] = []
        pk_targets: list[str] = []
        try:
            pk_sources, pk_targets = _g6_sample_identity(ctx, dest_kind)
        except Exception:  # noqa: BLE001 — identity import must not skip the gate
            for m in ctx.plan.mappings:
                if m.target and str(m.target).lower() == "_id":
                    pk_sources, pk_targets = [m.source], [m.target]
                    break
        pk_src = _g6_identity_label(pk_sources)
        pk_tgt = _g6_identity_label(pk_targets)
        dynamo_refusal = _g6_dynamodb_key_refusal(ctx, dest_kind)
        if dynamo_refusal:
            return _block(
                GateId.G6_TARGET_DDL,
                dynamo_refusal,
                start,
                _scope(
                    {
                        "issues": [dynamo_refusal],
                        "rule_id": "g6_target_ddl.dynamo_key_contract",
                        "remediation_kind": "fix_key_mapping",
                    },
                    coverage="declared_ddl",
                    note="DynamoDB table and index key contract",
                ),
            )
        if pk_targets:
            # Append/overwrite: sample uniqueness is not a DDL contract unless dest has PK.
            try:
                from services.primary_key import sync_requires_unique_identity

                if not sync_requires_unique_identity(
                    getattr(ctx.plan, "sync_mode", "") or "",
                    dest_kind=dest_kind,
                ):
                    return _pass(
                        GateId.G6_TARGET_DDL,
                        "Schemaless destination — uniqueness not required for this sync mode",
                        start,
                        _scope(
                            {"schemaless": True, "sync_mode": getattr(ctx.plan, "sync_mode", "")},
                            coverage="n/a",
                            note="Schemaless · uniqueness not required for sync mode",
                        ),
                    )
            except Exception as exc:
                logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
            dupes = ctx.probe_unique_constraint(list(pk_targets))
            if dupes and not _plan_keeps_last(ctx):
                return _block(
                    GateId.G6_TARGET_DDL,
                    f"UNIQUE constraint would fail on {pk_tgt} — {len(dupes)} duplicate group(s)",
                    start,
                    _scope(
                        {
                            "sample_duplicates": dupes[:5],
                            "primary_key": {"source": pk_src, "target": pk_tgt},
                            "rule_id": "g6_target_ddl.unique",
                            "remediation_kind": "fix_source_keys",
                        },
                        coverage="sample",
                        note="Sample uniqueness probe on identity key",
                    ),
                )
        else:
            # Key-addressed / upsert destinations must resolve an identity key.
            try:
                from services.primary_key import missing_identity_blocks

                if missing_identity_blocks(
                    getattr(ctx.plan, "sync_mode", "") or "",
                    dest_kind=dest_kind,
                ):
                    return _block(
                        GateId.G6_TARGET_DDL,
                        "Identity key required — set Primary key on Map or "
                        "Identity key in Advanced settings before Run to a "
                        "key-addressed destination",
                        start,
                        _scope(
                            {
                                "schemaless": True,
                                "rule_id": "g6_target_ddl.missing_identity",
                                "remediation_kind": "set_primary_key",
                                "dest_kind": dest_kind,
                            },
                            coverage="n/a",
                            note="Identity key required for key-addressed destination",
                        ),
                    )
            except Exception as exc:
                logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
        kv_collision = getattr(ctx, "destination_collision", None)
        if (
            kv_collision is not None
            and getattr(kv_collision, "findings", None)
            and getattr(kv_collision, "key_enforced", False)
            and not getattr(kv_collision, "idempotent_apply", False)
            and str(getattr(ctx.plan, "duplicate_policy", "") or "").strip().lower()
            not in {"dedupe_skip", "skip_duplicates", "upsert", "merge"}
        ):
            # CLM-16: a key-addressed store (Redis, DynamoDB) refuses an append
            # onto a stored key at run time, after the rows before it landed.
            found = list(kv_collision.findings)
            key = getattr(kv_collision, "key_column", "") or "identity key"
            kv_mode = (getattr(ctx.plan, "validation_mode", "") or "strict").strip().lower()
            if kv_mode != "strict":
                # Balanced / lenient hold a refused row out instead of stopping:
                # the stored keys keep their values (SET NX) and the run lands
                # the rest — a note, not a refusal (sync-mode matrix contract).
                return _warn(
                    GateId.G6_TARGET_DDL,
                    (
                        f"Destination already stores {len(found)} key(s) of this batch on {key} "
                        f"(e.g. {found[0].get('value')}): an append keeps the stored values, and "
                        f"{kv_mode} validation holds those rows out of this run."
                    ),
                    start,
                    _scope(
                        {
                            "collision_count": len(found),
                            "rule_id": "g6_target_ddl.append_key_collision_held_out",
                            "validation_mode": kv_mode,
                        },
                        coverage="sample",
                        note="Destination key collision probe on append batch",
                    ),
                )
            return _block(
                GateId.G6_TARGET_DDL,
                (
                    f"Destination already stores {len(found)} key(s) of this batch on {key} "
                    f"(e.g. {found[0].get('value')}): an append never overwrites a stored key, "
                    "so the run would stop part-way. Use upsert to update them, or set the "
                    "duplicate policy to dedupe_skip to keep them and load only new keys."
                ),
                start,
                _scope(
                    {
                        "sample_collisions": found[:5],
                        "collision_count": len(found),
                        "key_enforced": True,
                        "primary_key": {"target": key},
                        "sync_mode": getattr(ctx.plan, "sync_mode", ""),
                        "rule_id": "g6_target_ddl.append_key_collision",
                        "remediation_kind": "change_sync_mode",
                        "error_code": "APPEND_KEY_ALREADY_STORED",
                    },
                    coverage="sample",
                    note="Destination key collision probe on append batch",
                ),
            )
        return _pass(
            GateId.G6_TARGET_DDL,
            "Schemaless destination — no DDL contract (identity key checked)",
            start,
            _scope(
                {
                    "schemaless": True,
                    "scrubbed_drift_issues": scrubbed,
                    "primary_key": {"source": pk_src, "target": pk_tgt},
                },
                coverage="n/a",
                note="Schemaless destination — no CREATE/ALTER contract",
            ),
        )

    if ddl_issues:
        head = ddl_issues[0]
        msg = head if len(ddl_issues) <= 1 else f"{head} (+{len(ddl_issues) - 1} more)"
        return _block(
            GateId.G6_TARGET_DDL,
            msg,
            start,
            _scope(
                {
                    "issues": ddl_issues,
                    "rule_id": "g6_target_ddl.incompatible",
                    "remediation_kind": "fix_ddl",
                    "scrubbed_drift_issues": scrubbed,
                },
                note="Declared DDL compatibility issues",
            ),
        )

    row_limit = _g6_mysql_row_limit_refusal(ctx, dest_kind)
    if row_limit:
        return _block(
            GateId.G6_TARGET_DDL,
            str(row_limit["message"]),
            start,
            _scope(
                {
                    "issues": [row_limit["message"]],
                    "rule_id": "g6_target_ddl.mysql_row_limit",
                    "remediation_kind": "fix_ddl",
                    "error_code": row_limit["code"],
                    "columns": row_limit["columns"],
                },
                note="MySQL CREATE TABLE column and row-size limits",
            ),
        )

    key_refusal = _g6_mysql_key_refusal(ctx, dest_kind)
    if key_refusal:
        return _block(
            GateId.G6_TARGET_DDL,
            key_refusal,
            start,
            _scope(
                {
                    "issues": [key_refusal],
                    "rule_id": "g6_target_ddl.mysql_lob_key",
                    "remediation_kind": "fix_ddl",
                },
                note="MySQL upsert key must be an indexable carrier",
            ),
        )

    # ddl_compatible=False with only drift noise (or empty issues) is a host bug —
    # do not block Execute on a false DDL signal.
    if not ctx.plan.ddl_compatible and not ddl_issues:
        return _pass(
            GateId.G6_TARGET_DDL,
            "Target DDL compatible (ignored empty/drift-only incompatibility flag)",
            start,
            _scope(
                {"scrubbed_drift_issues": scrubbed, "host_flag_ignored": True},
                note="Drift-only host flag ignored",
            ),
        )

    # Append into a table that already enforces this key: the write aborts on the
    # first stored key, so the verdict belongs here, not in a duplicate-key error
    # after Execute has started.
    _raw_choice = str(getattr(ctx.plan, "duplicate_policy", "") or "").strip().lower()
    keyed_choice = (
        "skip keys already stored"
        if _raw_choice in {"dedupe_skip", "skip_duplicates"}
        else "update keys already stored"
        if _raw_choice in {"upsert", "merge"}
        else ""
    )
    collision = getattr(ctx, "destination_collision", None)
    collision_proven = ""
    collision_unproven = ""
    collision_unreadable = False
    collision_evidence: dict[str, Any] = {}
    if collision is not None:
        collision_evidence = {
            "identity_basis": str(getattr(collision, "identity_basis", "") or ""),
            "status": str(getattr(collision, "status", "") or ""),
            "key_column": getattr(collision, "key_column", "") or "",
            "values_probed": int(getattr(collision, "values_probed", 0) or 0),
        }
        if not getattr(collision, "findings", None):
            key = collision_evidence["key_column"] or "identity key"
            if collision_evidence["status"] == "ran" and (
                getattr(collision, "identity_basis", "") == "full_row"
            ):
                # No key is declared anywhere: a repeated identity is not
                # detectable, only a byte-identical row. Never "no collision".
                collision_proven = (
                    "Target DDL compatible — no declared key; checked for exact "
                    "duplicate rows only"
                )
            elif collision_evidence["status"] == "ran":
                probed = [k for k in (getattr(collision, "probed_keys", None) or []) if k]
                keys = ", ".join(dict.fromkeys(probed)) if probed else key
                collision_proven = (
                    f"Target DDL compatible — append batch probed against stored "
                    f"{keys} values, no collision"
                )
            elif getattr(collision, "key_enforced", True) and collision_evidence[
                "status"
            ] in {"error", "timed_out"} and str(
                getattr(ctx.plan, "duplicate_policy", "") or ""
            ).strip().lower() not in {"dedupe_skip", "skip_duplicates", "upsert", "merge"}:
                # The stored keys could not be read (permission, missing
                # relation, timeout). Insert-every-row onto an enforced key
                # then either aborts mid-run or depends on a re-probe that
                # hits the same wall — an unresolved check never authorizes.
                collision_unreadable = True
                collision_unproven = (
                    f"Append key collision on {key} could not be checked "
                    f"({_probe_reason(collision, collision_evidence)}). "
                    "The destination enforces this key, so a stored key that repeats "
                    "aborts the insert. Grant read (SELECT) on the destination table "
                    "and re-run Validate, or choose Duplicate rows: skip or update "
                    "keys already stored."
                )
            elif getattr(collision, "key_enforced", True):
                if keyed_choice:
                    collision_unproven = (
                        f"Append key collision on {key} was not probed "
                        f"({_probe_reason(collision, collision_evidence)}) — Duplicate "
                        f"rows: {keyed_choice} resolves stored keys on the destination's "
                        "enforced key, so a repeated key does not abort the run."
                    )
                else:
                    collision_unproven = (
                        f"Append key collision on {key} was not probed "
                        f"({_probe_reason(collision, collision_evidence)}) — the "
                        "destination enforces this key, so Execute re-probes it and "
                        "refuses the run if a stored key repeats."
                    )
            else:
                collision_unproven = (
                    f"Append duplicate check on {key} did not run "
                    f"({_probe_reason(collision, collision_evidence)}). "
                    "A second copy of a stored row would land. Re-run Validate once "
                    "the destination can be read."
                )
    if collision is not None and getattr(collision, "findings", None):
        found = list(collision.findings)
        key = getattr(collision, "key_column", "") or "identity key"
        if getattr(collision, "idempotent_apply", False):
            # Resume: the overlap is the interrupted batch being re-delivered and
            # the writer resolves it on the enforced key. Blocking here leaves a
            # half-loaded destination with no forward path.
            return _pass(
                GateId.G6_TARGET_DDL,
                (
                    f"Resume re-delivery overlaps {len(found)} existing destination "
                    f"key(s) on {key} — applied idempotently on the enforced key "
                    "(at-least-once read, key-resolved write)."
                ),
                start,
                _scope(
                    {
                        "sample_collisions": found[:5],
                        "primary_key": {"target": key},
                        "sync_mode": getattr(ctx.plan, "sync_mode", ""),
                        "rule_id": "g6_target_ddl.append_key_collision_resume",
                        "probe_status": getattr(collision, "status", ""),
                        "values_probed": getattr(collision, "values_probed", 0),
                        "delivery": "at_least_once_idempotent_apply",
                        "delta_scope": getattr(collision, "delta_scope", {}) or {},
                    },
                    coverage="sample",
                    note="Destination key collision probe on resumed append batch",
                ),
            )
        delta_scope = getattr(collision, "delta_scope", {}) or {}
        enforced = bool(getattr(collision, "key_enforced", True))
        collision_count = len(found)
        chosen = str(getattr(ctx.plan, "duplicate_policy", "") or "")
        if (
            chosen in {"dedupe_skip", "upsert"}
            and getattr(collision, "identity_basis", "") != "full_row"
        ):
            # The operator chose how a stored key resolves. Whether the writer
            # can key the write is the upsert dest-key gate's call: it passes an
            # enforced key, discloses the unique index an ON CONFLICT engine
            # needs (approval required), and refuses a policy with no key.
            outcome = (
                "the stored rows stay and only new keys insert"
                if chosen == "dedupe_skip"
                else "the stored rows update and new keys insert"
            )
            enforcement = (
                ""
                if enforced
                else (
                    " The destination does not enforce this key, so the key "
                    "gate decides how the write is keyed."
                )
            )
            return _pass(
                GateId.G6_TARGET_DDL,
                (
                    f"{collision_count} key(s) in this batch are already stored on "
                    f"{key}. Duplicate policy {chosen} resolves them on that key: "
                    f"{outcome}.{enforcement}"
                ),
                start,
                _scope(
                    {
                        "sample_collisions": found[:5],
                        "collision_count": collision_count,
                        "key_enforced": enforced,
                        "primary_key": {"target": key},
                        "sync_mode": getattr(ctx.plan, "sync_mode", ""),
                        "duplicate_policy": chosen,
                        "rule_id": "g6_target_ddl.append_key_collision_resolved",
                        "probe_status": getattr(collision, "status", ""),
                        "values_probed": getattr(collision, "values_probed", 0),
                    },
                    coverage="sample",
                    note="Destination key collision probe on append batch",
                ),
            )
        if delta_scope:
            # The collision is inside the delta this cursor will re-read, so the
            # operator needs to know the key returns with a newer cursor value —
            # an append cannot store it twice.
            cause = (
                f"The rows after watermark {delta_scope.get('watermark')} on "
                f"{delta_scope.get('cursor_column')} carry {len(found)} key(s) the "
                f"destination already stores on {key}, so an append cannot store "
                "them again. Use sync mode incremental_deduped / incremental_upsert (or upsert) so an "
                "updated row replaces the stored one, or set the duplicate policy "
                "to dedupe_skip to keep the stored row and load only the new keys."
            )
        elif enforced:
            cause = (
                f"Append would duplicate {len(found)} existing destination key(s) on "
                f"{key} — the destination enforces uniqueness, so the insert aborts. "
                "Use sync mode incremental_deduped / incremental_upsert (or upsert) so an updated row "
                "replaces the stored one, or set the duplicate policy to dedupe_skip "
                "to keep the stored row and load only the new keys."
            )
        else:
            cause = (
                f"Append would store a second copy of {collision_count} row(s) the "
                f"destination already holds on {key}. The destination does not "
                "reject that insert, so the duplicate would land. Use sync mode "
                "incremental_deduped / incremental_upsert (or upsert), or set the "
                "duplicate policy to dedupe_skip to load only the new keys; or overwrite."
            )
        details = {
            "sample_collisions": found[:5],
            "collision_count": collision_count,
            "key_enforced": enforced,
            "primary_key": {"target": key},
            "sync_mode": getattr(ctx.plan, "sync_mode", ""),
            "rule_id": "g6_target_ddl.append_key_collision",
            "remediation_kind": "change_sync_mode",
            "probe_status": getattr(collision, "status", ""),
            "values_probed": getattr(collision, "values_probed", 0),
            "delta_scope": delta_scope,
        }
        # A heap stores the second copy. That is what append means on a table
        # with no key. incremental_append does it on purpose, including for a
        # key already stored: one new version per change, on every run (D377).
        # Resume is the exception: the same batch is re-delivered, and a heap
        # would store that overlap twice.
        from services.destination_key_collision_probe import (
            incremental_append_keeps_versions,
            unenforced_append_warns,
        )

        versioned_append = incremental_append_keeps_versions(
            str(getattr(ctx.plan, "sync_mode", "") or "")
        )
        if versioned_append and not enforced and delta_scope:
            cause = (
                f"{collision_count} key(s) in this batch already have a version "
                f"on {key}. incremental_append stores one new version per change. "
                "Use incremental_deduped or upsert when one row per key is required."
            )
        if unenforced_append_warns(
            enforced=enforced,
            resume_redelivery=bool(getattr(collision, "resume_redelivery", False)),
            has_delta_scope=bool(delta_scope),
            sync_mode=str(getattr(ctx.plan, "sync_mode", "") or ""),
        ):
            return _warn(
                GateId.G6_TARGET_DDL,
                cause,
                start,
                _scope(
                    details,
                    coverage="sample",
                    note="Destination key collision probe on append batch",
                ),
            )
        return _block(
            GateId.G6_TARGET_DDL,
            cause,
            start,
            _scope(
                details,
                coverage="sample",
                note="Destination key collision probe on append batch",
            ),
        )

    # Append/overwrite without a destination key still compared the batch above.
    # A finished probe owns the verdict. Falling through to "uniqueness not
    # required" hid both a clean check and a probe that never ran.
    if not require_unique and not (getattr(ctx.plan, "destination_pk_columns", None) or []):
        if collision_proven:
            return _pass(
                GateId.G6_TARGET_DDL,
                collision_proven,
                start,
                _scope(
                    {"scrubbed_drift_issues": scrubbed, "collision_probe": collision_evidence},
                    coverage="sample",
                    note="Destination collision probe on append batch",
                ),
            )
        if collision_unproven:
            return (_block if collision_unreadable else _warn)(
                GateId.G6_TARGET_DDL,
                collision_unproven,
                start,
                _scope(
                    {
                        "scrubbed_drift_issues": scrubbed,
                        "rule_id": (
                            "g6_target_ddl.append_collision_unreadable"
                            if collision_unreadable
                            else "g6_target_ddl.append_collision_unproven"
                        ),
                        **({"remediation_kind": "choose_duplicate_rows"} if collision_unreadable else {}),
                        "collision_probe": collision_evidence,
                    },
                    coverage="none",
                    note="Destination collision probe did not run",
                ),
            )
        return _pass(
            GateId.G6_TARGET_DDL,
            "Target DDL compatible (uniqueness not required for this sync mode)",
            start,
            _scope(
                {"sync_mode": getattr(ctx.plan, "sync_mode", ""), "scrubbed_drift_issues": scrubbed},
                note="Uniqueness not required for this sync mode",
            ),
        )

    pk_sources: list[str] = []
    pk_targets: list[str] = []
    try:
        pk_sources, pk_targets = _g6_sample_identity(ctx, dest_kind)
    except Exception:  # noqa: BLE001 — identity import must not skip the gate
        for m in ctx.plan.mappings:
            if m.target and str(m.target).lower() in {"id", "_id"}:
                pk_sources, pk_targets = [m.source], [m.target]
                break
    pk_src = _g6_identity_label(pk_sources)
    pk_tgt = _g6_identity_label(pk_targets)

    if pk_targets:
        dupes = ctx.probe_unique_constraint(list(pk_targets))
        if dupes and not _plan_keeps_last(ctx):
            return _block(
                GateId.G6_TARGET_DDL,
                f"UNIQUE constraint would fail on {pk_tgt} — {len(dupes)} duplicate group(s)",
                start,
                _scope(
                    {
                        "sample_duplicates": dupes[:5],
                        "primary_key": {"source": pk_src, "target": pk_tgt},
                        "rule_id": "g6_target_ddl.unique",
                        "remediation_kind": "fix_source_keys",
                    },
                    coverage="sample",
                    note="Sample uniqueness probe on identity key",
                ),
            )
    if collision_unproven:
        # The probe that Execute will run could not run here. Claiming "Target DDL
        # compatible" turns that gap into a green Validate the run then refuses,
        # so say what is unknown instead of implying it was checked.
        return (_block if collision_unreadable else _warn)(
            GateId.G6_TARGET_DDL,
            collision_unproven,
            start,
            _scope(
                {
                    "scrubbed_drift_issues": scrubbed,
                    "rule_id": (
                        "g6_target_ddl.append_collision_unreadable"
                        if collision_unreadable
                        else "g6_target_ddl.append_collision_unproven"
                    ),
                    **({"remediation_kind": "choose_duplicate_rows"} if collision_unreadable else {}),
                    "collision_probe": collision_evidence,
                },
                coverage="none",
                note="Destination key collision probe did not run",
            ),
        )
    return _pass(
        GateId.G6_TARGET_DDL,
        collision_proven or "Target DDL compatible",
        start,
        _scope(
            {"scrubbed_drift_issues": scrubbed}
            | ({"collision_probe": collision_evidence} if collision_evidence else {})
        ),
    )


def _actual_disk_bytes() -> int:
    """Return usable bytes on the temporary/staging volume, or 0 if unknown."""
    try:
        import shutil

        usage = shutil.disk_usage(tempfile.gettempdir())
        return int(usage.free * 0.85)
    except Exception:
        return 0


def gate_g7_capacity(ctx: PreflightContext) -> GateResult:
    start = time.perf_counter()
    needed = ctx.plan.estimated_bytes
    available = ctx.plan.available_staging_bytes or _actual_disk_bytes()
    g7_scope = evidence_scope(
        kind="capacity",
        coverage="estimated",
        note=(
            f"Need {needed:,} bytes · staging available {available:,}"
            if available
            else f"Need {needed:,} bytes · staging capacity unknown"
        ),
    )
    if available and needed > available:
        return _block(
            GateId.G7_CAPACITY,
            f"Insufficient staging capacity: need {needed}, have {available}",
            start,
            _with_scope({"needed": needed, "available": available}, g7_scope),
        )
    if needed > 0 and not available:
        # Unknown capacity used to PASS — that is not proof of headroom.
        return _block(
            GateId.G7_CAPACITY,
            f"Staging capacity unknown — need {needed:,} bytes; cannot prove headroom",
            start,
            _with_scope({"needed": needed, "available": 0, "unknown": True}, g7_scope),
        )
    rows_est = int(getattr(ctx.plan.source, "row_count_estimate", 0) or 0)
    if needed <= 0 and rows_est > 0:
        return _block(
            GateId.G7_CAPACITY,
            f"Staging byte estimate missing for non-empty source ({rows_est:,} rows)",
            start,
            _with_scope(
                {"needed": 0, "available": available, "row_count_estimate": rows_est},
                evidence_scope(
                    kind="capacity",
                    coverage="none",
                    note="Host must supply estimated_bytes when source row_count_estimate > 0",
                ),
            ),
        )
    ratio = f" ({available // max(needed, 1)}x headroom)" if available and needed else ""
    empty_note = " · empty transfer" if needed <= 0 else ""
    return _pass(
        GateId.G7_CAPACITY,
        f"Capacity sufficient{ratio}{empty_note}",
        start,
        _with_scope({"needed": needed, "available": available}, g7_scope),
    )


def _dry_run_transform(value: str, transform: str | None) -> str | None:
    """Best-effort preview of how a transform will affect a string value.

    Returns ``None`` only for transforms that produce non-deterministic or
    one-way output (hashing, masking, encryption, UUID generation) so the
    dry-run gate knows that row cannot be compared.
    """
    if not transform:
        return value
    t = str(transform).lower().strip()
    if t in {"none", "identity", "passthrough"}:
        return value
    if t in {"upper", "uppercase"}:
        return value.upper()
    if t in {"lower", "lowercase"}:
        return value.lower()
    if t in {"trim", "strip", "string", "varchar", "text"}:
        return value.strip()
    if t in {"strip_controls", "normalize_unicode"}:
        # Deterministic warehouse-safe cleanup — comparable after strip.
        return "".join(ch for ch in value if ch == "\t" or ch == "\n" or ch == "\r" or ord(ch) >= 32)
    if t in {"integer", "int", "number", "decimal", "float", "double", "numeric", "currency", "percentage"}:
        try:
            from decimal import Decimal, InvalidOperation

            cleaned = value.replace("%", "").strip()
            for mark in "$€£¥₹":
                cleaned = cleaned.replace(mark, "")
            cleaned = cleaned.strip()
            # Standalone fallback — never invent a locale. Plain Decimal only.
            parsed = Decimal(cleaned)
            if not parsed.is_finite():
                return value
            if "." in cleaned or "e" in cleaned.lower():
                return str(parsed)
            return str(int(parsed))
        except (InvalidOperation, ValueError, OverflowError, Exception):
            return value
    if t in {"boolean", "bool"}:
        return "true" if value and value.lower() not in {"false", "0", "", "no", "off"} else "false"
    if t in {"date", "datetime", "timestamp", "time", "iso8601"}:
        return value
    if t in {"json", "parse_json", "to_json"}:
        # Structural identity for Mongo→VARIANT — keep canonical compact form.
        try:
            parsed = json.loads(value) if value.strip().startswith(("{", "[")) else value
            if isinstance(parsed, (dict, list)):
                return json.dumps(parsed, ensure_ascii=True, separators=(",", ":"), sort_keys=True)
        except Exception as exc:
            logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
        return value
    # Non-deterministic / one-way transforms break reconciliation previews.
    if t in {
        "hash", "md5", "sha256", "mask", "redact", "pii_mask", "anonymize", "encrypt",
        "hash_pii", "mask_pii",
    }:
        return None
    # For other deterministic string-preserving transforms, keep the value as-is.
    return value


_NON_DETERMINISTIC = {
    # Deterministic UUID *parse* stays comparable — only generators/one-way.
    # Standalone fallback only: with the engine importable, its C05 transform
    # contract decides (see ``_skips_fingerprint``).
    "hash", "md5", "sha256", "mask", "redact", "pii_mask", "anonymize", "encrypt",
    "hash_pii", "mask_pii",
}


def _skips_fingerprint(transform: str | None) -> bool:
    """True when G8 cannot reproduce the written cell for this transform.

    The engine's transform contract (``TRANSFORM_SEMANTICS``) declares
    hash_pii (keyed HMAC), mask_pii and redact deterministic, and G8 already
    replays the real write-path ``apply_transform`` — skipping them left PII
    columns unfingerprinted and labelled them non-deterministic (D15). Names
    the engine does not know keep the legacy one-way list.
    """
    if not transform:
        return False
    t = str(transform).lower().strip()
    try:
        from services.transform_engine import (
            TRANSFORM_SEMANTICS,
            normalize_engine_transform,
        )
    except Exception:
        return t in _NON_DETERMINISTIC
    name = normalize_engine_transform(t)
    if name is None:
        return t in _NON_DETERMINISTIC
    meta = TRANSFORM_SEMANTICS.get(name) or next(
        (m for key, m in TRANSFORM_SEMANTICS.items() if key.endswith(":") and name.startswith(key)),
        None,
    )
    return bool(meta) and meta.get("deterministic") is False


def _continue_policy_disposition(mapping: Any) -> str:
    """Map signed continue-policy to G8 dry-run behavior.

    ``holdout`` — omit row (QUARANTINE_ROW / SKIP_ROW / default CAST quarantine).
    ``null_cell`` — keep row with NULL cell (STOP_COLUMN / CAST+COERCE).
    """
    raw = None
    if isinstance(mapping, dict):
        raw = mapping.get("risk_contract") or mapping.get("riskContract")
    else:
        raw = getattr(mapping, "risk_contract", None)
    if not isinstance(raw, dict):
        return "holdout"
    pol = str(raw.get("execution_policy") or "").strip().upper()
    qp = str(
        raw.get("quarantine_policy") or raw.get("quarantinePolicy") or ""
    ).strip().upper()
    if pol == "STOP_COLUMN":
        return "null_cell"
    if pol in {"CAST_AND_CONTINUE", "TRANSFORM_AND_CONTINUE"} and qp in {
        "NULL",
        "COERCE",
        "COERCE_NULL",
        "NULL_CELL",
    }:
        return "null_cell"
    return "holdout"


def _spreadsheet_blank_is_sql_null(
    ctx: PreflightContext,
    raw: Any,
    err: str | None,
    mapping: Any,
) -> bool:
    """File blank → SQL NULL, same contract as the file writer and G5 dry-run.

    Execute stamps a typed transform (``none`` → ``integer``) before this gate.
    G5 already clears those blanks when the destination is not proven NOT NULL.
    G8 used to keep the coerce error and fail the load with zero rows written.
    """
    # File blanks opt in. A numeric/temporal/boolean/uuid/binary extract
    # cannot store ""; that blank is a flattened SQL NULL even when the
    # file flag is off. The shared contract refuses proven NOT NULL and
    # refuses a text column's stored empty string.
    file_blank = bool(getattr(ctx, "empty_cells_as_null", False))
    try:
        from services.transform_engine import _blank_is_nullable_absence
    except Exception:
        return False
    target = str(getattr(mapping, "target", "") or "")
    dest_cols = list(getattr(ctx.plan.destination, "target_columns", None) or [])
    dest_nullability = {
        str(getattr(col, "name", "") or ""): bool(getattr(col, "nullable", True))
        for col in dest_cols
        if getattr(col, "name", None)
    }
    source_col = _source_column(ctx, str(getattr(mapping, "source", "") or ""))
    mapping_dict: dict[str, Any] = {
        "source": getattr(mapping, "source", ""),
        "target": target,
        "create_new": bool(getattr(mapping, "create_new", False)),
        "source_type": str(getattr(source_col, "inferred_type", "") or ""),
    }
    dest_col = next(
        (
            col
            for col in dest_cols
            if str(getattr(col, "name", "") or "").lower() == target.lower()
        ),
        None,
    )
    if dest_col is not None and not bool(getattr(dest_col, "nullable", True)):
        mapping_dict["target_nullable"] = False
    return _blank_is_nullable_absence(
        raw,
        err,
        mapping_dict,
        empty_cells_as_null=file_blank,
        dest_nullability=dest_nullability,
        database_extract=str(getattr(ctx.plan.source, "kind", "") or "").lower()
        == "database",
        source_type=str(mapping_dict.get("source_type") or ""),
    )


def _write_path_cell_issue(
    row_idx: int,
    mapping: Any,
    err: str,
    raw_s: str | None,
    line: str,
) -> dict[str, Any]:
    """Structured quarantine payload for one write-path cell failure.

    The prose line ``row N src→dst: reason`` is not enough — Inspect Quarantine
    only rebuilds a finding when column and sample are stored.
    """
    blank = str(err).lower().startswith("empty value cannot coerce")
    if blank and (raw_s is None or str(raw_s).strip() == ""):
        sample: Any = ""
    else:
        sample = "" if raw_s is None else raw_s
    issue: dict[str, Any] = {
        "row": row_idx,
        "source": getattr(mapping, "source", ""),
        "column": getattr(mapping, "source", ""),
        "target": getattr(mapping, "target", ""),
        "sample": sample,
        "reason": err,
        "message": line,
    }
    if blank:
        issue["suggested_fix"] = (
            "Blank cell. A nullable destination stores SQL NULL and keeps the row. "
            "A NOT NULL column needs a source value or a nullability change — "
            "replay cannot invent a typed value from an empty cell."
        )
    return issue


def _apply_write_path_transform(value: str, transform: str | None) -> tuple[str | None, str | None]:
    """Prefer the real write-path transform so G8 matches coerce/quarantine behavior."""
    try:
        from services.transform_engine import apply_transform
    except Exception:
        out = _dry_run_transform(value, transform)
        if out is None:
            return None, "non_deterministic_transform"
        return out, None
    t = (transform or "none").strip() or "none"
    # None values must stay None through the write-path transform so the G8 identity
    # check treats SQL/Dynamo NULL and the literal empty string as distinct values.
    if value is None:
        return None, None
    result, err = apply_transform(value, t)
    if err:
        return None, err
    if result is None:
        # apply_transform maps explicit NULL sentinels → None. Keep the sentinel
        # on the G8 wire so identity fingerprint does not collapse NULL into "".
        lowered = str(value or "").strip().lower()
        if lowered in {"__df_sql_null__", "__df_ddb_null__"}:
            return str(value).strip(), None
        return "", None
    return str(result), None


def gate_g8_reconciliation(ctx: PreflightContext) -> GateResult:
    """Dry-run reconciliation: ensure sample rows survive mapping without loss."""
    start = time.perf_counter()
    dest_kind = (ctx.plan.destination.db_type or "").lower()
    sample_rows = getattr(ctx, "sample_rows", None) or []
    if not sample_rows and getattr(ctx, "source_measured_empty", False):
        return _pass(
            GateId.G8_RECONCILIATION,
            "Source holds 0 rows (read, not assumed) — Execute must land 0 rows "
            "and reconciles the destination count against 0",
            start,
            _with_scope(
                {"source_rows": 0, "source_measured_empty": True},
                evidence_scope(
                    kind="reconciliation",
                    sample_rows=0,
                    available_rows=0,
                    coverage="full_selected",
                    note="Measured empty source — post-write count must be 0",
                ),
            ),
        )
    if not sample_rows:
        # Fail closed: SKIP used to unlock Execute with zero reconcile proof.
        reason = str(getattr(ctx, "sample_unavailable_reason", "") or "").strip()
        return _block(
            GateId.G8_RECONCILIATION,
            "Gate-8 cannot prove reconciliation without sample rows — "
            + (
                f"{reason}. Fix the source read, then re-run Validate"
                if reason
                else "load a source sample before Execute"
            ),
            start,
            _with_scope(
                {
                    "preview_only": True,
                    "source_rows": 0,
                    **({"sample_unavailable_reason": reason} if reason else {}),
                    "note": (
                        "Pre-write Gate-8 simulation requires Validate sample rows; "
                        "refusing Execute unlock without evidence"
                    ),
                },
                evidence_scope(
                    kind="reconciliation",
                    coverage="none",
                    note="No Validate sample rows — Gate-8 blocked until samples load",
                ),
            ),
        )

    source_count = len(sample_rows)
    nondeterministic = [
        m.target
        for m in ctx.plan.mappings
        if _skips_fingerprint(m.transform)
    ]
    dest_by_name = {
        str(c.name or "").lower(): c
        for c in (getattr(ctx.plan.destination, "target_columns", None) or [])
        if getattr(c, "name", None)
    }

    def _serialize_for_write(value: Any) -> str | None:
        # Match readers/writers: lists/dicts become compact JSON, not Python repr.
        # Studio samples often keep native arrays; str([...]) falsely fails identity.
        # Preserve None as None so apply_transform can produce SQL NULL, not "".
        if value is None:
            return None
        try:
            from services.value_serializer import transform_input_cell

            return transform_input_cell(value)
        except Exception:
            return str(value)

    transform_errors: list[str] = []
    transform_issue_details: list[dict[str, Any]] = []
    contracted_holdouts: list[str] = []
    contracted_null_cells: list[str] = []
    file_blank_nulls: list[str] = []
    # A file is a batch of records. One cast failure among cells that cast is
    # a quarantine holdout (R4-D02). An all-bad column, a database extract, and
    # any present Risk Contract stay on the hard-block path.
    from services.preflight_source_kind import source_is_record_batch

    file_load = source_is_record_batch(
        getattr(ctx.plan.source, "kind", ""),
        getattr(ctx.plan.source, "db_type", ""),
    )
    file_holdout_targets: set[str] = set()
    g8_mode = str(getattr(ctx.plan, "validation_mode", "") or "strict").strip().lower()
    # The coercion probe's per-column decision (invalid-calendar holdout),
    # read here instead of re-deciding on the cell's value.
    probe_by_source = _probe_columns(ctx)
    g8_refused = _probe_refused_columns(probe_by_source)
    # Each column's ONE verdict (validation_mode_contract.mode_holdout_kind,
    # share-bounded; strict holds nothing out) decides the pre-write holdout
    # targets — the any-mode "one cell casts" file rule held a strict 1-of-40
    # INTEGER column out and passed 40 rows (QA C2 review 3 #6).
    from connectors.sql_temporal import is_invalid_calendar_refusal
    from services.validation_mode_contract import mode_holdout_kind

    for probe in ctx.plan.mappings:
        if _is_intentional_omit_mapping(probe) or not probe.target:
            continue
        if _risk_cleared(probe) or _mapping_contract_present(probe):
            continue
        if _skips_fingerprint(probe.transform):
            continue
        ok_cells = 0
        failed_cells = 0
        held_cells = 0
        calendar_cells = 0
        for probe_row in sample_rows:
            probe_raw = _serialize_for_write(_row_cell(probe_row, probe.source, ""))
            _probe_val, probe_err = _apply_write_path_transform(probe_raw, probe.transform)
            if probe_err and _spreadsheet_blank_is_sql_null(ctx, probe_raw, probe_err, probe):
                ok_cells += 1
            elif probe_err:
                failed_cells += 1
                if _holds_out(g8_mode, probe_err, record_batch=file_load):
                    held_cells += 1
                    calendar_cells += int(is_invalid_calendar_refusal(probe_err))
            else:
                ok_cells += 1
        dest_col = dest_by_name.get(str(probe.target or "").lower())
        not_null = dest_col is not None and not bool(getattr(dest_col, "nullable", True))
        if not not_null and mode_holdout_kind(
            g8_mode, failed=failed_cells, held=held_cells, cast_ok=ok_cells,
            record_batch=file_load, calendar=calendar_cells,
        ):
            file_holdout_targets.add(str(probe.target))
    mapped_rows: list[dict[str, Any]] = []
    # Parallel to mapped_rows: source rows that survive quarantine holdouts.
    # Fingerprint MUST use this list — never sample_rows[i] vs mapped_rows[i]
    # after holdouts shrink the write set (production IndexError / Validate 500).
    kept_sample_rows: list[tuple[int, dict[str, Any]]] = []
    for row_idx, row in enumerate(sample_rows, start=1):
        mapped: dict[str, Any] = {}
        row_holdout = False
        for m in ctx.plan.mappings:
            if _is_intentional_omit_mapping(m) or not m.target:
                continue
            raw = _row_cell(row, m.source, "")
            raw_s = _serialize_for_write(raw)
            if _skips_fingerprint(m.transform):
                mapped[m.target] = None
                continue
            transformed, err = _apply_write_path_transform(raw_s, m.transform)
            if err and _spreadsheet_blank_is_sql_null(ctx, raw_s, err, m):
                # Same disposition as the file writer: absence, not a cast failure
                # and not a quarantined reject. Proven NOT NULL stays in ``err``.
                mapped[m.target] = None
                file_blank_nulls.append(
                    f"row {row_idx} {m.source}→{m.target}: blank cell stored as SQL NULL"
                )
            elif err:
                line = f"row {row_idx} {m.source}→{m.target}: {err}"
                transform_issue_details.append(
                    _write_path_cell_issue(row_idx, m, err, raw_s, line)
                )
                # Continue-policy Risk Contract matches write disposition:
                # quarantine/skip → omit row; STOP_COLUMN/coerce → NULL cell
                # (blocked when destination is NOT NULL — same as G3).
                if _risk_cleared(m):
                    disposition = _continue_policy_disposition(m)
                    dest_col = dest_by_name.get(str(m.target or "").lower()) if dest_by_name else None
                    if (
                        disposition == "null_cell"
                        and dest_col is not None
                        and not bool(getattr(dest_col, "nullable", True))
                    ):
                        transform_errors.append(
                            line
                            + " — NOT NULL destination refuses STOP_COLUMN/coerce NULL invent"
                        )
                        mapped[m.target] = None
                    elif disposition == "null_cell":
                        contracted_null_cells.append(line)
                        mapped[m.target] = None
                    else:
                        contracted_holdouts.append(line)
                        row_holdout = True
                elif str(m.target) in file_holdout_targets and m.source not in g8_refused:
                    contracted_holdouts.append(line)
                    row_holdout = True
                elif _holds_out(g8_mode, err, record_batch=file_load) and _column_holdout(
                    probe_by_source, m.source, g8_mode, record_batch=file_load
                ):
                    # A bad cast is a quarantine holdout. The good rows stay
                    # in the write set and the gate does not block the load.
                    contracted_holdouts.append(line)
                    row_holdout = True
                else:
                    transform_errors.append(line)
                    mapped[m.target] = None
            else:
                mapped[m.target] = transformed
        if isinstance(row, dict) and "_df_file" in row:
            mapped["_df_file"] = row.get("_df_file")
        if not row_holdout:
            mapped_rows.append(mapped)
            kept_sample_rows.append((row_idx, row))

    if transform_errors:
        return _block(
            GateId.G8_RECONCILIATION,
            _block_message("Dry-run reconciliation failed — transform errors", transform_errors),
            start,
            {
                "errors": transform_errors[:20],
                "issues_detail": transform_issue_details[:20],
                "contracted_holdouts": contracted_holdouts[:20],
                "source_rows": source_count,
                "preview_only": True,
                "note": (
                    "Write-path transform failed on sample without a continue-policy "
                    "Risk Contract — remap, clean cells, or Accept · cast & continue / "
                    "quarantine on Map"
                ),
                "kind": "transform_errors",
            },
        )

    # Canonical identity key (same helper as G6/G9) — never invent ``user_id`` PK.
    # Append/overwrite do not require uniqueness — skip duplicate-key hard block.
    require_unique = True
    try:
        from services.primary_key import sync_requires_unique_identity

        require_unique = sync_requires_unique_identity(
            getattr(ctx.plan, "sync_mode", "") or "",
            dest_kind=dest_kind,
        )
    except Exception:
        require_unique = True

    pk_target = None
    if require_unique:
        try:
            from services.primary_key import resolve_primary_key_target

            pk_target = resolve_primary_key_target(
                ctx.plan.mappings,
                ctx.plan.destination.db_type or "",
                validation_mode=ctx.plan.validation_mode,
                destination_pk_columns=getattr(ctx.plan, "destination_pk_columns", None) or None,
                contract_primary_key=getattr(ctx.plan, "contract_primary_key", None) or None,
            )
        except Exception:
            for m in ctx.plan.mappings:
                if m.target and str(m.target).lower() in {"id", "_id"}:
                    pk_target = m.target
                    break

    duplicates = 0
    if pk_target:
        # Match destination CI / CITEXT / UNIQUE(lower(col)) equality.
        dest_ddl = ""
        try:
            for c in getattr(ctx.plan.destination, "target_columns", None) or []:
                if getattr(c, "name", None) == pk_target:
                    dest_ddl = str(getattr(c, "inferred_type", "") or "")
                    break
        except Exception:
            dest_ddl = ""
        unique_keys = getattr(ctx.plan, "destination_unique_keys", None) or []
        nulls_collide = False
        try:
            from services.type_system import (
                unique_equality_key,
                unique_key_forces_casefold,
                unique_key_nulls_collide,
                unique_key_row_in_scope,
            )

            casefold = unique_key_forces_casefold(
                pk_target, ddl_type=dest_ddl, unique_keys=unique_keys
            )
            nulls_collide = unique_key_nulls_collide(
                pk_target, unique_keys=unique_keys
            )
        except Exception:
            unique_equality_key = lambda v, _d=None, force_casefold=False, null_sentinel=None: (  # noqa: E731
                (null_sentinel or "") if v is None or not str(v).strip() else str(v).strip()
            )
            unique_key_row_in_scope = lambda _row, _col, unique_keys=None: True  # noqa: E731
            casefold = False

        null_sentinel = "\x00NULL\x00" if nulls_collide else None
        duplicates = _count_target_key_duplicates(
            mapped_rows,
            pk_target,
            keep_last=_plan_keeps_last(ctx),
            in_scope=lambda row: unique_key_row_in_scope(row, pk_target, unique_keys=unique_keys),
            key_of=lambda row: unique_equality_key(
                (str(_row_cell(row, pk_target, "") or "") or None),
                dest_ddl,
                force_casefold=casefold,
                null_sentinel=null_sentinel,
                dest_kind=dest_kind,
            ),
        )

    if duplicates:
        return _block(
            GateId.G8_RECONCILIATION,
            f"Dry-run reconciliation failed — {duplicates} duplicate target key(s) on {pk_target}",
            start,
            {
                "duplicate_keys": duplicates,
                "primary_key": pk_target,
                "target_rows": len(mapped_rows),
                "rule_id": "g8_reconciliation.duplicate_keys",
                "remediation_kind": "fix_source_keys",
            },
        )

    # G9 parity: composite / dest UNIQUE constraints (hybrid Snowflake, PG composites).
    # Append mode skips identity uniqueness above — still must catch enforced UNIQUE.
    try:
        from services.data_integrity import _check_destination_unique_constraints

        target_types: dict[str, str] = {}
        for c in getattr(ctx.plan.destination, "target_columns", None) or []:
            name = getattr(c, "name", None)
            if name:
                target_types[str(name)] = str(
                    getattr(c, "inferred_type", None)
                    or getattr(c, "type", None)
                    or ""
                )
        # Mapped rows already use target names — identity source=target for probe.
        mapping_dicts = [
            {"source": m.target, "target": m.target} for m in ctx.plan.mappings
        ]
        # An upsert writes the last image of each key, so the constraints are
        # checked over those survivors — same collapse as the key count above.
        # A changelog topic repeating a key is otherwise blocked here as soon
        # as the destination table exists (D89).
        constraint_rows = mapped_rows
        # keep_last collapses on the declared dedupe key first (an overwrite has
        # no pk_target): re-running a file overwrite into the table its first run
        # keyed was refused for the very duplicates it collapses (D367/D402).
        collapse_on = _dedupe_key_targets(ctx) or ([pk_target] if pk_target else [])
        if collapse_on and _plan_keeps_last(ctx):
            from services.duplicate_policy import collapse_keep_last

            constraint_rows = [
                row
                for group in _file_groups(mapped_rows)
                for row in collapse_keep_last(group, collapse_on)[0]
            ]
        composite_issues = _check_destination_unique_constraints(
            mapping_dicts,
            constraint_rows,
            destination_pk_columns=getattr(ctx.plan, "destination_pk_columns", None)
            or [],
            destination_unique_keys=getattr(ctx.plan, "destination_unique_keys", None)
            or [],
            target_types=target_types,
            dest_kind=dest_kind,
        )
        if composite_issues:
            return _block(
                GateId.G8_RECONCILIATION,
                _block_message(
                    "Dry-run reconciliation failed — destination UNIQUE/PK duplicates",
                    composite_issues,
                ),
                start,
                {
                    "issues": composite_issues[:15],
                    "target_rows": len(mapped_rows),
                    "rule_id": "g8_reconciliation.destination_unique",
                    "remediation_kind": "fix_source_keys",
                },
            )
    except Exception as exc:
        # Never silent-pass uniqueness proof when the destination declared UNIQUE/PK.
        if getattr(ctx.plan, "destination_unique_keys", None) or getattr(
            ctx.plan, "destination_pk_columns", None
        ):
            return _block(
                GateId.G8_RECONCILIATION,
                "Dry-run reconciliation could not prove destination UNIQUE/PK constraints",
                start,
                {
                    "issues": [f"UNIQUE probe error: {exc}"],
                    "target_rows": len(mapped_rows),
                    "rule_id": "g8_reconciliation.destination_unique_probe",
                    "remediation_kind": "retry_validate",
                    "note": str(exc)[:400],
                },
            )

    # Fingerprint: raw source cells vs write-path transformed values (not transform↔transform).
    if not nondeterministic:
        try:
            from services.reconciliation import normalize_cell
        except Exception:
            def normalize_cell(v: Any) -> str:  # type: ignore[misc]
                return "" if v is None else str(v)

        mismatches: list[str] = []
        dest_eng = dest_kind
        # Zip kept sources with mapped_rows — quarantine holdouts must not re-index
        # into a shorter write set (IndexError → API 500 on Validate preflight).
        if len(kept_sample_rows) != len(mapped_rows):
            return _block(
                GateId.G8_RECONCILIATION,
                "Dry-run reconciliation invariant failed — holdout/write-set length mismatch",
                start,
                {
                    "source_rows": source_count,
                    "kept_rows": len(kept_sample_rows),
                    "target_rows": len(mapped_rows),
                    "preview_only": True,
                    "rule_id": "g8_reconciliation.holdout_alignment",
                    "remediation_kind": "retry_validate",
                },
            )
        for (row_idx, row), mapped in zip(kept_sample_rows, mapped_rows):
            for m in ctx.plan.mappings:
                if _is_intentional_omit_mapping(m) or not m.target:
                    continue
                tname = str(m.transform or "").lower().strip()
                # Identity / rename-only: serialized source wire must equal mapped
                # cell after destination bind. Use cell_to_string for arrays/objects
                # (same as mapped_rows) — never Python repr. Identity transforms must
                # not strip whitespace (that false-failed Mongo long-text samples).
                if tname in {"", "none", "identity", "passthrough", "string", "varchar", "text"}:
                    raw = _row_cell(row, m.source, "")
                    got = mapped.get(m.target)
                    ddl = ""
                    try:
                        tgt_col = next(
                            (c for c in ctx.plan.destination.target_columns if c.name == m.target),
                            None,
                        )
                        ddl = (tgt_col.type if tgt_col else "") or ""
                    except Exception:
                        ddl = ""
                    try:
                        from services.reconciliation import fingerprint_for_reconcile

                        wire = _serialize_for_write(raw)
                        left = fingerprint_for_reconcile(
                            wire, ddl_type=ddl or "VARCHAR", engine=dest_eng, transform=None
                        )
                        right = fingerprint_for_reconcile(
                            got, ddl_type=ddl or "VARCHAR", engine=dest_eng, transform=None
                        )
                        same = left == right
                    except Exception:
                        same = normalize_cell(raw) == normalize_cell(got)
                    if not same:
                        mismatches.append(
                            f"row {row_idx} {m.source}→{m.target}: identity transform altered value"
                        )
                # Lossy declared pairs: value change is expected only when transform
                # is intentional (date truncate, etc.) — surface as detail, not auto-block
                # when transform is explicit; block when transform missing but types lossy.
        if mismatches:
            mode = (getattr(ctx.plan, "validation_mode", "") or "strict").strip().lower()
            if _holds_out(mode, record_batch=file_load) and not _lines_name_columns(
                mismatches, _probe_refused_columns(probe_by_source)
            ):
                return _pass(
                    GateId.G8_RECONCILIATION,
                    (
                        f"{len(mismatches)} dry-run cell mismatch(es) will quarantine; "
                        "good rows still load"
                    ),
                    start,
                    {
                        "issues": mismatches[:20],
                        "source_rows": source_count,
                        "target_rows": len(mapped_rows),
                        "preview_only": True,
                        "rule_id": "g8_reconciliation.lenient_quarantine",
                        "quarantine": True,
                        "validation_mode": mode,
                    },
                )
            return _block(
                GateId.G8_RECONCILIATION,
                "Dry-run reconciliation mismatch — identity mapping altered sample values",
                start,
                {
                    "issues": mismatches[:20],
                    "source_rows": source_count,
                    "target_rows": len(mapped_rows),
                    "preview_only": True,
                    "rule_id": "g8_reconciliation.identity_mismatch",
                    "remediation_kind": "review_mappings",
                    "note": (
                        "Pre-write sample fingerprint (not post-load checksum). "
                        "Align serializer/transform or pick an explicit transform — "
                        "Strip controls does not fix identity mismatches."
                    ),
                },
            )

        blank_clause = ""
        if file_blank_nulls:
            word = "blank" if len(file_blank_nulls) == 1 else "blanks"
            origin = "spreadsheet" if file_load else "source"
            blank_clause = (
                f"; {len(file_blank_nulls)} {origin} {word} stored as SQL NULL"
            )
        return _pass(
            GateId.G8_RECONCILIATION,
            (
                f"Dry-run reconciliation passed — {source_count} row(s) "
                f"(write-path sample){blank_clause}"
            ),
            start,
            _with_scope(
                {
                    "source_rows": source_count,
                    "target_rows": len(mapped_rows),
                    "preview_only": True,
                    "contracted_holdouts": contracted_holdouts[:20],
                    "contracted_holdout_count": len(contracted_holdouts),
                    "contracted_null_cells": contracted_null_cells[:20],
                    "contracted_null_cell_count": len(contracted_null_cells),
                    "file_blank_nulls": file_blank_nulls[:20],
                    "file_blank_null_count": len(file_blank_nulls),
                    "note": (
                        "Pre-write write-path sample check — live Gate-8 checksum runs after load"
                        + blank_clause
                        + (
                            (
                                f"; {len(contracted_holdouts)} bad row(s) will quarantine; "
                                "good rows still load"
                            )
                            if contracted_holdouts
                            and _holds_out(g8_mode, record_batch=file_load)
                            else (
                                f"; {len(contracted_holdouts)} row(s) held out under "
                                "quarantine/skip continue-policy"
                                if contracted_holdouts
                                else ""
                            )
                        )
                        + (
                            f"; {len(contracted_null_cells)} cell(s) NULL-invent under "
                            "STOP_COLUMN/coerce continue-policy"
                            if contracted_null_cells
                            else ""
                        )
                    ),
                },
                evidence_scope(
                    kind="pre_write_reconciliation",
                    sample_rows=source_count,
                    coverage="sample",
                    note="Pre-write simulation — post-write checksum pending",
                ),
            ),
        )

    return _pass(
        GateId.G8_RECONCILIATION,
        (
            f"Dry-run reconciliation skipped fingerprint for non-deterministic "
            f"transform(s) on {', '.join(nondeterministic[:5])} — PK uniqueness checked"
        ),
        start,
        _with_scope(
            {
                "source_rows": source_count,
                "target_rows": len(mapped_rows),
                "skipped_fingerprint_targets": nondeterministic[:12],
                "preview_only": True,
            },
            evidence_scope(
                kind="pre_write_reconciliation",
                sample_rows=source_count,
                coverage="sample",
                note="Fingerprint skipped for non-deterministic transforms",
            ),
        ),
    )


def gate_g9_data_integrity(ctx: PreflightContext) -> GateResult:
    """Critical data integrity — financial precision, required nulls, duplicate keys.

    Coverage honesty: sample-only passes must never claim population / full-table
    uniqueness. When ``source_uniqueness_probe.ran`` is true, coverage is
    ``full_selected`` for that probe only — other checks remain sample-scoped.
    """
    start = time.perf_counter()
    audit = getattr(ctx, "run_integrity_audit", None)
    if not callable(audit):
        return _block(
            GateId.G9_DATA_INTEGRITY,
            "Gate-9 cannot prove data integrity — integrity audit not available",
            start,
            _with_scope(
                {
                    "note": (
                        "Refuse Execute unlock without an integrity audit adapter; "
                        "same fail-closed class as Gate-8 without samples"
                    ),
                },
                evidence_scope(
                    kind="data_integrity",
                    coverage="none",
                    note="Integrity audit adapter missing — Gate-9 blocked",
                ),
            ),
        )
    report = audit()
    sample_rows = getattr(ctx, "sample_rows", None) or []
    checks_ran = int(report.get("checks_passed") or 0) + int(report.get("checks_failed") or 0)
    summary = str(report.get("summary") or "")
    unproven = bool(report.get("unproven")) or (
        checks_ran == 0
        and (
            "not configured" in summary.lower()
            or "no source sample" in summary.lower()
        )
    )
    if unproven:
        return _block(
            GateId.G9_DATA_INTEGRITY,
            "Gate-9 cannot prove data integrity — audit unproven "
            f"({summary or 'no checks ran'})",
            start,
            _with_scope(
                {
                    "summary": summary,
                    "checks_passed": report.get("checks_passed", 0),
                    "checks_failed": report.get("checks_failed", 0),
                    "unproven": True,
                },
                evidence_scope(
                    kind="data_integrity",
                    coverage="none",
                    note="Integrity audit returned no checks — refuse Execute unlock",
                ),
            ),
        )
    probe = report.get("source_uniqueness_probe") or {}
    probe_status = str(
        probe.get("status")
        or getattr(ctx, "source_duplicate_probe_status", "")
        or ""
    ).strip().lower()
    # Never invent full_selected from a skip/error — only explicit ran.
    probe_ran = bool(probe.get("ran")) and probe_status in ("", "ran")
    if not probe_ran:
        probe_ran = bool(getattr(ctx, "source_duplicate_probe_ran", False)) and probe_status in (
            "",
            "ran",
        )
    coverage = "full_selected" if probe_ran else "sample"
    if probe_ran:
        pk_label = (
            probe.get("primary_key")
            or getattr(ctx, "source_duplicate_probe_pk", "")
            or "pk"
        )
        g9_note = (
            f"Source uniqueness probe on identity key {pk_label} "
            f"(GROUP BY / aggregate over selected transfer) · "
            f"other integrity checks use Validate sample — not a full population proof"
        )
    elif probe_status in (
        "error",
        "skipped_unsupported",
        "skipped_no_source",
        "skipped_callable",
    ):
        detail = str(probe.get("message") or probe_status)
        g9_note = (
            f"Source uniqueness probe unavailable ({detail}) — "
            "population uniqueness not proven; uniqueness-required syncs fail closed"
        )
    else:
        g9_note = (
            "Integrity checks on Validate sample only — source uniqueness probe "
            "did not run; full-table / population uniqueness is not proven"
        )
    g9_scope = evidence_scope(
        kind="data_integrity",
        sample_rows=len(sample_rows) or None,
        columns=len(ctx.plan.mappings),
        coverage=coverage,
        note=g9_note,
    )
    encoding = next(
        (c for c in (report.get("checks") or []) if c.get("check") == "encoding_anomalies"),
        None,
    )
    encoding_issues = (encoding or {}).get("issues") or []
    if report.get("blocks_transfer"):
        issues = report.get("issues", [])[:15]
        checks = list(report.get("checks") or [])
        transform_fail = next(
            (
                c
                for c in checks
                if c.get("check") == "transform_dry_run" and not c.get("passed")
            ),
            None,
        )
        g9_details: dict[str, Any] = {
            "issues": issues,
            "issue_texts": [_issue_text(i) for i in issues],
            "checks_failed": report.get("checks_failed", 0),
            "encoding_issues": encoding_issues[:12],
            "source_uniqueness_probe": probe,
        }
        # Stamp transform_errors so root-cause does not invent "fidelity collapse"
        # for empty-url / cast holdouts (parity with G5/G8).
        if transform_fail is not None and not any(
            c.get("fidelity_collapse") for c in checks if isinstance(c, dict)
        ):
            g9_details["kind"] = str(transform_fail.get("kind") or "transform_errors")
            if transform_fail.get("note"):
                g9_details["note"] = transform_fail.get("note")
            if transform_fail.get("contracted_holdouts"):
                g9_details["contracted_holdouts"] = transform_fail.get(
                    "contracted_holdouts"
                )
        return _block(
            GateId.G9_DATA_INTEGRITY,
            _block_message("Data integrity failed", issues),
            start,
            _with_scope(g9_details, g9_scope),
        )
    warnings = list(report.get("warnings") or [])
    if encoding_issues and not warnings:
        warnings = [str(i.get("message") if isinstance(i, dict) else i) for i in encoding_issues[:8]]
    base_summary = str(report.get("summary") or "Data integrity checks passed")
    # Operator-facing message must distinguish sample vs population coverage.
    if coverage == "sample":
        if "sample" not in base_summary.lower():
            pass_msg = f"{base_summary} (Validate sample only — population uniqueness not proven)"
        else:
            pass_msg = base_summary
    else:
        if "full" not in base_summary.lower() and "population" not in base_summary.lower():
            pass_msg = (
                f"{base_summary} (full-selected uniqueness probe · other checks on sample)"
            )
        else:
            pass_msg = base_summary
    return _pass(
        GateId.G9_DATA_INTEGRITY,
        pass_msg,
        start,
        _with_scope(
            {
                "checks_passed": report.get("checks_passed", 0),
                "warnings": warnings[:12],
                "encoding_issues": encoding_issues[:12],
                "source_uniqueness_probe": probe,
                "coverage": coverage,
            },
            g9_scope,
        ),
    )


_HOST_GATE_STATUS = {
    "pass": GateStatus.PASS,
    "block": GateStatus.BLOCK,
    "skip": GateStatus.SKIP,
    "warn": GateStatus.WARN,
    # A host that reports its own failure refused the check: Run stays locked.
    "error": GateStatus.BLOCK,
    "fail": GateStatus.BLOCK,
    "failed": GateStatus.BLOCK,
}
#: Fields that say why a skip happened (apps/web/src/lib/gateChecklist.ts gateOutcome).
_SKIP_REASON_FIELDS = ("unmeasured", "remediation_kind", "error", "declared", "applicable",
                       "schemaless", "dest_recreated", "rule_id")


def _host_gate_to_result(gate_id: GateId, payload: dict[str, Any], start: float) -> GateResult:
    """Translate hosted gate dicts (pass/block/skip/warn) onto package GateResult.

    A payload with no status, or one this package does not know, proved
    nothing: it is a skip that says so in structured fields (``unmeasured``,
    ``skip_reason``), never a skip carrying whatever details the host sent.
    A host status of error / fail is a block. A host skip that names no
    reason is kept, with ``unmeasured`` and ``skip_reason`` added.
    """
    raw = str(payload.get("status") or "").strip().lower()
    status = _HOST_GATE_STATUS.get(raw)
    host_details = payload.get("details")
    details = dict(host_details) if isinstance(host_details, dict) else {}
    if status is None:
        return GateResult(
            gate_id=gate_id,
            status=GateStatus.SKIP,
            message=(
                "This check could not run: the service that runs it sent "
                + ("no result." if not raw else f"a result this version does not know ({raw[:40]}).")
            ),
            details={
                "unmeasured": True,
                "remediation_kind": "retry_validate",
                "skip_reason": "host_status_missing" if not raw else "host_status_unknown",
                "host_status": raw[:40],
            },
            duration_ms=(time.perf_counter() - start) * 1000,
        )
    message = str(payload.get("message") or "")
    if status is GateStatus.BLOCK and raw != "block":
        details["host_status"] = raw
        message = message or "This check failed in the service that runs it."
    if status is GateStatus.SKIP and not any(k in details for k in _SKIP_REASON_FIELDS):
        return GateResult(
            gate_id=gate_id,
            status=GateStatus.SKIP,
            message=message or "This check could not run: the service that runs it gave no reason.",
            details={
                **details,
                "unmeasured": True,
                "remediation_kind": "retry_validate",
                "skip_reason": "host_skip_unexplained",
            },
            duration_ms=(time.perf_counter() - start) * 1000,
        )
    return GateResult(
        gate_id=gate_id,
        status=status,
        message=message,
        details=details,
        duration_ms=(time.perf_counter() - start) * 1000,
    )


def _sync_mode_recreates_destination(ctx: Any) -> bool:
    """True when this run drops the destination and recreates it from the source.

    The table listed now is then not the carrier the rows land in, so its
    columns are a CREATE for this run rather than an ADD COLUMN on a live table.
    """
    try:
        from services.sync_cursor import is_overwrite_sync
    except ImportError:
        return False
    return is_overwrite_sync(str(getattr(ctx.plan, "sync_mode", "") or ""))


def _live_dest_column_names(dest: Any) -> list[str]:
    """Dest-exists name list: live types first, mapping targets only as fallback.

    ``target_columns`` may be write mappings only. When the host stamped
    ``column_types``, those keys are the dest table — G14 and G15 must share
    this list or dest-only columns flip equal / source-superset / overlap.
    """
    type_keys = [str(k) for k in (getattr(dest, "column_types", None) or {}) if k]
    if type_keys:
        return type_keys
    return [c.name for c in (dest.target_columns or []) if getattr(c, "name", None)]


def _plan_mapping_dicts(ctx: PreflightContext) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for m in ctx.plan.mappings or []:
        if isinstance(m, dict):
            rows.append(dict(m))
            continue
        rows.append(
            {
                "source": getattr(m, "source", ""),
                "target": getattr(m, "target", ""),
                "confidence": getattr(m, "confidence", 0),
                "create_new": bool(getattr(m, "create_new", False)),
                "intentional_omit": bool(getattr(m, "intentional_omit", False)),
                "assignment_strategy": str(getattr(m, "assignment_strategy", "") or ""),
                "review_kind": str(getattr(m, "review_kind", "") or ""),
            }
        )
    return rows


def gate_g9_sync_contract(ctx: PreflightContext) -> GateResult:
    """CDC / SCD2 / mirror + callable extract is refuse-closed. Hosted policy gate may replace this.

    Evaluates the plan's own stream contracts: an empty list made every keyed
    mode report "Missing primary key" here even when the contract carried one,
    and that stale block outlived the policy gate that replaced it (QA T1).
    """
    start = time.perf_counter()
    mode = str(getattr(ctx.plan.source, "source_read_mode", "") or "").strip().lower()
    sync = str(ctx.plan.sync_mode or "").strip().lower()
    try:
        from services.preflight_cursor_gate import build_sync_contract_gate

        contracts = [
            dict(c)
            for c in (getattr(ctx.plan, "stream_contracts", None) or [])
            if isinstance(c, dict) and c.get("selected", True)
        ]
        contract_pk = [
            part.strip()
            for part in str(getattr(ctx.plan, "contract_primary_key", "") or "").split(",")
            if part.strip()
        ]
        # The contract-declared key leads; the live source catalog fills it in
        # when the contract named none (API-created CDC/SCD2 schedules). Empty
        # falls through to the gate's own missing-key refusal — never invented.
        catalog_pk = contract_pk or [
            str(col).strip()
            for col in (getattr(ctx.plan, "source_primary_key_columns", None) or [])
            if str(col or "").strip()
        ]
        payload = build_sync_contract_gate(
            contracts,
            sync=sync,
            validation=str(ctx.plan.validation_mode or "strict"),
            dest=str(ctx.plan.destination.db_type or ""),
            src=str(ctx.plan.source.db_type or ""),
            kind=str(ctx.plan.source.kind or "file"),
            source_columns=[c.name for c in (ctx.plan.source.columns or [])],
            pass_status="pass",
            block_status="block",
            source_read_mode=mode,
            catalog_primary_key_columns=catalog_pk or None,
            mappings=_plan_mapping_dicts(ctx),
            source_table=str(getattr(ctx.plan, "stream_name", "") or ""),
        )
        return _host_gate_to_result(GateId.G9_SYNC_CONTRACT, payload, start)
    except ImportError:
        if mode in {"procedure", "query"} and sync in {
            "cdc",
            "scd2",
            "mirror",
            "full_refresh_mirror",
        }:
            return _block(
                GateId.G9_SYNC_CONTRACT,
                "Stored-procedure / custom-SQL extract is a result-set snapshot — "
                "CDC, SCD2, and mirror are not available on this source",
                start,
                {"source_read_mode": mode, "sync_mode": sync},
            )
        return GateResult(
            gate_id=GateId.G9_SYNC_CONTRACT,
            status=GateStatus.SKIP,
            message="Sync contract check could not run: the service that runs it did not answer.",
            details={"source_read_mode": mode, "sync_mode": sync, "unmeasured": True, "reason": "check_service_unavailable"},
            duration_ms=(time.perf_counter() - start) * 1000,
        )


def gate_g13_source_coverage(ctx: PreflightContext) -> GateResult:
    start = time.perf_counter()
    try:
        from services.source_coverage_gate import build_source_coverage_gate
    except ImportError:
        return GateResult(
            gate_id=GateId.G13_SOURCE_COVERAGE,
            status=GateStatus.SKIP,
            message="Source coverage check could not run: the service that runs it did not answer.",
            details={"unmeasured": True, "reason": "check_service_unavailable"},
            duration_ms=(time.perf_counter() - start) * 1000,
        )
    _coverage, gate = build_source_coverage_gate(
        source_columns=[c.name for c in (ctx.plan.source.columns or [])],
        mappings=_plan_mapping_dicts(ctx),
    )
    return _host_gate_to_result(GateId.G13_SOURCE_COVERAGE, gate, start)


def gate_g14_destination_requirements(ctx: PreflightContext) -> GateResult:
    start = time.perf_counter()
    dest = ctx.plan.destination
    try:
        from services.destination_requirements_gate import build_destination_requirements_gate
    except ImportError:
        return GateResult(
            gate_id=GateId.G14_DESTINATION_REQUIREMENTS,
            status=GateStatus.SKIP,
            message="Destination requirements check could not run: the service that runs it did not answer.",
            details={"unmeasured": True, "reason": "check_service_unavailable"},
            duration_ms=(time.perf_counter() - start) * 1000,
        )
    dest_columns = _live_dest_column_names(dest)
    gate = build_destination_requirements_gate(
        destination_table_exists=dest.table_exists,
        column_nullability=getattr(dest, "column_nullability", None) or {},
        column_defaults=getattr(dest, "column_defaults", None) or {},
        identity_columns=getattr(dest, "identity_columns", None) or [],
        generated_columns=getattr(dest, "generated_columns", None) or [],
        mappings=_plan_mapping_dicts(ctx),
        dest_columns=dest_columns,
    )
    if not gate:
        return GateResult(
            gate_id=GateId.G14_DESTINATION_REQUIREMENTS,
            status=GateStatus.SKIP,
            message="Destination requirements do not apply to this route.",
            details={"applicable": False},
            duration_ms=(time.perf_counter() - start) * 1000,
        )
    return _host_gate_to_result(GateId.G14_DESTINATION_REQUIREMENTS, gate, start)


def gate_g15_dest_exists_shape(ctx: PreflightContext) -> GateResult:
    start = time.perf_counter()
    dest = ctx.plan.destination
    try:
        from services.shape_contract import build_shape_gate, classify_dest_exists_shape
    except ImportError:
        return GateResult(
            gate_id=GateId.G15_DEST_EXISTS_SHAPE,
            status=GateStatus.SKIP,
            message="Destination shape check could not run: the service that runs it did not answer.",
            details={"unmeasured": True, "reason": "check_service_unavailable"},
            duration_ms=(time.perf_counter() - start) * 1000,
        )
    dest_cols = _live_dest_column_names(dest)
    contract = classify_dest_exists_shape(
        destination_table_exists=dest.table_exists,
        source_columns=[c.name for c in (ctx.plan.source.columns or [])],
        dest_columns=dest_cols,
        mappings=_plan_mapping_dicts(ctx),
        column_nullability=getattr(dest, "column_nullability", None) or {},
        column_defaults=getattr(dest, "column_defaults", None) or {},
        identity_columns=getattr(dest, "identity_columns", None) or [],
        generated_columns=getattr(dest, "generated_columns", None) or [],
        dest_recreated=_sync_mode_recreates_destination(ctx),
    )
    return _host_gate_to_result(
        GateId.G15_DEST_EXISTS_SHAPE, build_shape_gate(contract), start
    )


PREFLIGHT_GATES: list[tuple[GateId, GateFn]] = [
    (GateId.G1_SOURCE, gate_g1_source),
    (GateId.G2_DESTINATION, gate_g2_destination),
    (GateId.G3_SCHEMA_CONTRACT, gate_g3_schema_contract),
    (GateId.G4_MAPPING_CONFIDENCE, gate_g4_mapping_confidence),
    (GateId.G5_DRY_RUN, gate_g5_dry_run),
    (GateId.G6_TARGET_DDL, gate_g6_target_ddl),
    (GateId.G7_CAPACITY, gate_g7_capacity),
    (GateId.G8_RECONCILIATION, gate_g8_reconciliation),
    (GateId.G9_DATA_INTEGRITY, gate_g9_data_integrity),
    (GateId.G9_SYNC_CONTRACT, gate_g9_sync_contract),
    (GateId.G13_SOURCE_COVERAGE, gate_g13_source_coverage),
    (GateId.G14_DESTINATION_REQUIREMENTS, gate_g14_destination_requirements),
    (GateId.G15_DEST_EXISTS_SHAPE, gate_g15_dest_exists_shape),
]


def _pass(gate_id: GateId, message: str, start: float, details: dict | None = None) -> GateResult:
    return GateResult(
        gate_id=gate_id,
        status=GateStatus.PASS,
        message=message,
        details=details or {},
        duration_ms=(time.perf_counter() - start) * 1000,
    )


def _warn(gate_id: GateId, message: str, start: float, details: dict | None = None) -> GateResult:
    """Gate ran but could not prove its claim — surfaced, never silently green."""
    return GateResult(
        gate_id=gate_id,
        status=GateStatus.WARN,
        message=message,
        details=details or {},
        duration_ms=(time.perf_counter() - start) * 1000,
    )


def _block(gate_id: GateId, message: str, start: float, details: dict | None = None) -> GateResult:
    return GateResult(
        gate_id=gate_id,
        status=GateStatus.BLOCK,
        message=message,
        details=details or {},
        duration_ms=(time.perf_counter() - start) * 1000,
    )


def _probe_reason(collision: Any, evidence: dict[str, Any]) -> str:
    """The probe failure's first line: driver SQL and bind lists are not operator copy."""
    raw = str(getattr(collision, "message", "") or "").strip()
    first = raw.splitlines()[0].strip() if raw else ""
    first = first.split("[SQL:")[0].strip()
    if len(first) > 200:
        first = first[:197].rstrip() + "..."
    return first or str(evidence.get("status") or "unavailable")
