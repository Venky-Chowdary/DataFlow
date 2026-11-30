"""Root Cause Engine — one migration problem, many impacted gates.

Charter: Never confuse operators with duplicate blockers for the same lossy path.
Gates still run and remain auditable on ``gates[]``. Operator-facing
``blockers`` / ``root_causes`` collapse to one explainable root per problem.

Every root carries: impact, columns, sample/estimated rows, risk, fixes,
recovery, quarantine, rollback, and documentation — not just an error string.
"""

from __future__ import annotations

import hashlib
import logging
import re
from dataclasses import asdict, dataclass, field
from typing import Any
from services.brand import PRODUCT_NAME

_logger = logging.getLogger(__name__)

_FIDELITY_RE = re.compile(
    r"fidelity.?collapse|lossy|precision.?loss|scale.?truncat|"
    r"nested.?shape.?collapse|declared type path collapses|"
    r"width.?truncat|timezone.?shift|type coercion|"
    r"require(?:s)? explicit risk acknowledgment|"
    r"migration risk contract|"
    r"risk contract required|"
    r"execution policy|"
    r"\(\s*[A-Z][A-Z0-9_()\s,]+\s*\)\s*→\s*\(?\s*[A-Z]",
    re.I,
)

_TYPE_ARROW_RE = re.compile(
    r"[\w.]+(?:\s*\([^)]*\))?\s*(?:→|->)\s*[\w.]+(?:\s*\([^)]*\))?",
    re.I,
)

_DUP_RE = re.compile(
    r"duplicate|primary.?key|identity.?key|unique.?constraint|not.?unique",
    re.I,
)

_ENCODING_RE = re.compile(
    r"format-control character|control character|invisible character|"
    r"bidi(?:rectional)? (?:control|override)|zero.?width|"
    r"lone surrogate|unpaired surrogate|invalid (?:utf-?8|byte sequence|encoding)|"
    r"mojibake|replacement character|byte order mark|\bBOM\b|"
    r"mixed encodings|undecodable",
    re.I,
)

_FIDELITY_GATE_IDS = frozenset(
    {
        "g3_schema_contract",
        "g3_type_compat",
        "g3_type_compatibility",
        "g4_mapping_confidence",
        "g4_transform",
        "g5_dry_run",
        "g5_sample",
        "g5_sample_validation",
        "g6_target_ddl",
        "g6_ddl_compatibility",
        "g8_reconciliation",
        "g9_data_integrity",
        "g9_type_coercion",
        "proof_bundle",
        "risk_contracts",
        "migration_risk_contract",
    }
)

_DUP_GATE_IDS = frozenset(
    {
        "g6_target_ddl",
        "g8_reconciliation",
        "g9_data_integrity",
    }
)


# One root cause, one primary action — the label has to be the action the
# operator actually needs, not the fidelity remap for every kind of block.
_PRIMARY_ACTION_LABELS: dict[str, str] = {
    "encoding_normalization": "Open Map · normalize text",
    "duplicate_identity": "Open Sync · choose identity key",
    "mapping_confidence": "Open Map · confirm mapping",
    "uniqueness_probe_unavailable": "Re-read the source table",
}


@dataclass
class MigrationRootCause:
    root_id: str
    kind: str
    title: str
    summary: str
    business_impact: str
    affected_columns: list[str] = field(default_factory=list)
    affected_rows_sample: int | None = None
    estimated_total_rows: int | None = None
    risk_level: str = "high"
    recommended_fix: str = ""
    alternative_fixes: list[str] = field(default_factory=list)
    recovery_strategy: str = ""
    expected_runtime_impact: str = ""
    quarantine_policy: str = "holdout_rejected_rows"
    rollback_policy: str = "DOCUMENT_ONLY"
    documentation: str = "docs/use/verification.md"
    impacted_gates: list[str] = field(default_factory=list)
    absorbed_blocker_ids: list[str] = field(default_factory=list)
    severity: str = "block"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def as_operator_blocker(self) -> dict[str, Any]:
        """Single operator-facing blocker representing this root."""
        return {
            "id": self.root_id,
            "message": f"{self.title}: {self.summary}",
            "details": {
                "root_cause": True,
                "kind": self.kind,
                "root_id": self.root_id,
                "title": self.title,
                "summary": self.summary,
                "business_impact": self.business_impact,
                "affected_columns": self.affected_columns,
                "affected_rows_sample": self.affected_rows_sample,
                "estimated_total_rows": self.estimated_total_rows,
                "risk_level": self.risk_level,
                "recommended_fix": self.recommended_fix,
                "alternative_fixes": self.alternative_fixes,
                "recovery_strategy": self.recovery_strategy,
                "expected_runtime_impact": self.expected_runtime_impact,
                "quarantine_policy": self.quarantine_policy,
                "rollback_policy": self.rollback_policy,
                "documentation": self.documentation,
                "impacted_gates": self.impacted_gates,
                "absorbed_blocker_ids": self.absorbed_blocker_ids,
                "gate_chips": self.impacted_gates,
            },
            "guidance": {
                "gate": self.root_id,
                "title": self.title,
                "category": "root_cause",
                "why": self.business_impact,
                "fix": self.recommended_fix,
                "examples": self.alternative_fixes[:4],
                "suggested_actions": [
                    {
                        "kind": (
                            "recheck_source"
                            if self.kind == "uniqueness_probe_unavailable"
                            else "open_map"
                        ),
                        "label": _PRIMARY_ACTION_LABELS.get(
                            self.kind, "Open Map · remap / Risk Contract"
                        ),
                    }
                ],
            },
        }


def _blob(message: str, details: dict[str, Any] | None) -> str:
    parts = [message or ""]
    if details:
        for key in (
            "issues",
            "issue_texts",
            "reason",
            "framing",
            "errors",
            "columns",
        ):
            val = details.get(key)
            if val is not None:
                parts.append(str(val))
    return " ".join(parts)


def _is_confidence_floor_signal(
    message: str,
    details: dict[str, Any] | None,
    gate_id: str,
) -> bool:
    """True for G4 low-confidence / ambiguous review — not lossy risk-ack."""
    if str(gate_id or "") != "g4_mapping_confidence":
        return False
    details = details or {}
    if details.get("risk_unacknowledged") or details.get("structural_unacknowledged"):
        return False
    if details.get("low_confidence") or details.get("ambiguous_mappings"):
        return True
    msg = message or ""
    if re.search(r"risk acknowledgment|STRUCT/specialty|lossy/narrowing", msg, re.I):
        return False
    return bool(re.search(r"below floor|ambiguous mapping", msg, re.I))


def _is_risk_contract_incomplete_signal(
    message: str,
    details: dict[str, Any] | None,
    gate_id: str,
) -> bool:
    """G4/proof: signed continue-policy Risk Contract missing — not fidelity collapse.

    Prefer structured ``risk_unacknowledged`` lists. Message-only matching is narrow
    so genuine type-path G4 blocks (with issues_detail / fidelity_collapse) still
    absorb into the fidelity root.
    """
    details = details or {}
    if details.get("fidelity_collapse") is True or details.get("issues_detail"):
        return False
    if details.get("risk_unacknowledged") or details.get("structural_unacknowledged"):
        return True
    gid = str(gate_id or "")
    if gid not in {
        "g4_mapping_confidence",
        "risk_contracts",
        "migration_risk_contract",
        "proof_bundle",
    }:
        return False
    msg = message or ""
    return bool(
        re.search(
            r"migration risk contract|risk contract required|require(?:s)? a signed",
            msg,
            re.I,
        )
    )


def _is_sample_cast_not_declared_collapse(
    message: str,
    details: dict[str, Any] | None,
    gate_id: str,
) -> bool:
    """G3 sample cast / empty-cell blocks are not a declared type collapse.

    The gate summary always says "type coercion issue(s)". That phrase used to
    pull INTEGER→BIGINT widening, and blank spreadsheet cells, into
    "Lossy / fidelity collapse" even when ``is_lossy_coercion`` was false.
    """
    gid = str(gate_id or "")
    if gid not in {
        "g3_schema_contract",
        "g3_type_compat",
        "g3_type_compatibility",
    }:
        return False
    details = details or {}
    if details.get("fidelity_collapse") is True:
        return False
    rows = [r for r in (details.get("issues_detail") or []) if isinstance(r, dict)]
    if any(
        r.get("fidelity_collapse")
        or r.get("nested_shape_collapse")
        or r.get("nested_document_collapse")
        or r.get("declared_lossy")
        for r in rows
    ):
        return False
    issues = details.get("issues") or []
    issue_text = " ".join(str(i) for i in issues).lower()
    if re.search(r"lossy coercion|precision|fidelity|collapse|truncat", issue_text):
        return False
    if rows and all(
        r.get("probe_cast_only") or r.get("not_null_contract")
        for r in rows
    ):
        return True
    if "empty value cannot coerce" in issue_text or "nullability" in issue_text:
        return True
    if "sample value does not fit" in issue_text:
        return True
    return False


def _non_narrowing_decimal_cast(details: dict[str, Any] | None) -> bool:
    """True when every typed issue is DECIMAL→DECIMAL and the scale still fits.

    One narrowed pair keeps the gate a fidelity signal. A gate with no typed
    rows is not this exemption.
    """
    from services.type_system import (
        LOGICAL_DECIMAL,
        decimal_params_would_narrow,
        normalize_logical_type,
    )

    rows = [
        row
        for row in ((details or {}).get("issues_detail") or [])
        if isinstance(row, dict)
    ]
    if not rows:
        return False
    saw = False
    for row in rows:
        src = str(row.get("source_type") or "").strip()
        tgt = str(row.get("target_type") or "").strip()
        if not src or not tgt:
            return False
        if (
            normalize_logical_type(src) != LOGICAL_DECIMAL
            or normalize_logical_type(tgt) != LOGICAL_DECIMAL
        ):
            return False
        if decimal_params_would_narrow(src, tgt):
            return False
        saw = True
    return saw


_MISSING_VALUE_RE = re.compile(
    r"null/empty|null upsert key|null (?:primary |upsert |merge )?key|empty "
    r"(?:string )?(?:primary |upsert |merge )?key|expect_column_not_null|"
    r"expect_column_values_to_not_be_null|not null contract|rejects null",
    re.I,
)


def _is_missing_value_signal(message: str, details: dict[str, Any]) -> bool:
    """Every finding the gate reports is a NULL / empty value, none a type."""
    issues = [
        str(i)
        for i in (details.get("issue_texts") or details.get("issues") or [])
        if str(i or "").strip()
    ]
    if not issues:
        issues = [message or ""]
    return all(_MISSING_VALUE_RE.search(i) for i in issues)


def _millisecond_count_note(gates: list[dict[str, Any]]) -> str:
    """D148: the value-level millisecond check's count, for the fidelity root.

    The type path alone says a column *may* lose digits; this names how many
    values would, so the root does not read as a declaration-only refusal.
    """
    for g in gates or []:
        if (
            str(g.get("id") or "") == "g3_millisecond_fit"
            and g.get("status") == "block"
            and g.get("message")
        ):
            return f". {g['message']}"
    return ""


def _is_fidelity_signal(
    message: str,
    details: dict[str, Any] | None,
    gate_id: str,
) -> bool:
    details = details or {}
    # Pure confidence floor is Module 3 mapping_confidence root — not fidelity.
    if _is_confidence_floor_signal(message, details, gate_id):
        return False
    # Missing Risk Contract is its own root — never "0 columns collapse fidelity".
    if _is_risk_contract_incomplete_signal(message, details, gate_id):
        return False
    # G5/G8/G9 transform / identity / duplicate failures are not type-path
    # fidelity collapse. ``image→image`` empty-url lines must not trip the
    # type-arrow regex into a false "Lossy / fidelity collapse" root after the
    # operator already signed TEXT→INTEGER Risk Contracts.
    gid = str(gate_id or "")
    kind = str(details.get("kind") or "").lower()
    framing = details.get("framing") if isinstance(details.get("framing"), dict) else {}
    framing_kind = str(framing.get("kind") or "").lower()
    if gid == "g24_reversibility":
        # An opted-in reversibility requirement, not a type path that loses data on
        # write: it keeps its own headline (which names every lossy column) and fix.
        return False
    if gid in {"g5_dry_run", "g5_sample", "g5_sample_validation", "g8_reconciliation"}:
        if kind in {"transform_errors", "duplicate_keys", "identity_transform"}:
            return False
        msg_l = (message or "").lower()
        if (
            "transform errors" in msg_l
            or "dry-run failed" in msg_l
            or "cannot coerce to" in msg_l
            or "duplicate target key" in msg_l
            or "identity transform" in msg_l
            or "identity mapping" in msg_l
        ):
            # Only absorb when the gate itself stamped collapse.
            return details.get("fidelity_collapse") is True
        # G8: only absorb when the gate itself stamped collapse.
        if gid == "g8_reconciliation":
            return details.get("fidelity_collapse") is True
    if gid == "g9_data_integrity":
        if kind in {"transform_errors", "duplicate_keys", "identity_transform"}:
            return False
        if framing_kind in {"transform_errors"}:
            return False
        # A uniqueness-probe skip/error is an identity/probe root. The G9
        # summary still says "integrity failed", which used to trip the
        # fidelity matcher and send operators to Map with Accept risk.
        if _is_uniqueness_probe_signal(message, details, gate_id):
            return False
        # NULL / empty values in a required or key column are a data finding
        # on the source rows, not a type path. Titling them "fidelity
        # collapse" sent operators to Map to remap a column whose type is fine
        # (D191); the g9 gate keeps its own headline.
        if _is_missing_value_signal(message, details):
            return False
        msg_l = (message or "").lower()
        # A missing / NULL-stored key value is a data finding on the key, not a
        # type-path collapse: labelling it "Lossy / fidelity collapse" hid why
        # Oracle refuses a '' upsert key (it stores '' as NULL — D53).
        if (
            "required field" in msg_l
            and ("null/empty" in msg_l or "stores '' as null" in msg_l)
            and details.get("fidelity_collapse") is not True
            and not details.get("issues_detail")
        ):
            return False
        # Transform dry-run / empty-url integrity copy — not declared type collapse.
        if (
            "cannot coerce to" in msg_l
            or "transform_dry_run" in str(details.get("failed_checks") or "").lower()
            or any(
                "cannot coerce" in str(i).lower()
                for i in (details.get("issues") or details.get("errors") or [])[:8]
            )
        ) and details.get("fidelity_collapse") is not True:
            # Still allow true fidelity stamps on G9.
            if not details.get("issues_detail") and not details.get("fidelity_collapse"):
                return False
    # DECIMAL(10,2) → DECIMAL(18,2) is a cast, not a collapse. The gate text
    # still says "cast" / "coercion", which used to title the root "Lossy /
    # fidelity collapse" on a first MySQL → SQL Server load. A real narrowing
    # stays a fidelity signal.
    if _non_narrowing_decimal_cast(details):
        return False
    # A NULL bound for a NOT NULL column is a finding on one source row, on any
    # gate (G3's "NOT NULL contract ... rejects NULL" as much as G9's). Titling
    # it "fidelity collapse ... cust TEXT -> TEXT" named a type path that loses
    # nothing and hid the row the operator can quarantine (D25).
    if details.get("fidelity_collapse") is not True and _is_missing_value_signal(
        message, details
    ):
        return False
    if details.get("fidelity_collapse") is True:
        return True
    # Blank cells and bad casts on a safe widening are not fidelity collapse.
    # The gate title still contains the word "coercion".
    if _is_sample_cast_not_declared_collapse(message, details, gate_id):
        return False
    # Invisible / undecodable characters are an encoding root with its own fix
    # (normalize or quarantine the rows). Absorbing them into fidelity collapse
    # told operators to remap a type path that is not the problem — a TEXT→TEXT
    # column was reported as collapsing fidelity because the G9 message says
    # "integrity failed".
    if _is_encoding_signal(message, details, gate_id):
        return False
    kind = framing_kind or kind
    if kind in {
        "fidelity_collapse",
        "nested_shape_collapse",
        "nested_document_serialization",
    }:
        return True
    blob = _blob(message, details)
    # Duplicate / identity integrity failures are their own root — never absorb
    # "Data integrity failed: id duplicate key…" into fidelity collapse.
    if _is_duplicate_signal(message, details, gate_id):
        return False
    if _is_uniqueness_probe_signal(message, details, gate_id):
        return False
    if _is_expectation_signal(message, details, gate_id):
        # expect_column_not_null:order_id & friends are data-quality
        # expectation findings on sampled values. The g9 summary still says
        # "integrity failed", which used to absorb them into "Lossy /
        # fidelity collapse" — pointing operators at a type-path remap when
        # the failing gate is the expectation suite (M16).
        return False
    if _FIDELITY_RE.search(blob):
        return True
    if _TYPE_ARROW_RE.search(blob) and gate_id in _FIDELITY_GATE_IDS:
        return True
    if gate_id in _FIDELITY_GATE_IDS and re.search(
        r"loss|truncat|collapse|\bcast\b|coercion|integrity failed", blob, re.I
    ):
        return True
    return False


def _is_uniqueness_probe_signal(
    message: str,
    details: dict[str, Any] | None,
    gate_id: str,
) -> bool:
    """True when G9 blocked because the uniqueness probe did not run.

    A missing relation (``public."public.case_a_src"``) or a probe ``status=error``
    is not a type-path fidelity collapse. Operators were sent to Map with
    Accept risk because the G9 summary still contains ``integrity failed``.
    """
    details = details or {}
    if details.get("fidelity_collapse") is True:
        return False
    blob = _blob(message, details).lower()
    if "uniqueness probe" in blob:
        return True
    probe = details.get("source_uniqueness_probe")
    probe_status = ""
    if isinstance(probe, dict):
        probe_status = str(probe.get("status") or "")
    status = str(
        details.get("status") or details.get("probe_status") or probe_status or ""
    ).lower()
    if status == "error" and "probe" in blob:
        return True
    return False


_EXPECTATION_ISSUE_RE = re.compile(r"^expect_[a-z0-9_]+", re.I)
#: G9 ``null_keys`` finding (D46): population rows with a NULL upsert key.
_NULL_KEY_ISSUE_RE = re.compile(
    r"source row\(s\) have a NULL upsert key"
    r"|source row\(s\) share a key only after the key's transform",
    re.I,
)


def _is_expectation_signal(
    message: str,
    details: dict[str, Any] | None,
    gate_id: str,
) -> bool:
    """True when G9 blocked on expectation-suite findings only.

    Issues read ``expect_column_not_null:order_id: 3 failures`` — sampled
    data-quality findings, not a declared type-path collapse. The probe's
    NULL-upsert-key count is the same kind of data finding. Any real
    fidelity stamp or another issue keeps the gate a fidelity signal.
    """
    details = details or {}
    if details.get("fidelity_collapse") is True:
        return False
    if str(gate_id or "") != "g9_data_integrity":
        return False
    issues = details.get("issue_texts") or details.get("issues") or []
    texts = [str(i) for i in issues[:20] if str(i).strip()]
    return bool(texts) and all(
        bool(_EXPECTATION_ISSUE_RE.match(t.lstrip()) or _NULL_KEY_ISSUE_RE.search(t))
        for t in texts
    )


def _is_encoding_signal(
    message: str,
    details: dict[str, Any] | None,
    gate_id: str,
) -> bool:
    """True for control-character / undecodable-byte findings on the sample."""
    details = details or {}
    if details.get("fidelity_collapse") is True:
        return False
    if details.get("encoding_issues"):
        return True
    if str(gate_id or "") not in {"g9_data_integrity", "g3_encoding", "g9_encoding"}:
        return False
    return bool(_ENCODING_RE.search(_blob(message, details)))


def _is_transform_error_signal(
    message: str,
    details: dict[str, Any] | None,
    gate_id: str,
) -> bool:
    """Sample cast / transform failures — not declared type-path fidelity collapse."""
    details = details or {}
    if details.get("fidelity_collapse") is True:
        return False
    gid = str(gate_id or "")
    if gid not in {
        "g5_dry_run",
        "g5_sample",
        "g5_sample_validation",
        "g8_reconciliation",
        "g9_data_integrity",
    }:
        return False
    kind = str(details.get("kind") or "").lower()
    if kind == "transform_errors":
        return True
    msg_l = (message or "").lower()
    if "unknown transform" in msg_l:
        return True
    if "dry-run failed" in msg_l or "transform errors" in msg_l:
        return True
    if "cannot coerce to" in msg_l:
        return True
    for issue in (details.get("errors") or details.get("issues") or [])[:12]:
        if "cannot coerce" in str(issue).lower():
            return True
    return False


def _is_upsert_ddl_signal(details: dict[str, Any] | None) -> bool:
    """D101 — upsert into an existing table that lacks a unique key on the
    conflict columns. DataFlow disclosed the DDL it would run; it is not a
    source-duplicate finding and must not fold into duplicate_identity."""
    details = details or {}
    return str(details.get("rule_id") or "") == "g_upsert_dest_key"


def _is_collision_unreadable_signal(details: dict[str, Any] | None) -> bool:
    """The collision probe could not read stored keys: no duplicate was found.

    Folding it into duplicate_identity told the operator the uniqueness check
    failed on data; the gate's own message names the missing read access.
    """
    return str((details or {}).get("rule_id") or "") == "g6_target_ddl.append_collision_unreadable"


def _is_destination_collision_signal(details: dict[str, Any] | None) -> bool:
    """True for a key the destination already stores, not a duplicate in the source.

    The append collision probe stamps ``sample_collisions`` with its own rule id.
    Only the probe's own evidence counts: matching on prose would relabel a real
    source duplicate as a destination collision and send the operator to change
    the sync mode instead of deduplicating.
    """
    details = details or {}
    rule_id = str(details.get("rule_id") or "")
    if rule_id.startswith("g6_target_ddl.append_key_collision"):
        return True
    return bool(details.get("sample_collisions")) and (
        details.get("remediation_kind") == "change_sync_mode"
    )


_REPEATED_KEY_RE = re.compile(
    r"([^\s:\"']+(?: \+ [^\s:\"']+)*): duplicate (?:composite )?key values "
    r"(?:from source probe )?\(((?:[^()]|\([^()]*\))*)\)"
)
_ONE_PART = re.compile(r"\(([^(),]*)\)")


def _repeated_key_summary(signals: list[dict[str, Any]]) -> str:
    """Name the repeated key values a duplicate gate found (QA C2, D205).

    "sku: duplicate key values (SKU-00007×2)" becomes the finding's summary,
    and the routes that resolve it.
    """
    import json as _json

    texts: list[str] = []
    for sig in signals:
        texts.append(str(sig.get("message") or ""))
        try:
            texts.append(_json.dumps(sig.get("details") or {}, default=str, ensure_ascii=False))
        except (TypeError, ValueError):
            continue
    blob = "\n".join(texts)
    match = _REPEATED_KEY_RE.search(blob)
    if not match:
        return ""
    from services.data_integrity import DUPLICATE_KEY_ROUTES, TABLE_DUPLICATE_ROUTE_TEXTS

    # A one-column destination key is spelled as a tuple: "(sku)", "(A)×2".
    label = _ONE_PART.sub(r"\1", match.group(1))
    values = _ONE_PART.sub(r"\1", match.group(2))
    routes = next(
        (r for r in TABLE_DUPLICATE_ROUTE_TEXTS if r in blob),
        DUPLICATE_KEY_ROUTES,
    )
    return f"Key {label} repeats in the source ({values}). " + routes


def _is_duplicate_signal(
    message: str,
    details: dict[str, Any] | None,
    gate_id: str,
) -> bool:
    details = details or {}
    # Missing Map PK is a set-identity remediation — not a duplicate-key finding.
    # ``Identity key required`` otherwise matches ``identity.?key`` in ``_DUP_RE``.
    rule_id = str(details.get("rule_id") or "")
    if (
        rule_id.endswith("missing_identity")
        or details.get("remediation_kind") == "set_primary_key"
        or re.search(r"identity key required", str(message or ""), re.I)
    ):
        return False
    # g9_sync_contract "Missing primary key / Missing cursor" is an *incomplete
    # contract*, not a duplicate finding — ``Missing primary key`` matches
    # ``primary.?key`` in ``_DUP_RE`` and minted a phantom "Duplicate identity
    # keys" root that hid the real missing-key/cursor message (QA T11/T08).
    if str(gate_id or "") == "g9_sync_contract":
        return False
    # The upsert key gate's own remedies (declare a key, approve the disclosed
    # unique index, pick an indexable key) are not duplicate rows: only its
    # duplicate-value probe finding is.
    if (
        str(gate_id or "") == "g_upsert_dest_key"
        and details.get("remediation_kind") in {"declare_key", "approve_ddl_or_dedupe", "choose_indexable_key"}
        and not details.get("duplicate_key_count")
    ):
        return False
    if re.search(r"sync mode contract incomplete", str(message or ""), re.I):
        return False
    if re.search(r"missing (?:primary key|cursor)", str(message or ""), re.I):
        return False
    # wal_level=replica and the query-CDC refusal both mention "primary key"
    # without any duplicate row. Those are capture failures (R3-H1).
    blob_early = _blob(message, details)
    if re.search(r"wal_level|logical decoding", blob_early, re.I):
        return False
    # A server that forces a PRIMARY KEY on CREATE (MySQL D2) is a target-DDL
    # requirement; no duplicate row is involved.
    if re.search(r"sql_require_primary_key|innodb_force_primary_key", blob_early, re.I):
        return False
    if re.search(r"poll cursor .+ is the primary key", blob_early, re.I):
        return False
    if details.get("duplicate_keys") or details.get("identity_duplicates"):
        return True
    blob = _blob(message, details)
    if _DUP_RE.search(blob):
        return True
    return gate_id in _DUP_GATE_IDS and bool(_DUP_RE.search(blob))


def _raw_signal_blockers(blockers: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Blockers that are evidence, not a previous pass's conclusions.

    Preflight collapses roots twice (file preflight, then policy gates). The
    second pass sees the first pass's ``rc-*`` blockers and their ``proof_N``
    echoes; their remediation prose ("needs an identity key") matched the
    duplicate regex and minted a duplicate_identity root no data produced
    (QA T1: constant rc-duplicate-identity-87d820160a90 on unique keys).
    """
    prior_roots = {
        str(b.get("message") or "")
        for b in blockers
        if (b.get("details") or {}).get("root_cause")
    }
    return [
        b
        for b in blockers
        if not (b.get("details") or {}).get("root_cause")
        and not (
            str(b.get("id") or "").startswith("proof_")
            and str(b.get("message") or "") in prior_roots
        )
    ]


def _source_from_pair_label(label: str) -> str:
    """Parse ``source→target`` / ``source -> target`` labels to source column.

    Never invent column names from free prose (e.g. the G9 note
    ``Preflight blocked the transfer (0 rows written)…``).
    """
    name = str(label or "").strip()
    if not name:
        return ""
    # Strip leading ``row N `` from G8-style lines.
    name = re.sub(r"^row\s+\d+\s+", "", name, flags=re.I)
    for sep in ("→", "->"):
        if sep in name:
            left = name.split(sep, 1)[0].strip()
            # Bare identifier only — reject multi-word prose.
            if re.fullmatch(r"[\w.]+", left):
                return left
            return ""
    # No arrow: only accept a bare identifier (optionally with type paren).
    head = name.split("(", 1)[0].strip()
    if re.fullmatch(r"[\w.]+", head):
        return head
    return ""


def _first_cell_refusal(sources: list[dict[str, Any]]) -> str:
    """The first per-cell refusal text in transform gates (a row-numbered one wins)."""
    texts: list[str] = []
    for src in sources:
        details = src.get("details") or {}
        for key in ("errors", "issue_texts"):
            texts.extend(str(t).strip() for t in (details.get(key) or [])[:12] if str(t).strip())
    with_row = next((t for t in texts if re.match(r"row \d+\b", t, re.I)), "")
    return (with_row or (texts[0] if texts else ""))[:240]


def _columns_from_details(details: dict[str, Any] | None) -> list[str]:
    details = details or {}
    cols: list[str] = []
    for key in ("affected_columns", "columns", "column"):
        val = details.get(key)
        if isinstance(val, list):
            cols.extend(str(x) for x in val if x)
        elif isinstance(val, str) and val.strip():
            parsed = _source_from_pair_label(val.strip())
            if parsed:
                cols.append(parsed)
            elif re.fullmatch(r"[\w.]+", val.strip()):
                cols.append(val.strip())
    for key in ("risk_unacknowledged", "structural_unacknowledged"):
        for entry in details.get(key) or []:
            left = _source_from_pair_label(str(entry))
            if left:
                cols.append(left)
    for issue in details.get("issues_detail") or details.get("issues") or []:
        if isinstance(issue, dict):
            src = issue.get("source") or issue.get("column") or issue.get("target")
            if src:
                cols.append(str(src))
        elif isinstance(issue, str):
            m = re.search(r"Column ['\"]?([\w.]+)['\"]?", issue, re.I)
            if m:
                cols.append(m.group(1))
            else:
                left = _source_from_pair_label(issue)
                if left:
                    cols.append(left)
    # Also harvest structured dry-run error lines.
    for err in details.get("errors") or []:
        left = _source_from_pair_label(str(err))
        if left:
            cols.append(left)
    # Dedupe preserve order
    seen: set[str] = set()
    out: list[str] = []
    for c in cols:
        if c not in seen:
            seen.add(c)
            out.append(c)
    return out


#: Separator in a ``SOURCE_TYPE → TARGET_TYPE`` label. One owner, because the
#: label is both printed to the operator and read back to resolve the pair.
_TYPE_PATH_ARROW = " → "


def _collect_type_paths(
    entries: list[dict[str, Any]],
    coercion_report: dict[str, Any],
) -> dict[str, str]:
    """Map column → ``SOURCE_TYPE → TARGET_TYPE`` from every evidence shape.

    Gates carry the pair on ``issues_detail`` rows; the coercion probe carries it
    on its per-column report. Either one is enough to name the path.
    """
    paths: dict[str, str] = {}

    def _record(row: Any) -> None:
        if not isinstance(row, dict):
            return
        col = row.get("source") or row.get("column")
        src_type = str(row.get("source_type") or "").strip()
        tgt_type = str(row.get("target_type") or "").strip()
        if col and src_type and tgt_type:
            paths.setdefault(str(col), f"{src_type}{_TYPE_PATH_ARROW}{tgt_type}")

    for entry in entries:
        details = (entry or {}).get("details") or {}
        if not isinstance(details, dict):
            continue
        for row in details.get("issues_detail") or details.get("issues") or []:
            _record(row)
    for row in coercion_report.get("columns") or []:
        _record(row)
    return paths


def _type_path_display(src_type: str, tgt_type: str, dest_db: str) -> str:
    """``SOURCE → TARGET`` with a document store's instant carrier named as one.

    A BSON / Elasticsearch ``date`` printed as ``DATE`` told the operator their
    timestamps were being cut to a calendar day (D136), when the real finding
    is the zone or the sub-millisecond digits.
    """
    from services.carrier_instant import temporal_carrier_display_label

    return f"{src_type}{_TYPE_PATH_ARROW}{temporal_carrier_display_label(tgt_type, dest_db)}"


def _column_type_path_label(
    column: str, type_paths: dict[str, str], dest_db: str = ""
) -> str:
    """``name SOURCE_TYPE → TARGET_TYPE`` when the pair is known, else the name.

    A bare column name sends the operator hunting through Map for what is wrong
    with it. The type path is the finding itself, and it is what lets them judge
    whether the verdict is even right.
    """
    path = type_paths.get(column)
    if not path:
        return column
    src_type, _, tgt_type = path.partition(_TYPE_PATH_ARROW)
    return f"{column} {_type_path_display(src_type.strip(), tgt_type.strip(), dest_db)}"


def _destination_db(preflight: dict[str, Any]) -> str:
    """The destination engine the gates ran against, or ``""`` when unstamped.

    Carrier semantics are engine-specific — a bare ``date`` token is a
    wall-clock day in SQL and an instant in BSON — so a remediation resolved
    without the engine would be advice about a different database.
    """
    for key in ("destination_db_type", "dest_db_type"):
        val = preflight.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    dest = preflight.get("destination")
    if isinstance(dest, dict):
        for key in ("db_type", "format", "type"):
            val = dest.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
    return ""


def _zoneless_instant_remedies(
    columns: list[str],
    type_paths: dict[str, str],
    dest_db: str,
) -> list[str]:
    """Per-column remediation for a zoneless source landing on an instant carrier.

    The generic fidelity fix ("remap to a preserving type, or sign
    CAST_AND_CONTINUE") is a dead end for this path: a destination whose only
    temporal carrier is an instant has nothing zoneless to remap to, and casting
    on regardless is precisely the guessed-UTC shift the block exists to prevent.
    The exit is the operator declaring the zone the source recorded, and the
    wording comes from ``services.timezone_policy`` so Map, Validate and this
    summary cannot describe the same policy differently.
    """
    from services.timezone_policy import POLICY_UTC_INVENT, resolve_timezone_policy

    out: list[str] = []
    for col in columns:
        path = type_paths.get(col) or ""
        if _TYPE_PATH_ARROW not in path:
            continue
        src_type, tgt_type = (p.strip() for p in path.split(_TYPE_PATH_ARROW, 1))
        policy = resolve_timezone_policy(src_type, tgt_type, dest_db=dest_db)
        if policy is None or policy.policy != POLICY_UTC_INVENT or not policy.remediation:
            continue
        out.append(f"{col} ({_type_path_display(src_type, tgt_type, dest_db)}): {policy.remediation}")
    return out


def _sample_rows(preflight: dict[str, Any]) -> int | None:
    cr = preflight.get("coercion_report") or {}
    if isinstance(cr.get("sampled_rows"), int):
        return int(cr["sampled_rows"])
    gates = preflight.get("gates") or []
    for g in gates:
        details = (g or {}).get("details") or {}
        scope = details.get("evidence_scope") or {}
        if isinstance(scope.get("sample_rows"), int):
            return int(scope["sample_rows"])
        if isinstance(details.get("sample_rows"), int):
            return int(details["sample_rows"])
    return None


def _estimated_rows(preflight: dict[str, Any]) -> int | None:
    for key in ("row_count", "row_count_estimate", "estimated_rows"):
        val = preflight.get(key)
        if isinstance(val, int) and val >= 0:
            return val
    plan = preflight.get("validation_plan") or {}
    if isinstance(plan.get("row_count_estimate"), int):
        return int(plan["row_count_estimate"])
    return None


def _root_id(kind: str, columns: list[str], gate_ids: list[str]) -> str:
    raw = f"{kind}|{','.join(sorted(columns))}|{','.join(sorted(gate_ids))}"
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:12]
    return f"rc-{kind.replace('_', '-')}-{digest}"


#: Title of the root cause the engine raises for sample cast / transform failures.
CAST_FAILURE_ROOT_TITLE = "Sample transform / cast failures"

#: The acceptance object every surface takes (QA r12 D2).
_QUARANTINE_ACCEPTANCE = (
    "risk_acceptance {execution_policy: CAST_AND_CONTINUE, on_cast_failure: "
    "quarantine, approved_by, reason}"
)

#: The way out that keeps the valid rows: load them and hold the failing ones out
#: in quarantine instead of refusing the whole run (D170). Named per surface so
#: every field it cites exists (QA r12 D2: REST had no such input).
QUARANTINE_REPLAN_FIX = (
    f"Re-plan with quarantine: pass {_QUARANTINE_ACCEPTANCE} to MCP plan_transfer "
    "/ start_transfer, or as the risk_acceptance form field (JSON-encoded) on REST "
    "POST /api/v1/transfer/run, so the failing rows are held out for review and "
    "the valid rows load"
)


def quarantine_retry_fix(job_id: str) -> str:
    """The same way out for a job that already *failed* on cast failures.

    A failed job is retried, not re-run: ``rerun_job`` / ``/rerun`` refuse a
    failed job, so naming them sent the operator to a dead end (QA r12 D2,
    Snowflake D6). ``retry_job`` and ``/retry`` take the acceptance.
    """
    jid = str(job_id or "").strip() or "{job_id}"
    return (
        f"Retry with quarantine: pass {_QUARANTINE_ACCEPTANCE} to MCP retry_job, "
        f"or in the JSON body of REST POST /api/v1/connectors/jobs/{jid}/retry "
        '({"risk_acceptance": {...}}), so the failing rows are held out for review '
        "and the valid rows load (a new run takes it as the risk_acceptance form "
        "field on POST /api/v1/transfer/run)"
    )


#: ERR-33: what a person does in the product. The MCP / REST form of the same
#: action is ``quarantine_retry_fix`` and travels as the action's ``api`` form.
QUARANTINE_RETRY_UI = (
    "Retry with quarantine: open the job, choose Retry and turn on "
    "\"Hold out rows that fail\", so the failing rows are held out for review and the "
    "valid rows load"
)


def quarantine_retry_action(job_id: str) -> dict[str, str]:
    """The one next action for a cast-failure refusal, in UI and API form."""
    return {
        "label": QUARANTINE_RETRY_UI,
        "ui": "retry_with_quarantine",
        "api": quarantine_retry_fix(job_id),
    }


def _confidence_floor_by_mode() -> str:
    """Which validation modes move G4's floor — none of the writing ones below 0.75."""
    from services.validation_mode_contract import confidence_floor_for_mode

    balanced = confidence_floor_for_mode("balanced")
    return (
        f"validation_mode does not lower this floor below {balanced:g}: balanced, "
        f"lenient and migration all use {balanced:g} (strict "
        f"{confidence_floor_for_mode('strict'):g}). Lenient holds out cells that "
        "fail to cast; it does not accept a low-confidence mapping"
    )


_CONFIDENCE_FLOOR_BY_MODE = _confidence_floor_by_mode()


def _mapping_confidence_fix(columns: list[str]) -> str:
    """G4's way out on every surface (D329): Studio Map, or a signed acceptance.

    A verified continue-policy contract on the pair clears G4 like
    ``user_override`` (D197); ``risk_acceptance`` is how MCP and REST sign one.
    """
    from services.risk_acceptance import RISK_ACCEPTANCE_SURFACES

    named = ", ".join(columns[:8])
    return (
        "Open Map → review low-confidence pairs → Approve with evidence or remap "
        "to the correct target → re-run Validate. Without Studio, sign the "
        "reviewed pairs: pass risk_acceptance {approved_by, reason, "
        "execution_policy: TRANSFORM_AND_CONTINUE (a column transform) or "
        "CAST_AND_CONTINUE"
        + (f", columns: [{named}]" if named else "")
        + f"}} to {RISK_ACCEPTANCE_SURFACES}. {_CONFIDENCE_FLOOR_BY_MODE}."
    )


def _pending_widen_paths(preflight: dict[str, Any]) -> dict[str, str]:
    """``column -> "OLD → NEW"`` for every approvable destination widen.

    Read from the drift report Validate already produced (``widen_type``
    entries: a source column that widened past an existing destination carrier
    of the same family), so the headline and the approval decision share one
    source.
    """
    drift = preflight.get("schema_drift") if isinstance(preflight.get("schema_drift"), dict) else {}
    evolution = drift.get("schema_evolution") if isinstance(drift.get("schema_evolution"), dict) else {}
    out: dict[str, str] = {}
    for item in evolution.get("additive") or []:
        if not isinstance(item, dict) or str(item.get("kind") or "") != "widen_type":
            continue
        col = str(item.get("column") or item.get("source") or "").strip()
        if col:
            out[col.lower()] = f"{item.get('old_type')} → {item.get('new_type')}"
    return out


#: Blockers that restate an approvable widen in their own words.
_WIDEN_RESTATING_BLOCKERS = frozenset({"schema_mismatch", "schema_drift", "g3f_population_fit"})


def _type_widening_root(
    cols: list[str],
    widening: dict[str, str],
    *,
    gate_ids: list[str],
    absorbed: list[str],
    sample_n: int | None,
    est_n: int | None,
) -> MigrationRootCause:
    """Root for source columns that widened past the destination (D191)."""
    label = ", ".join(f"{c} {widening[c.lower()]}" for c in cols[:5]) + (
        f" (+{len(cols) - 5} more)" if len(cols) > 5 else ""
    )
    absorbed_ids = sorted({*absorbed, *_WIDEN_RESTATING_BLOCKERS})
    return MigrationRootCause(
        root_id=_root_id("type_widening", cols, gate_ids),
        kind="type_widening_approval",
        title="Source type widening needs approval",
        summary=(
            f"{len(cols)} source column(s) widened past the existing destination "
            f"column ({label}) — impacts {len(absorbed)} gate check(s)"
        ),
        business_impact=(
            "The destination column is narrower than the source until it is "
            "ALTERed. Nothing is lost or written until the widen is approved."
        ),
        affected_columns=list(cols),
        affected_rows_sample=sample_n,
        estimated_total_rows=est_n,
        risk_level="medium",
        recommended_fix=(
            "Approve the widen: pass schema_drift_acknowledged=true to "
            "plan_transfer / start_transfer (or use schema_policy="
            "propagate_columns); Execute ALTERs the destination column to the "
            "source's size before it writes"
        ),
        alternative_fixes=[
            "Acknowledge drift for this run in Studio",
            "Map the column to a new, wider destination column",
        ],
        recovery_strategy="Re-plan with the approval; the same decision runs at Execute.",
        expected_runtime_impact="One ALTER COLUMN per widened column before the write.",
        quarantine_policy="none",
        documentation="docs/use/verification.md",
        impacted_gates=list(gate_ids),
        absorbed_blocker_ids=absorbed_ids,
        severity="block",
    )


#: Gates that answer "could the endpoint be reached / read at all".
ENDPOINT_GATE_IDS = frozenset({"g1_source", "g2_destination"})


def endpoint_unavailable_blockers(preflight: dict[str, Any] | None) -> list[dict[str, Any]]:
    """Blocking G1/G2 results: the source could not be read or the destination reached."""
    return [
        g
        for g in ((preflight or {}).get("gates") or [])
        if isinstance(g, dict)
        and str(g.get("id") or "") in ENDPOINT_GATE_IDS
        and str(g.get("status") or "").lower() == "block"
    ]


def build_root_causes(preflight: dict[str, Any] | None) -> list[MigrationRootCause]:
    """Collapse multi-gate failures into operator-facing migration roots."""
    if not preflight:
        return []

    gates = [g for g in (preflight.get("gates") or []) if g]
    blockers = [b for b in (preflight.get("blockers") or []) if b]
    sample_n = _sample_rows(preflight)
    est_n = _estimated_rows(preflight)

    fidelity_gates = [
        g
        for g in gates
        if g.get("status") == "block"
        and _is_fidelity_signal(str(g.get("message") or ""), g.get("details") or {}, str(g.get("id") or ""))
    ]
    fidelity_blockers = [
        b
        for b in blockers
        if _is_fidelity_signal(str(b.get("message") or ""), b.get("details") or {}, str(b.get("id") or ""))
    ]

    roots: list[MigrationRootCause] = []

    # Fidelity: collapse even a single fidelity-facing block into one root so
    # operators never see N duplicate CTAs for one lossy mapping path.
    # An endpoint that could not be reached or read leaves the type gates
    # judging nothing: no destination types, no sample. Their blocks are
    # consequences, and titling them "fidelity collapse" hid the real cause
    # (D191). The endpoint gate leads instead.
    if (
        len(fidelity_gates) + len(fidelity_blockers) >= 1
        and not endpoint_unavailable_blockers(preflight)
    ):
        gate_ids = sorted(
            {
                *[str(g.get("id")) for g in fidelity_gates if g.get("id")],
                *[
                    str(b.get("id"))
                    for b in fidelity_blockers
                    if b.get("id") and str(b.get("id")) in _FIDELITY_GATE_IDS
                ],
            }
        )
        if gate_ids or fidelity_blockers:
            cols: list[str] = []
            for g in fidelity_gates:
                cols.extend(_columns_from_details(g.get("details") or {}))
            for b in fidelity_blockers:
                cols.extend(_columns_from_details(b.get("details") or {}))
            # Coercion report: only blocking severity. Signed continue-policy
            # rows stay fidelity_collapse=true with severity=warn — they must
            # not re-inflate a blocking root after Accept risk.
            cr = preflight.get("coercion_report") or {}
            for col in cr.get("columns") or []:
                if not isinstance(col, dict):
                    continue
                sev = str(col.get("severity") or "").lower()
                if sev != "block":
                    continue
                # Empty cells and ordinary cast misses are a sample-transform
                # root. Folding them in here labeled INTEGER→BIGINT as collapse.
                if not col.get("fidelity_collapse") and str(
                    col.get("failure_class") or ""
                ) in {
                    "EMPTY_VALUE_NOT_NULLABLE",
                    "TYPE_CAST_FAILURE",
                    "INVALID_TIMESTAMP",
                    "INVALID_BOOLEAN",
                    "INVALID_NUMERIC",
                    "SEMANTIC_TRANSFORM_FAILURE",
                }:
                    continue
                src = col.get("source") or col.get("column")
                if src:
                    cols.append(str(src))
            cols = list(dict.fromkeys(cols))
            absorbed = sorted(
                {
                    *[str(g.get("id")) for g in fidelity_gates if g.get("id")],
                    *[str(b.get("id")) for b in fidelity_blockers if b.get("id")],
                }
            )
            type_paths = _collect_type_paths(fidelity_gates + fidelity_blockers, cr)
            dest_db = _destination_db(preflight)
            zone_remedies = _zoneless_instant_remedies(cols, type_paths, dest_db)
            col_label = ", ".join(
                _column_type_path_label(c, type_paths, dest_db) for c in cols[:5]
            ) + (f" (+{len(cols) - 5} more)" if len(cols) > 5 else "")
            if cols:
                summary = (
                    f"{len(cols)} column(s) collapse fidelity on write"
                    f" ({col_label}) — impacts {len(absorbed)} gate check(s)"
                )
            else:
                # Never claim "0 columns collapse" — that is an extraction bug.
                summary = (
                    f"Fidelity risk across type path — impacts "
                    f"{len(absorbed)} gate check(s); open Map for column detail"
                )
            summary += _millisecond_count_note(fidelity_gates)
            widening = _pending_widen_paths(preflight)
            if cols and all(c.lower() in widening for c in cols):
                # Every "collapse" is a source column that widened past an
                # existing destination carrier: an approvable ALTER, not a
                # lossy type path. Name that class of change and its one
                # approval (D191).
                roots.append(
                    _type_widening_root(
                        cols,
                        widening,
                        gate_ids=gate_ids or absorbed,
                        absorbed=absorbed,
                        sample_n=sample_n,
                        est_n=est_n,
                    )
                )
            else:
                roots.append(
                    MigrationRootCause(
                        root_id=_root_id("fidelity_collapse", cols, gate_ids or absorbed),
                        kind="fidelity_collapse",
                        title="Lossy / fidelity collapse across type path",
                        summary=summary,
                        business_impact=(
                            "Declared source→destination types (or nested shapes) lose "
                            "precision or domain on write. Execute stays locked until Map "
                            "remaps carriers or a Migration Risk Contract with an explicit "
                            "continue policy is signed."
                        ),
                        affected_columns=cols,
                        affected_rows_sample=sample_n,
                        estimated_total_rows=est_n,
                        risk_level="high",
                        recommended_fix=(
                            # A zone the source never recorded cannot be remapped
                            # into existence, so that exit leads the fix when this
                            # is the path — the generic remap advice follows it.
                            "; ".join(r.rstrip(". ") for r in zone_remedies)
                            + ". Otherwise: open Map → Remap to a fidelity-preserving type."
                            if zone_remedies
                            else (
                                "Open Map → Remap to a fidelity-preserving type, or "
                                "Accept · cast & continue (Migration Risk Contract with "
                                "CAST_AND_CONTINUE) → re-run Validate."
                            )
                        ),
                        alternative_fixes=[
                            *(
                                ["Declare the source zone (assume_timezone:<IANA zone>) on Map"]
                                if zone_remedies
                                else []
                            ),
                            "Remap destination column to TEXT/VARCHAR/STRING",
                            "Sign QUARANTINE_ROW contract for cast failures",
                            "Widen DECIMAL/INTEGER capacity when narrowing is the only issue",
                        ],
                        recovery_strategy=(
                            "After remap or Risk Contract, re-Validate. Failed casts under "
                            "CAST_AND_CONTINUE hold out to quarantine/DLQ — primary table "
                            "must not invent NULL unless the contract says so."
                        ),
                        expected_runtime_impact=(
                            "Re-Validate is sample-scoped; changing destination DDL requires "
                            "a new Map revision and full rewrite of already-written tables."
                        ),
                        quarantine_policy=(
                            "holdout_rejected_rows under CAST_AND_CONTINUE "
                            "(see docs/use/verification.md)"
                        ),
                        rollback_policy="DOCUMENT_ONLY",
                        documentation="docs/use/verification.md",
                        impacted_gates=gate_ids or absorbed,
                        absorbed_blocker_ids=absorbed,
                        severity="block",
                    )
                )

    # Incomplete Migration Risk Contract — only a standalone root when there is
    # no fidelity collapse. Same lossy path with G3/G6/G9 + missing contract
    # collapses into the fidelity root (one operator CTA).
    risk_gates = [
        g
        for g in gates
        if g.get("status") == "block"
        and _is_risk_contract_incomplete_signal(
            str(g.get("message") or ""), g.get("details") or {}, str(g.get("id") or "")
        )
    ]
    risk_blockers = [
        b
        for b in blockers
        if _is_risk_contract_incomplete_signal(
            str(b.get("message") or ""), b.get("details") or {}, str(b.get("id") or "")
        )
    ]
    if risk_gates or risk_blockers:
        risk_absorbed = sorted(
            {
                *[str(g.get("id")) for g in risk_gates if g.get("id")],
                *[str(b.get("id")) for b in risk_blockers if b.get("id")],
            }
        )
        risk_cols: list[str] = []
        for src in risk_gates + risk_blockers:
            risk_cols.extend(_columns_from_details(src.get("details") or {}))
        risk_cols = list(dict.fromkeys(risk_cols))
        widen_root = next((r for r in roots if r.kind == "type_widening_approval"), None)
        fidelity_root = next((r for r in roots if r.kind == "fidelity_collapse"), None)
        if widen_root is not None and all(
            c in widen_root.affected_columns for c in risk_cols
        ):
            # The contract G4 asks for is the widen's own lossy pair; the
            # approval clears both (stamp_approved_widens), so one CTA.
            widen_root.absorbed_blocker_ids = sorted(
                set(widen_root.absorbed_blocker_ids) | set(risk_absorbed)
            )
        elif fidelity_root is not None:
            merged_cols = list(
                dict.fromkeys([*fidelity_root.affected_columns, *risk_cols])
            )
            merged_absorbed = sorted(
                set(fidelity_root.absorbed_blocker_ids) | set(risk_absorbed)
            )
            merged_paths = _collect_type_paths(
                [*gates, *blockers], preflight.get("coercion_report") or {}
            )
            col_label = ", ".join(
                _column_type_path_label(c, merged_paths, _destination_db(preflight))
                for c in merged_cols[:5]
            ) + (f" (+{len(merged_cols) - 5} more)" if len(merged_cols) > 5 else "")
            fidelity_root.affected_columns = merged_cols
            fidelity_root.absorbed_blocker_ids = merged_absorbed
            fidelity_root.impacted_gates = sorted(
                set(fidelity_root.impacted_gates) | set(risk_absorbed)
            )
            if merged_cols:
                fidelity_root.summary = (
                    f"{len(merged_cols)} column(s) collapse fidelity on write"
                    f" ({col_label}) — impacts {len(merged_absorbed)} gate check(s)"
                ) + _millisecond_count_note(gates)
            else:
                fidelity_root.summary = (
                    f"Fidelity risk across type path — impacts "
                    f"{len(merged_absorbed)} gate check(s); open Map for column detail"
                )
        else:
            col_label = ", ".join(risk_cols[:5]) + (
                f" (+{len(risk_cols) - 5} more)" if len(risk_cols) > 5 else ""
            )
            roots.append(
                MigrationRootCause(
                    root_id=_root_id(
                        "risk_contract_incomplete", risk_cols, risk_absorbed
                    ),
                    kind="risk_contract_incomplete",
                    title="Migration Risk Contract required",
                    summary=(
                        (
                            f"{len(risk_cols)} mapping(s) need a signed continue-policy "
                            f"Risk Contract ({col_label})"
                            if risk_cols
                            else "Signed continue-policy Risk Contract required"
                        )
                        + f" — impacts {len(risk_absorbed)} gate check(s)"
                    ),
                    business_impact=(
                        "Map already flagged these paths, but Validate did not receive a "
                        "verified Migration Risk Contract with an explicit continue policy "
                        "(CAST_AND_CONTINUE / QUARANTINE_ROW / …). Boolean ack alone never "
                        "unlocks Execute."
                    ),
                    affected_columns=risk_cols,
                    affected_rows_sample=sample_n,
                    estimated_total_rows=est_n,
                    risk_level="high",
                    recommended_fix=(
                        "Open Map → Accept risk → choose an explicit execution policy → "
                        "Sign Risk Contract → re-run Validate (contracts must be on the "
                        "mappings payload)."
                    ),
                    alternative_fixes=[
                        "Remap to a fidelity-preserving destination type",
                        "Use QUARANTINE_ROW when cast failures should hold out rows",
                        "Confirm Validate request includes risk_contract on each column",
                    ],
                    recovery_strategy=(
                        "After a clearing contract is present on each listed column, "
                        "re-Validate. Execute stays locked until G4 / proof contract "
                        "checks pass."
                    ),
                    expected_runtime_impact=(
                        "Re-Validate only — no destination rewrite until Execute"
                    ),
                    quarantine_policy=(
                        "per signed execution_policy "
                        "(see docs/use/verification.md)"
                    ),
                    rollback_policy="DOCUMENT_ONLY",
                    documentation="docs/use/verification.md",
                    impacted_gates=risk_absorbed or ["g4_mapping_confidence"],
                    absorbed_blocker_ids=risk_absorbed,
                    severity="block",
                )
            )

    # A source type change (text → int) is schema drift. Reporting it as
    # mapping confidence sent the operator to Map approve (QA R2-078).
    type_changes: list[dict[str, Any]] = []
    for item in [*blockers, *[g for g in gates if g.get("status") == "block"]]:
        if str(item.get("id") or "") != "schema_drift":
            continue
        evolution = (item.get("details") or {}).get("schema_evolution") or {}
        for change in evolution.get("breaking") or []:
            if isinstance(change, dict) and change.get("kind") == "type_change":
                type_changes.append(change)
    type_change_columns = {
        str(change.get("column") or "")
        for change in type_changes
        if change.get("column")
    }
    if type_changes:
        described = "; ".join(
            f"{c.get('column')} {c.get('old_type')} → {c.get('new_type')}"
            for c in type_changes[:5]
        )
        roots.append(
            MigrationRootCause(
                root_id=_root_id(
                    "schema_type_drift",
                    sorted(type_change_columns),
                    ["schema_drift"],
                ),
                kind="schema_type_drift",
                title="Schema type change",
                summary=f"Type drift: {described}.",
                business_impact=(
                    "The source column's type changed. Execute stays locked until "
                    "the mapping is remapped or the drift is acknowledged."
                ),
                affected_columns=sorted(type_change_columns),
                affected_rows_sample=sample_n,
                estimated_total_rows=est_n,
                risk_level="high",
                recommended_fix=(
                    "Use Acknowledge drift for this run if the new type should "
                    "load as-is, or remap the column to a carrier that preserves "
                    "the new type, then re-Validate."
                ),
                alternative_fixes=[
                    "Revert the source column to the previous type",
                    "Set schema_policy to pause_on_change and fix the source first",
                ],
                recovery_strategy="Acknowledge or remap, then re-Validate. Nothing was written.",
                expected_runtime_impact="Re-Validate only",
                quarantine_policy="n/a — no rows moved",
                rollback_policy="DOCUMENT_ONLY",
                documentation="docs/use/verification.md",
                impacted_gates=["schema_drift"],
                absorbed_blocker_ids=["schema_drift"],
                severity="block",
            )
        )

    # Module 3: mapping confidence — G4 is sole hard authority (not proof/G9).
    conf_gates = [
        g
        for g in gates
        if g.get("status") == "block"
        and _is_confidence_floor_signal(
            str(g.get("message") or ""), g.get("details") or {}, str(g.get("id") or "")
        )
    ]
    conf_blockers = [
        b
        for b in blockers
        if _is_confidence_floor_signal(
            str(b.get("message") or ""), b.get("details") or {}, str(b.get("id") or "")
        )
    ]
    if conf_gates or conf_blockers:
        absorbed = sorted(
            {
                *[str(g.get("id")) for g in conf_gates if g.get("id")],
                *[str(b.get("id")) for b in conf_blockers if b.get("id")],
            }
        )
        cols: list[str] = []
        for src in conf_gates + conf_blockers:
            details = (src.get("details") or {})
            for key in ("low_confidence", "ambiguous_mappings"):
                for entry in details.get(key) or []:
                    name = str(entry).split("(")[0].strip()
                    left = name.split("→")[0].strip() if "→" in name else name
                    if left:
                        cols.append(left)
            cols.extend(_columns_from_details(details))
        cols = list(dict.fromkeys(cols))
        named = ", ".join(cols[:8])
        more = f" (+{len(cols) - 8} more)" if len(cols) > 8 else ""
        roots.append(
            MigrationRootCause(
                root_id=_root_id("mapping_confidence", cols, absorbed),
                kind="mapping_confidence",
                title="Mapping confidence below floor",
                summary=(
                    (
                        f"{len(cols)} mapping(s) below the Map confidence floor: "
                        f"{named}{more}"
                        if cols
                        else "Some mapping(s) below the Map confidence floor"
                    )
                    + " — owned by g4_mapping_confidence (not re-blocked by proof/G9)"
                ),
                business_impact=(
                    "Low semantic confidence increases wrong-column risk. Execute stays "
                    "locked until Map review/approve raises confidence or overrides "
                    "with evidence — proof pack reports the score but does not invent "
                    "a second confidence blocker."
                ),
                affected_columns=cols,
                affected_rows_sample=sample_n,
                estimated_total_rows=est_n,
                risk_level="high",
                recommended_fix=_mapping_confidence_fix(cols),
                alternative_fixes=[
                    "Improve source/target column names for lexical match",
                    "Approve with user_override after human review",
                    _CONFIDENCE_FLOOR_BY_MODE,
                ],
                recovery_strategy=(
                    "After Map approve/remap, re-Validate. No write occurs until G4 passes."
                ),
                expected_runtime_impact="Re-Validate only — no dest rewrite until Execute",
                quarantine_policy="n/a — confidence is a Map decision, not a row quarantine",
                rollback_policy="DOCUMENT_ONLY",
                documentation="docs/use/verification.md",
                impacted_gates=absorbed or ["g4_mapping_confidence"],
                absorbed_blocker_ids=absorbed,
                severity="block",
            )
        )
        if type_change_columns and (not cols or set(cols) <= type_change_columns):
            roots.pop()

    # Sample transform / cast failures (empty url, bad decimal, …) — own root.
    # Must not be framed as Lossy / fidelity collapse after TEXT→INTEGER contracts.
    xf_gates = [
        g
        for g in gates
        if g.get("status") == "block"
        and _is_transform_error_signal(
            str(g.get("message") or ""), g.get("details") or {}, str(g.get("id") or "")
        )
        and not _is_fidelity_signal(
            str(g.get("message") or ""), g.get("details") or {}, str(g.get("id") or "")
        )
        and not _is_duplicate_signal(
            str(g.get("message") or ""), g.get("details") or {}, str(g.get("id") or "")
        )
    ]
    xf_blockers = [
        b
        for b in blockers
        if _is_transform_error_signal(
            str(b.get("message") or ""), b.get("details") or {}, str(b.get("id") or "")
        )
        and not _is_fidelity_signal(
            str(b.get("message") or ""), b.get("details") or {}, str(b.get("id") or "")
        )
        and not _is_duplicate_signal(
            str(b.get("message") or ""), b.get("details") or {}, str(b.get("id") or "")
        )
    ]
    if xf_gates or xf_blockers:
        absorbed = sorted(
            {
                *[str(g.get("id")) for g in xf_gates if g.get("id")],
                *[str(b.get("id")) for b in xf_blockers if b.get("id")],
            }
        )
        cols: list[str] = []
        for src in xf_gates + xf_blockers:
            cols.extend(_columns_from_details(src.get("details") or {}))
        cols = list(dict.fromkeys(cols))
        col_label = ", ".join(cols[:5]) + (
            f" (+{len(cols) - 5} more)" if len(cols) > 5 else ""
        )
        # Classify hazards via Decision Kernel so empty→typed ≠ fractional→int.
        # Prefer coercion_report.failure_class (canonical) before parsing gate prose.
        failure_classes: list[str] = []
        try:
            from services.decision_kernel import (
                FailureClass,
                classify_transform_failure,
                recommended_action_for_failure,
            )

            coercion = preflight.get("coercion_report") or {}
            for col in list(coercion.get("columns") or []):
                if not isinstance(col, dict):
                    continue
                if str(col.get("severity") or "") != "block":
                    continue
                fc_raw = str(col.get("failure_class") or "").strip()
                if fc_raw:
                    failure_classes.append(fc_raw)
            blob_parts: list[str] = []
            for src in xf_gates + xf_blockers:
                blob_parts.append(str(src.get("message") or ""))
                details = src.get("details") or {}
                for err in list(details.get("errors") or [])[:12]:
                    blob_parts.append(str(err))
                for it in list(details.get("issue_texts") or [])[:12]:
                    blob_parts.append(str(it))
            for part in blob_parts:
                fc = classify_transform_failure(part)
                if fc is not FailureClass.UNKNOWN:
                    failure_classes.append(fc.value)
            failure_classes = list(dict.fromkeys(failure_classes))
            # Prefer precision-loss / empty-policy when present (action ranking).
            priority = [
                FailureClass.FRACTIONAL_PRECISION_LOSS.value,
                FailureClass.EMPTY_VALUE_NOT_NULLABLE.value,
                FailureClass.SEMANTIC_TRANSFORM_FAILURE.value,
            ]
            ordered = [c for c in priority if c in failure_classes] + [
                c for c in failure_classes if c not in priority
            ]
            failure_classes = ordered
            primary_fc = (
                FailureClass(failure_classes[0])
                if failure_classes
                else FailureClass.TYPE_CAST_FAILURE
            )
            rec_fix = recommended_action_for_failure(primary_fc)
            if len(failure_classes) > 1:
                rec_fix = (
                    rec_fix
                    + " Distinct failure classes on this sample: "
                    + ", ".join(failure_classes)
                    + "."
                )
        except Exception:  # pragma: no cover — kernel always available in GA
            failure_classes = []
            rec_fix = (
                "Open Map → fix types/transforms or Accept risk with "
                "QUARANTINE_ROW / CAST_AND_CONTINUE → re-run Validate."
            )
        biz = (
            "Sample cells cannot pass the same transforms writers use. "
            "Execute stays locked until Map remediates each failure class "
            "(fractional→numeric widen, empty→nullability/quarantine, semantic "
            "transform off) or a continue-policy Risk Contract holds them out."
        )
        if failure_classes:
            biz = (
                f"Failure class(es): {', '.join(failure_classes)}. " + biz
            )
        unknown_name = ""
        for src in xf_gates + xf_blockers:
            blob = " ".join(
                str(part)
                for part in (
                    src.get("message"),
                    src.get("details"),
                )
            )
            named = re.search(r"unknown transform:\s*'([^']+)'", blob, re.I)
            if named:
                unknown_name = named.group(1)
                break
        title = (
            f"Unknown transform: {unknown_name}"
            if unknown_name
            else CAST_FAILURE_ROOT_TITLE
        )
        alternative_fixes = [
            QUARANTINE_REPLAN_FIX,
            "Widen FLOAT/DECIMAL→INT to DOUBLE (preserve numeric meaning before text)",
            "Empty→typed: allow NULL / default or sign QUARANTINE_ROW",
            "Remap image/url columns off the url semantic transform",
            "Sign CAST_AND_CONTINUE only for intentional lossy casts",
        ]
        if any(
            "hash_pii could not load this workspace" in str(src.get("message") or "")
            for src in xf_gates + xf_blockers
        ):
            # D8: the cells fail because the HMAC key is missing, not because
            # of the data. "Transform to identity" would write PII in clear and
            # a continue contract would hold out every row — name the setup.
            from services.preflight_rules import PREFLIGHT_GATE_RULES

            key_rule = PREFLIGHT_GATE_RULES["g_pii_hash_key"]
            title = key_rule["title"]
            rec_fix = key_rule["fix"]
            alternative_fixes = ["Switch the column to mask_pii or redact (no key needed)"]
            absorbed = sorted({*absorbed, "g_pii_hash_key"})
        summary_head = (
            f"Unknown transform: {unknown_name}. "
            if unknown_name
            else ""
        )
        # The class alone ("INVALID_TIMESTAMP") left the operator to dig the
        # value and the reason out of gate details (D52). Lead with the first
        # concrete cell refusal, preferring one that names its row.
        first_refusal = _first_cell_refusal(xf_gates + xf_blockers)
        roots.append(
            MigrationRootCause(
                root_id=_root_id("sample_transform", cols, absorbed),
                kind="sample_transform",
                title=title,
                summary=(
                    summary_head
                    + (
                        f"{len(cols)} column(s) fail write-path transforms on the "
                        f"Validate sample ({col_label})"
                        if cols
                        else "Write-path transforms failed on the Validate sample"
                    )
                    + f" — impacts {len(absorbed)} gate check(s)"
                    + (
                        f" · classes: {', '.join(failure_classes)}"
                        if failure_classes
                        else ""
                    )
                    + (f" · first: {first_refusal}" if first_refusal else "")
                ),
                business_impact=biz,
                affected_columns=cols,
                affected_rows_sample=sample_n,
                estimated_total_rows=est_n,
                risk_level="high",
                recommended_fix=rec_fix,
                alternative_fixes=alternative_fixes,
                recovery_strategy=(
                    "After remap or Risk Contract, re-Validate. Contracted holdouts "
                    "quarantine at write — primary table must not invent NULL unless "
                    "the contract says so."
                ),
                expected_runtime_impact="Re-Validate is sample-scoped",
                quarantine_policy=(
                    "holdout_rejected_rows under CAST_AND_CONTINUE / QUARANTINE_ROW "
                    "(see docs/use/verification.md)"
                ),
                rollback_policy="DOCUMENT_ONLY",
                documentation="docs/use/verification.md",
                impacted_gates=absorbed,
                absorbed_blocker_ids=absorbed,
                severity="block",
            )
        )

    enc_gates = [
        g
        for g in gates
        if g.get("status") == "block"
        and _is_encoding_signal(
            str(g.get("message") or ""), g.get("details") or {}, str(g.get("id") or "")
        )
    ]
    enc_blockers = [
        b
        for b in blockers
        if _is_encoding_signal(
            str(b.get("message") or ""), b.get("details") or {}, str(b.get("id") or "")
        )
    ]
    if enc_gates or enc_blockers:
        absorbed = sorted(
            {
                *[str(g.get("id")) for g in enc_gates if g.get("id")],
                *[str(b.get("id")) for b in enc_blockers if b.get("id")],
            }
        )
        cols = []
        chars: list[str] = []
        transforms: list[str] = []
        for src in enc_gates + enc_blockers:
            details = src.get("details") or {}
            cols.extend(_columns_from_details(details))
            for issue in details.get("encoding_issues") or details.get("issues") or []:
                if not isinstance(issue, dict):
                    continue
                col = issue.get("column") or issue.get("source")
                if col:
                    cols.append(str(col))
                chars.extend(str(c) for c in (issue.get("chars") or []) if c)
                sug = issue.get("suggested_transform")
                if sug:
                    transforms.append(str(sug))
        cols = list(dict.fromkeys(cols))
        chars = list(dict.fromkeys(chars))
        transform = next(iter(dict.fromkeys(transforms)), "strip_controls")
        char_label = f" ({', '.join(chars[:4])})" if chars else ""
        col_label = ", ".join(cols[:5]) + (
            f" (+{len(cols) - 5} more)" if len(cols) > 5 else ""
        )
        roots.append(
            MigrationRootCause(
                root_id=_root_id("encoding_normalization", cols, absorbed),
                kind="encoding_normalization",
                title="Invisible / undecodable characters in source text",
                summary=(
                    (
                        f"{len(cols)} column(s) carry characters that do not "
                        f"survive as data{char_label}: {col_label}"
                    )
                    if cols
                    else f"Undecodable or invisible characters{char_label} on the Validate sample"
                ),
                business_impact=(
                    "Zero-width, bidi and control characters silently break joins, "
                    "lookups and exact-match search in the destination — the value "
                    "looks identical to a human and compares unequal to a machine. "
                    "The type path is not the problem, so remapping it fixes nothing."
                ),
                affected_columns=cols,
                affected_rows_sample=sample_n,
                estimated_total_rows=est_n,
                risk_level="high",
                recommended_fix=(
                    f"Open Map → apply the '{transform}' transform to "
                    f"{col_label or 'the affected column(s)'} → re-run Validate."
                ),
                alternative_fixes=[
                    "Sign QUARANTINE_ROW to hold out affected rows instead of normalizing",
                    "Normalize at the source (Unicode NFC + control strip) and re-read",
                    "Accept the characters explicitly if the destination is a text archive",
                ],
                recovery_strategy=(
                    "Normalization is applied on read, so already-written rows keep "
                    "the original characters — rewrite the affected table after the "
                    "transform is in place."
                ),
                expected_runtime_impact=(
                    "Re-Validate is sample-scoped; the transform costs one pass per cell"
                ),
                quarantine_policy=(
                    "holdout_rejected_rows under QUARANTINE_ROW when normalization is refused"
                ),
                rollback_policy="DOCUMENT_ONLY",
                documentation="docs/use/verification.md",
                impacted_gates=absorbed,
                absorbed_blocker_ids=absorbed,
                severity="block",
            )
        )

    # Keys the destination already stores are not duplicates *in the source* —
    # the source can be perfectly unique. Naming it "duplicate identity keys on
    # the Validate sample" and prescribing "dedupe the source" sends the operator
    # to fix data that is already correct, so this collision owns its own root.
    collision_findings = [
        item
        for item in (
            *[g for g in gates if g.get("status") == "block"],
            *blockers,
        )
        if _is_destination_collision_signal(item.get("details") or {})
    ]
    if collision_findings:
        absorbed = sorted({str(i.get("id")) for i in collision_findings if i.get("id")})
        details = collision_findings[0].get("details") or {}
        key = str((details.get("primary_key") or {}).get("target") or "") or "the identity key"
        if details.get("collision_count") is not None:
            stored = int(details.get("collision_count") or 0)
        else:
            stored = len(details.get("sample_collisions") or [])
        from services.error_taxonomy import sync_mode_words

        sync_mode = sync_mode_words(str(details.get("sync_mode") or "append"))
        sync_mode = f"{'an' if sync_mode[:1] in 'aeiou' else 'a'} {sync_mode}"
        enforced = bool(details.get("key_enforced", True))
        if enforced:
            summary = (
                f"{stored or 'Some'} key value(s) in this batch are already at rest "
                f"in the destination on {key}, which enforces uniqueness — "
                f"{sync_mode} insert aborts on the first one"
            )
        else:
            summary = (
                f"{stored or 'Some'} key value(s) in this batch are already at rest "
                f"in the destination on {key}. That table does not enforce the key, "
                f"so {sync_mode} insert would store a second copy"
            )
        from services.sync_cursor import is_append_sync

        if is_append_sync(str(details.get("sync_mode") or "append")):
            # R6: name the remedy with the refusal — an append never merges.
            summary += (
                f". An append keeps every version and refuses a repeated key on {key}. "
                "To keep one row per key, use sync mode incremental_upsert, or set "
                "duplicate_policy to upsert"
            )
        # D104: another enabled pipeline owns this destination — name it as
        # the cause instead of leaving "the table already has the keys".
        owner_names = [
            str(n) for n in (details.get("conflicting_pipelines") or []) if n
        ]
        if owner_names:
            summary += (
                ". The destination is already written by enabled pipeline(s): "
                + "; ".join(owner_names[:3])
            )
        roots.append(
            MigrationRootCause(
                root_id=_root_id("destination_key_collision", [key], absorbed),
                kind="destination_key_collision",
                title="Destination already stores these keys",
                summary=summary,
                business_impact=(
                    "The write fails outright, so no rows land. Nothing is "
                    "duplicated and nothing at the destination is damaged."
                ),
                affected_columns=[key] if key != "the identity key" else [],
                affected_rows_sample=sample_n,
                estimated_total_rows=est_n,
                risk_level="high",
                recommended_fix=(
                    f"Use sync mode incremental_deduped / incremental_upsert (or upsert) on {key} so an "
                    "updated row replaces the stored one, or set the duplicate "
                    "policy to dedupe_skip to keep the stored row and load only the "
                    "new keys. Use overwrite instead if this load should replace "
                    "the existing table."
                ),
                alternative_fixes=[
                    "Full refresh · overwrite to replace the destination generation",
                    "Append only the rows the destination does not have yet",
                    "Load into a new destination table if both generations must be kept",
                ],
                recovery_strategy=(
                    "Nothing was written, so no cleanup is needed — change the sync "
                    "mode and re-run Validate."
                ),
                expected_runtime_impact=(
                    "Upsert costs a key-resolved write per row; overwrite rewrites "
                    "the whole destination table"
                ),
                quarantine_policy="n/a — the batch is refused before any write",
                rollback_policy="DOCUMENT_ONLY",
                documentation="docs/operate/runbooks.md",
                impacted_gates=absorbed,
                absorbed_blocker_ids=absorbed,
                severity="block",
            )
        )

    upsert_ddl_findings = [
        item
        for item in (
            *[g for g in gates if g.get("status") == "block"],
            *blockers,
        )
        if _is_upsert_ddl_signal(item.get("details") or {})
    ]
    if upsert_ddl_findings:
        absorbed = sorted(
            {str(i.get("id")) for i in upsert_ddl_findings if i.get("id")}
        )
        details = upsert_ddl_findings[0].get("details") or {}
        cols = list(details.get("upsert_key_columns") or [])
        planned_ddl = str(details.get("planned_ddl") or "")
        dup_keys = details.get("duplicate_key_count")
        impossible = str(details.get("impossible_reason") or "")
        # MERGE engines (Snowflake, SQL Server, ...) key the write without an
        # index: there is no DDL to approve, and a unique constraint created
        # by hand is not what keys the merge (Snowflake does not enforce it).
        no_index = not planned_ddl
        if impossible:
            summary = impossible
        elif dup_keys:
            summary = (
                f"Upsert into this existing table keys on "
                f"({', '.join(cols)}), but the destination holds "
                f"{dup_keys} duplicate key value(s) "
                f"({details.get('duplicate_row_count') or 0} rows) and has no "
                f"unique constraint — the merge cannot be keyed safely"
            )
        else:
            summary = (
                f"Upsert into this existing table keys on "
                f"({', '.join(cols)}) but the destination has no unique "
                f"constraint on those columns — {PRODUCT_NAME} would need to run: "
                f"{planned_ddl}"
            )
        roots.append(
            MigrationRootCause(
                root_id=_root_id("upsert_dest_ddl", cols, absorbed),
                kind="upsert_dest_ddl",
                title=(
                    "Upsert key cannot be enforced on the destination"
                    if impossible
                    else "Duplicate upsert keys in destination"
                    if dup_keys
                    else "Upsert needs destination unique key"
                ),
                summary=summary,
                business_impact=(
                    "Without the unique constraint the merge cannot land "
                    "deterministically — the run fails, or rows land "
                    "duplicated."
                ),
                affected_columns=cols,
                affected_rows_sample=sample_n,
                estimated_total_rows=est_n,
                risk_level="high",
                recommended_fix=(
                    "Pick an upsert key the destination can enforce on its "
                    "full value, then re-validate"
                    if impossible
                    else "Deduplicate the destination on the upsert key, then "
                    "re-validate"
                    if dup_keys and no_index
                    else "Deduplicate the destination on the upsert key, then "
                    "approve the disclosed DDL at Validate"
                    if dup_keys
                    else "Approve the disclosed destination DDL at Validate "
                    "and re-run"
                ),
                alternative_fixes=(
                    [
                        "Pick different upsert key columns",
                        "Run full refresh overwrite instead of upsert",
                    ]
                    if impossible or no_index
                    else [
                        "Create a unique constraint on the upsert key yourself, then re-validate",
                        "Pick different upsert key columns",
                        "Run full refresh overwrite instead of upsert",
                    ]
                ),
                recovery_strategy=(
                    "Nothing was written, so no cleanup is needed — resolve "
                    "the key and re-run Validate."
                ),
                expected_runtime_impact=(
                    "None — the merge keys the write without an index"
                    if no_index
                    else "Creating the disclosed unique index is a one-time DDL "
                    "on the destination table"
                ),
                quarantine_policy="n/a — the batch is refused before any write",
                rollback_policy="DOCUMENT_ONLY",
                documentation="docs/operate/runbooks.md",
                impacted_gates=absorbed,
                absorbed_blocker_ids=absorbed,
                severity="block",
            )
        )

    probe_gates = [
        g
        for g in gates
        if g.get("status") == "block"
        and _is_uniqueness_probe_signal(
            str(g.get("message") or ""), g.get("details") or {}, str(g.get("id") or "")
        )
    ]
    probe_blockers = [
        b
        for b in blockers
        if _is_uniqueness_probe_signal(
            str(b.get("message") or ""), b.get("details") or {}, str(b.get("id") or "")
        )
    ]
    if probe_gates or probe_blockers:
        absorbed = sorted(
            {
                *[str(g.get("id")) for g in probe_gates if g.get("id")],
                *[str(b.get("id")) for b in probe_blockers if b.get("id")],
            }
        )
        if absorbed:
            # Surface the probe's own reason (relation not found, driver error,
            # wrong object) — the canned "did not address the source table"
            # erased the real failure and sent operators to re-Validate instead
            # of fixing the actual addressing bug (QA schema_mismatch extra).
            probe_detail = ""
            for g in probe_gates:
                probe = (g.get("details") or {}).get("source_uniqueness_probe")
                if isinstance(probe, dict) and probe.get("message"):
                    probe_detail = str(probe["message"])[:240]
                    break
            if not probe_detail:
                for g in probe_gates:
                    msg = str(g.get("message") or "").strip()
                    if msg:
                        probe_detail = msg[:240]
                        break
            if not probe_detail:
                for b in probe_blockers:
                    msg = str(b.get("message") or "").strip()
                    if msg:
                        probe_detail = msg[:240]
                        break
            roots.append(
                MigrationRootCause(
                    root_id=_root_id("uniqueness_probe_unavailable", [], absorbed),
                    kind="uniqueness_probe_unavailable",
                    title="Source uniqueness probe could not run",
                    summary=(
                        "Validate could not prove source identity uniqueness — "
                        "the probe did not address the source table"
                        + (f" ({probe_detail})" if probe_detail else "")
                    ),
                    business_impact=(
                        "A uniqueness-required sync cannot be approved from the sample "
                        "alone. This is not a type-path fidelity loss and Accept risk "
                        "on Map will not make the probe run."
                    ),
                    affected_columns=[],
                    affected_rows_sample=sample_n,
                    estimated_total_rows=est_n,
                    risk_level="high",
                    recommended_fix=(
                        "Re-run Validate so the uniqueness probe addresses the "
                        "real source relation. Do not Approve eligible or Accept "
                        "risk — a missing table is not a type-path."
                    ),
                    alternative_fixes=[
                        "Re-select the source table from the catalog dropdown",
                        "Switch to append only when the destination has no covering UNIQUE",
                    ],
                    recovery_strategy=(
                        "After the probe runs against the real table, re-Validate. "
                        "No write occurs until G9 can prove or refuse uniqueness."
                    ),
                    expected_runtime_impact="Re-Validate only — no destination rewrite",
                    quarantine_policy="n/a — the probe must run, rows are not quarantined",
                    rollback_policy="DOCUMENT_ONLY",
                    documentation="docs/operate/runbooks.md",
                    impacted_gates=absorbed,
                    absorbed_blocker_ids=absorbed,
                    severity="block",
                )
            )

    dup_gates = [
        g
        for g in gates
        if g.get("status") == "block"
        and not _is_destination_collision_signal(g.get("details") or {})
        and not _is_upsert_ddl_signal(g.get("details") or {})
        and not _is_collision_unreadable_signal(g.get("details") or {})
        and not _is_uniqueness_probe_signal(
            str(g.get("message") or ""), g.get("details") or {}, str(g.get("id") or "")
        )
        and _is_duplicate_signal(str(g.get("message") or ""), g.get("details") or {}, str(g.get("id") or ""))
    ]
    dup_blockers = [
        b
        for b in _raw_signal_blockers(blockers)
        if not _is_destination_collision_signal(b.get("details") or {})
        and not _is_upsert_ddl_signal(b.get("details") or {})
        and not _is_collision_unreadable_signal(b.get("details") or {})
        and not _is_uniqueness_probe_signal(
            str(b.get("message") or ""), b.get("details") or {}, str(b.get("id") or "")
        )
        and _is_duplicate_signal(str(b.get("message") or ""), b.get("details") or {}, str(b.get("id") or ""))
    ]
    if len(dup_gates) + len(dup_blockers) >= 1:
        absorbed = sorted(
            {
                *[str(g.get("id")) for g in dup_gates if g.get("id")],
                *[str(b.get("id")) for b in dup_blockers if b.get("id")],
            }
        )
        if len(absorbed) >= 1:
            cols: list[str] = []
            for g in dup_gates:
                cols.extend(_columns_from_details(g.get("details") or {}))
            for b in dup_blockers:
                cols.extend(_columns_from_details(b.get("details") or {}))
            cols = list(dict.fromkeys(cols))
            _logger.info(
                "root_cause: duplicate_identity from gates=%s blockers=%s columns=%s",
                [g.get("id") for g in dup_gates],
                [b.get("id") for b in dup_blockers],
                cols,
            )
            # D205: name the colliding keys and the destination rule, not a
            # generic "failed on the sample" (the probe walked the population).
            _eq_msg = next(
                (
                    str(x.get("message") or "").split("Data integrity failed: ", 1)[-1]
                    for x in [*dup_gates, *dup_blockers]
                    if "equal under the destination's comparison" in str(x.get("message") or "")
                ),
                "",
            )
            _dup_msg = "" if _eq_msg else _repeated_key_summary([*dup_gates, *dup_blockers])
            roots.append(
                MigrationRootCause(
                    root_id=_root_id("duplicate_identity", cols, absorbed),
                    kind="duplicate_identity",
                    title=(
                        "Duplicate identity keys: distinct source keys collide "
                        "on the destination key"
                        if _eq_msg
                        else "Duplicate identity keys"
                    ),
                    summary=_eq_msg or _dup_msg or (
                        "Identity / uniqueness checks failed on the Validate sample "
                        f"— impacts {len(absorbed)} gate check(s)"
                    ),
                    business_impact=(
                        "Append or upsert may duplicate or reject rows. Identity must "
                        "be fixed before Execute claims deterministic loads."
                    ),
                    affected_columns=cols,
                    affected_rows_sample=sample_n,
                    estimated_total_rows=est_n,
                    risk_level="high",
                    recommended_fix=(
                        "Open Sync / identity settings → choose a unique PK or "
                        "composite key → prefer overwrite/upsert over blind append."
                    ),
                    alternative_fixes=[
                        "Dedupe source before transfer",
                        "Switch sync mode to overwrite or upsert",
                        "Pick a composite unique key from Validate suggestions",
                    ],
                    recovery_strategy=(
                        "Fix identity, re-Validate. Already-written duplicates need "
                        "manual dest cleanup — transfer undo is not productized."
                    ),
                    expected_runtime_impact="Re-Validate sample; full table rewrite if sync mode changes",
                    quarantine_policy="n/a — identity must be fixed, not quarantined away",
                    rollback_policy="DOCUMENT_ONLY",
                    documentation="docs/operate/runbooks.md",
                    impacted_gates=absorbed,
                    absorbed_blocker_ids=absorbed,
                    severity="block",
                )
            )

    # g9_sync_contract blockers are an *incomplete contract* — missing identity
    # key / cursor — never a duplicate finding. Until now they produced no root
    # at all: earlier code minted a phantom "Duplicate identity keys" root that
    # hid the real message (QA T11/T08); removing that left a bare blocker with
    # no remediation. Give the operator the contract root with the actual fix.
    def _g9_contract_blocker(blocker: dict) -> bool:
        if str(blocker.get("id") or "") != "g9_sync_contract":
            return False
        if re.search(
            r"missing (?:primary key|cursor)|sync mode contract incomplete",
            str(blocker.get("message") or ""),
            re.I,
        ):
            return True
        # A cursor that cannot capture updates is the same incomplete contract.
        # Matching only "missing cursor" left that block with no root (the
        # operator saw the gate and no fix).
        details = blocker.get("details") if isinstance(blocker.get("details"), dict) else {}
        return any(
            isinstance(verdict, dict) and verdict.get("status") == "block"
            for verdict in details.get("cursor_semantics") or []
        )

    contract_blockers = [
        b
        for b in [*blockers, *[g for g in gates if g.get("status") == "block"]]
        if _g9_contract_blocker(b)
    ]
    if contract_blockers:
        absorbed = sorted(
            {str(b.get("id")) for b in contract_blockers if b.get("id")}
        )
        # The gate names *which* part of the contract failed (a missing key, an
        # unknown cursor, a cursor whose meaning cannot capture updates). The
        # generic "needs an identity key" prose sent operators who had set both
        # to the wrong control.
        contract_issues: list[str] = []
        contract_fixes: list[str] = []
        for b in contract_blockers:
            details = b.get("details") or {}
            for issue in details.get("issues") or []:
                if str(issue) and str(issue) not in contract_issues:
                    contract_issues.append(str(issue))
            for verdict in details.get("cursor_semantics") or []:
                verdict = verdict if isinstance(verdict, dict) else {}
                action = str(verdict.get("primary_action") or "").strip()
                if verdict.get("status") == "block" and action and action not in contract_fixes:
                    contract_fixes.append(action)
        contract_summary = (
            "; ".join(contract_issues[:3]) + " — the run refused before any rows moved."
            if contract_issues
            else (
                "The selected sync mode needs an identity key and/or a "
                "cursor column that was not provided — the run refused "
                "before any rows moved."
            )
        )
        # The issue text is part of the id. Empty columns made every g9
        # failure share rc-sync-contract-incomplete-c29ba4643b58, including
        # "CDC is not supported on sqlite" (QA RT5-11 / TC41).
        roots.append(
            MigrationRootCause(
                root_id=_root_id(
                    "sync_contract_incomplete", contract_issues[:3], absorbed
                ),
                kind="sync_contract_incomplete",
                title="Sync contract incomplete",
                summary=contract_summary,
                business_impact=(
                    "Incremental/upsert routes cannot checkpoint or dedupe "
                    "without the key the contract requires."
                ),
                affected_columns=[],
                affected_rows_sample=sample_n,
                estimated_total_rows=est_n,
                risk_level="medium",
                recommended_fix=(
                    contract_fixes[0]
                    if contract_fixes
                    else (
                        contract_issues[0]
                        if contract_issues
                        else "Open Sync → identity settings → choose the primary key "
                        "(and cursor column for incremental), then re-Validate."
                    )
                ),
                alternative_fixes=[
                    *contract_fixes[1:3],
                    "Switch to full_refresh_append/overwrite — no key required",
                    "Re-run with the same upsert key contract as the prior run",
                ],
                recovery_strategy="Set the key/cursor and re-Validate; nothing was written.",
                expected_runtime_impact="Re-Validate only — no destination rewrite",
                quarantine_policy="n/a — no rows moved",
                rollback_policy="DOCUMENT_ONLY",
                documentation="docs/operate/runbooks.md",
                impacted_gates=absorbed,
                absorbed_blocker_ids=absorbed,
                severity="block",
            )
        )

    return roots


def apply_root_causes_to_preflight(preflight: dict[str, Any]) -> dict[str, Any]:
    """Attach root_causes and replace operator blockers with collapsed roots.

    Gate results stay intact for audit. Absorbed gate blockers are removed from
    ``blockers`` so the UI never lists the same TEXT→INTEGER failure N times.
    Non-absorbed blockers (privilege, connection, etc.) remain.

    Also rewrites ``proof_bundle.transfer_decision.blockers`` so proof copy
    matches the collapsed operator list (GA hardening).
    """
    roots = build_root_causes(preflight)
    preflight = {**preflight, "root_causes": [r.to_dict() for r in roots]}
    if not roots:
        return preflight

    absorbed: set[str] = set()
    for r in roots:
        absorbed.update(r.absorbed_blocker_ids)

    root_msg_blobs = " ".join(
        f"{r.title} {r.summary} {r.business_impact}".lower() for r in roots
    )
    remaining = []
    for b in preflight.get("blockers") or []:
        if not b:
            continue
        bid = str(b.get("id") or "")
        if bid in absorbed:
            continue
        if (b.get("details") or {}).get("root_cause"):
            continue
        # proof_N echoes transfer_decision.blockers that often duplicate the
        # collapsed sample_transform / fidelity root — drop the twin.
        # Never substring-match short column names (e.g. "id") into unrelated
        # proof prose — that falsely drops real proof blockers.
        if bid.startswith("proof_"):
            msg = str(b.get("message") or "").lower()
            if (
                "sample transform" in msg
                or "fail write-path" in msg
                or "dry-run failed" in msg
                or "transform / cast" in msg
                or (msg and msg[:80] in root_msg_blobs)
            ):
                continue
        remaining.append(b)
    # Roots first — operator sees cause before residual issues. An endpoint
    # that could not be reached or read is the cause of everything after it,
    # so it leads even the roots (D191).
    endpoint = [b for b in remaining if str(b.get("id") or "") in ENDPOINT_GATE_IDS]
    remaining = [b for b in remaining if b not in endpoint]
    collapsed = endpoint + [r.as_operator_blocker() for r in roots] + remaining
    preflight["blockers"] = collapsed

    # The verdict was stamped before roots were injected. A severity=block
    # blocker must never coexist with decision=approve / passed=true — that
    # produced the internally contradictory "No blocking issues detected"
    # next to a block-severity rc-* (QA T04/T12).
    block_roots = [r for r in roots if (r.severity or "").lower() == "block"]
    has_blocking = bool(block_roots) or any(
        str(b.get("severity") or "").lower() == "block" for b in remaining
    )
    if has_blocking:
        preflight["passed"] = False

    pb = preflight.get("proof_bundle")
    if isinstance(pb, dict):
        td = pb.get("transfer_decision")
        if isinstance(td, dict):
            td = {
                **td,
                "blockers": [
                    str(b.get("message") or b.get("id") or "")
                    for b in collapsed
                    if b
                ],
                "root_causes": [r.to_dict() for r in roots],
            }
            if has_blocking:
                # Name the element, not just the title — a bare "Sync contract
                # incomplete" reason told the operator nothing was missing
                # (QA X-29). The summary carries the named issue and fix.
                titles = [
                    f"{r.title}: {r.summary}"
                    if str(r.summary or "").strip()
                    else str(r.title or "")
                    for r in block_roots
                ] or [
                    str(b.get("title") or b.get("message") or b.get("id") or "blocking issue")
                    for b in collapsed[:3]
                ]
                td["decision"] = "block"
                td["reason"] = "Blocking issues detected: " + "; ".join(titles[:3])
            preflight["proof_bundle"] = {**pb, "transfer_decision": td}

    return preflight
