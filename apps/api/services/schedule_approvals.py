"""The approval inbox — a refused unattended run becomes a decision, not a dead end.

Before this, a schedule that hit a deterministic refusal recorded one more failed
run and waited for its next cadence beat to fail identically. Nothing named what
a human had to do, and nothing stopped the repetition.

An **approval request** is durable state on the schedule holding exactly one
finding: its refusal code, what was found, the corrective action, and the binding
(mapping + source shape + policies) the decision applies to. While a request is
open the cadence is suppressed (see ``schedule_store.has_open_approval``).

Resolving it is two distinct decisions, deliberately:

* **Approve once** — resume *this* plan and re-arm the cadence, minting no
  standing authority.
* **Approve and authorize** — additionally mint a scoped, expiring, hash-bound
  standing authorization so later runs of the same plan proceed unattended.

Both re-bind to the binding the request *displayed*. If the source moves between
inbox and decision the hashes no longer match, and the next run opens a fresh
request rather than running on a signature for a plan nobody looked at.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
from datetime import datetime, timezone
from typing import Any

from services import schedule_clock
from services.workspace_filter import WorkspaceFilter
from services.ops_events import emit_event
from services.schedule_store import (
    PipelineSchedule,
    get_schedule,
    update_schedule,
)
from services.standing_authorization import (
    CODE_BINDING_CHANGED,
    DEFAULT_GRANT_DAYS,
    AuthorizationDecision,
    AuthorizationRefused,
    StandingAuthorization,
    binding_differences,
    binding_from_schedule,
    grant_authorization,
    rebind_authorization,
    record_use,
    revoke_authorization,
)

#: How long an approve-once signature stays usable before it lapses. A decision
#: made today must not silently authorize a run a week later.
APPROVE_ONCE_DAYS = 1

STATUS_OPEN = "open"
STATUS_APPROVED = "approved"
STATUS_REJECTED = "rejected"

KIND_AUTHORIZATION = "authorization"
KIND_SOURCE_DRIFT = "source_drift"
KIND_RUN_REFUSED = "run_refused"

#: Marks the run entry / schedule status of a run parked on a human decision.
NEEDS_APPROVAL_STATUS = "needs_approval"


class ApprovalRequired(ValueError):
    """A refusal that a human can decide on, carrying what they need to decide.

    Subclasses ``ValueError`` deliberately: every caller that already treats a
    pre-run refusal as a failed run keeps working unchanged, while callers that
    know about the inbox can read the structured finding off the exception.
    """

    def __init__(
        self,
        message: str,
        *,
        kind: str = KIND_RUN_REFUSED,
        code: str = "",
        corrective_action: str = "",
        scopes: tuple[str, ...] | list[str] = (),
        evidence: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.kind = kind
        self.code = code or "RUN_REFUSED"
        self.corrective_action = corrective_action
        self.scopes = tuple(scopes or ())
        self.evidence = dict(evidence or {})


_logger = logging.getLogger(__name__)


def _approval_event(event: str, outcome: str, schedule_id: str, request: dict[str, Any], **fields: Any) -> None:
    """Approval lifecycle event: ids and the finding code — never finding text,
    the operator's reason, or the actor's identity (the audit log owns those)."""
    emit_event(
        _logger, event, outcome=outcome, level=logging.INFO,
        schedule_id=schedule_id,
        approval_id=str(request.get("id") or "") or None,
        code=str(request.get("code") or "") or None,
        job_id=str(request.get("job_id") or "") or None,
        **fields,
    )


def _now() -> str:
    return schedule_clock.utc_now().isoformat()


def _fingerprint(payload: dict[str, Any]) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


def build_approval_request(
    *,
    kind: str,
    code: str,
    finding: str,
    corrective_action: str,
    binding: dict[str, Any],
    requested_scopes: list[str] | tuple[str, ...] = (),
    binding_approved: dict[str, Any] | None = None,
    differences: list[dict[str, str]] | tuple[dict[str, str], ...] = (),
    job_id: str = "",
    run_attempt: int = 0,
    evidence: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Describe one finding for a human, with everything needed to decide.

    The identity is a fingerprint of the finding *and* the binding it was raised
    against, so the same refusal on the same plan reopens the same request
    (counted) rather than growing a queue of duplicates — while the same refusal
    on a changed plan is correctly a new decision.
    """
    scopes = sorted({str(s) for s in (requested_scopes or ()) if str(s)})
    identity = {
        "code": str(code or ""),
        "finding": str(finding or ""),
        "binding_hash": str((binding or {}).get("binding_hash") or ""),
    }
    stamp = _now()
    return {
        "id": _fingerprint(identity),
        "status": STATUS_OPEN,
        "kind": str(kind or KIND_RUN_REFUSED),
        "code": str(code or ""),
        "finding": str(finding or "").strip(),
        "corrective_action": str(corrective_action or "").strip(),
        "binding": dict(binding or {}),
        "binding_approved": dict(binding_approved or {}),
        "differences": [dict(d) for d in (differences or ())],
        "requested_scopes": scopes,
        # Whether an operator signature is even the right instrument. False means
        # the finding names a configuration change (remap, widen the type, set a
        # primary key); the inbox offers "re-arm once I have fixed it", never a
        # signature that the next beat would refuse again.
        "approvable": bool(scopes),
        "job_id": str(job_id or ""),
        "run_attempt": int(run_attempt or 0),
        "evidence": dict(evidence or {}),
        "occurrences": 1,
        "created_at": stamp,
        "last_seen_at": stamp,
        "resolved_at": "",
        "resolved_by": "",
        "resolved_reason": "",
    }


def approval_patch(sched: Any, request: dict[str, Any]) -> dict[str, Any]:
    """The schedule fields that park ``sched`` on ``request`` (no store write).

    Idempotent by request id: an identical finding on an identical plan is
    counted, not duplicated. Any parked retry is released, because a retry cannot
    change a deterministic answer and would otherwise race the decision.

    A run's finalizer stores these in the write that releases the run's claim
    (``schedule_store.RunOutcome``), so a finished run is never visible without
    the finding it parked on.
    """
    existing = sched.approval_request if isinstance(sched.approval_request, dict) else {}
    payload = dict(request)
    if (
        existing
        and str(existing.get("id") or "") == str(payload.get("id") or "")
        and str(existing.get("status") or STATUS_OPEN) == STATUS_OPEN
    ):
        payload = {
            **existing,
            "occurrences": int(existing.get("occurrences") or 1) + 1,
            "last_seen_at": _now(),
            "job_id": payload.get("job_id") or existing.get("job_id") or "",
            "run_attempt": payload.get("run_attempt") or existing.get("run_attempt") or 0,
        }
    return {
        "approval_request": payload,
        "last_status": NEEDS_APPROVAL_STATUS,
        "retry_at": None,
        "retry_attempt": 0,
    }


def approval_requested_event(schedule_id: str, request: dict[str, Any]) -> None:
    """``approval.requested`` for a finding that was just stored on a schedule."""
    _approval_event(
        "approval.requested", "held", schedule_id, request,
        occurrences=int(request.get("occurrences") or 1),
    )


def open_approval_request(
    schedule_id: str,
    request: dict[str, Any],
) -> PipelineSchedule | None:
    """Park the schedule on a human decision (see :func:`approval_patch`)."""
    sched = get_schedule(schedule_id)
    if not sched:
        return None
    patch = approval_patch(sched, request)
    updated = update_schedule(schedule_id, patch)
    if updated is not None:
        approval_requested_event(schedule_id, patch["approval_request"])
    return updated


def approval_from_decision(
    decision: AuthorizationDecision,
    *,
    binding_now: dict[str, Any],
    finding: str,
    corrective_action: str = "",
    requested_scopes: list[str] | tuple[str, ...] = (),
    kind: str = KIND_AUTHORIZATION,
    job_id: str = "",
    run_attempt: int = 0,
    evidence: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Turn "no authority for this" into a decision a human can actually make."""
    return build_approval_request(
        kind=kind,
        code=decision.code,
        finding=finding,
        corrective_action=corrective_action or decision.corrective_action,
        binding=binding_now,
        binding_approved={d["field"]: d["approved"] for d in decision.differences},
        differences=decision.differences,
        requested_scopes=requested_scopes,
        job_id=job_id,
        run_attempt=run_attempt,
        evidence={**(evidence or {}), "authorization_reason": decision.reason},
    )


def _resolved(
    request: dict[str, Any],
    *,
    status: str,
    actor: str,
    reason: str,
) -> dict[str, Any]:
    return {
        **request,
        "status": status,
        "resolved_at": _now(),
        "resolved_by": str(actor or "").strip(),
        "resolved_reason": str(reason or "").strip(),
    }


def _acknowledged_drift_omissions(
    sched: PipelineSchedule,
    request: dict[str, Any],
    acknowledgments: dict[str, bool] | None,
    *,
    actor: str,
    reason: str,
) -> list[dict[str, Any]]:
    """Declared-omission mapping rows for an acknowledged unmapped-column finding.

    Only a source-drift finding that named its unmapped columns, approved with
    the schema-drift attestation. A column the plan already maps or omits is
    left alone; nothing is mapped, widened or added.
    """
    if str(request.get("kind") or "") != KIND_SOURCE_DRIFT:
        return []
    if not bool((acknowledgments or {}).get("schema_drift")):
        return []
    evidence = request.get("evidence") if isinstance(request.get("evidence"), dict) else {}
    named = [str(c).strip() for c in (evidence.get("unmapped_columns") or []) if str(c).strip()]
    covered = {
        str(m.get("source") or "").strip().lower()
        for m in (sched.mappings or [])
        if isinstance(m, dict)
    }
    at = schedule_clock.utc_now().isoformat()
    out: list[dict[str, Any]] = []
    for col in named:
        if col.lower() in covered:
            continue
        covered.add(col.lower())
        out.append({
            "source": col,
            "target": "",
            "intentional_omit": True,
            "omit_reason": "dropped_not_required",
            "omit_reason_text": f"Schema drift acknowledged: {reason}",
            "omit_approved_by": actor,
            "omit_approved_at": at,
        })
    return out


def approve_request(
    schedule_id: str,
    approval_id: str,
    *,
    actor: str,
    reason: str,
    acknowledgments: dict[str, bool] | None = None,
    scopes: list[str] | None = None,
    grant_standing: bool = False,
    expires_in_days: int | None = None,
    run_at: datetime | None = None,
) -> dict[str, Any]:
    """Approve an open finding; optionally mint the standing authorization.

    Raises ``LookupError`` when the request is not open, and
    ``AuthorizationRefused`` when a standing grant is asked for that the product
    will not delegate — in which case *nothing* is written, so a refused grant
    cannot leave a half-approved schedule behind.
    """
    sched = get_schedule(schedule_id)
    if not sched:
        raise LookupError("Schedule not found")
    request = sched.approval_request if isinstance(sched.approval_request, dict) else {}
    if not request or str(request.get("id") or "") != str(approval_id or ""):
        raise LookupError("No such approval request on this schedule")
    if str(request.get("status") or STATUS_OPEN) != STATUS_OPEN:
        raise LookupError("That approval request is already resolved")

    binding = dict(request.get("binding") or {})
    # The plan must still be the plan the request displayed. If the source moved
    # while the request sat in the inbox, the operator would be signing for
    # something they never saw, so this fails closed and the next beat raises a
    # fresh request against the new shape.
    live = binding_from_schedule(sched)
    drifted = binding_differences(binding, live)
    if drifted:
        raise AuthorizationRefused(
            f"{CODE_BINDING_CHANGED}: "
            + ", ".join(d["label"] for d in drifted)
            + " changed after this request was raised. Re-open the schedule and "
            "decide against what it looks like now."
        )

    # A drift acknowledgement on "N source column(s) are neither mapped nor
    # declared omitted" is the operator declaring them omitted (D119). It is
    # recorded on the plan, so the run and every later one (G13, the drift
    # guard) read a decision, and the signature binds the plan it approved.
    omissions = _acknowledged_drift_omissions(
        sched, request, acknowledgments, actor=actor, reason=reason
    )
    if omissions:
        import copy

        planned = copy.copy(sched)
        planned.mappings = list(sched.mappings or []) + omissions
        binding = binding_from_schedule(planned)

    grant: StandingAuthorization | None = None
    if grant_standing and not bool(request.get("approvable")):
        raise AuthorizationRefused(
            "This finding is resolved by changing the plan, not by delegating "
            "authority — an unattended run would be refused for it again. Fix "
            "what the corrective action names, then re-arm the schedule."
        )
    requested = list(scopes if scopes is not None else request.get("requested_scopes") or [])
    if grant_standing:
        grant = grant_authorization(
            actor=actor,
            reason=reason,
            scopes=requested,
            binding=binding,
            acknowledgments=acknowledgments,
            expires_in_days=int(expires_in_days or DEFAULT_GRANT_DAYS),
        )
    elif requested and bool(request.get("approvable")):
        # Approve once, through the same mechanism rather than a weaker parallel
        # one: a single-use, one-day grant carries this operator's signature into
        # exactly one unattended run and then stops applying.
        grant = grant_authorization(
            actor=actor,
            reason=reason,
            scopes=requested,
            binding=binding,
            acknowledgments=acknowledgments,
            expires_in_days=APPROVE_ONCE_DAYS,
            max_uses=1,
        )

    patch: dict[str, Any] = {
        "approval_request": _resolved(
            request, status=STATUS_APPROVED, actor=actor, reason=reason
        ),
        # Approving is an instruction to proceed, so the next beat is now rather
        # than a full cadence away — the operator is not asked to wait a day for
        # the decision they just made to take effect.
        "next_run_at": (run_at or schedule_clock.utc_now())
        .astimezone(timezone.utc)
        .isoformat(),
        # The run this starts is recorded as the approval's, not a cron window.
        "next_run_reason": "approval",
        "retry_at": None,
        "retry_attempt": 0,
        "last_status": "approved",
    }
    if omissions:
        patch["mappings"] = list(sched.mappings or []) + omissions
    if grant is not None:
        patch["standing_authorization"] = grant.to_dict()

    updated = update_schedule(schedule_id, patch)
    _audit(
        action="schedule.approval.approved",
        schedule_id=schedule_id,
        actor=actor,
        details={
            "approval_id": approval_id,
            "code": request.get("code"),
            "finding": request.get("finding"),
            "reason": reason,
            "standing_authorization": bool(grant_standing),
            "single_use": bool(grant is not None and grant.max_uses == 1),
            "authorization_id": grant.id if grant else "",
            "scopes": list(grant.scopes) if grant else [],
            "expires_at": grant.expires_at if grant else "",
            "binding_hash": binding.get("binding_hash", ""),
            "declared_omitted": [m["source"] for m in omissions],
        },
    )
    _approval_event(
        "approval.approved", "succeeded", schedule_id, request,
        standing_authorization=bool(grant_standing),
        single_use=bool(grant is not None and grant.max_uses == 1),
    )
    return {
        "schedule": updated,
        "approval": patch["approval_request"],
        "authorization": grant.to_dict() if grant else {},
    }


def reject_request(
    schedule_id: str,
    approval_id: str,
    *,
    actor: str,
    reason: str,
    disable: bool = True,
) -> dict[str, Any]:
    """Reject a finding. The schedule is paused by default rather than left to
    re-raise the same refusal on its next beat."""
    sched = get_schedule(schedule_id)
    if not sched:
        raise LookupError("Schedule not found")
    request = sched.approval_request if isinstance(sched.approval_request, dict) else {}
    if not request or str(request.get("id") or "") != str(approval_id or ""):
        raise LookupError("No such approval request on this schedule")
    if str(request.get("status") or STATUS_OPEN) != STATUS_OPEN:
        raise LookupError("That approval request is already resolved")

    patch: dict[str, Any] = {
        "approval_request": _resolved(
            request, status=STATUS_REJECTED, actor=actor, reason=reason
        ),
        "last_status": "rejected",
    }
    if disable:
        patch["enabled"] = False
    updated = update_schedule(schedule_id, patch)
    _audit(
        action="schedule.approval.rejected",
        schedule_id=schedule_id,
        actor=actor,
        details={
            "approval_id": approval_id,
            "code": request.get("code"),
            "reason": reason,
            "schedule_disabled": bool(disable),
        },
    )
    _approval_event(
        "approval.rejected", "succeeded", schedule_id, request,
        schedule_disabled=bool(disable),
    )
    return {"schedule": updated, "approval": patch["approval_request"]}


def close_request_record(
    request: dict[str, Any],
    *,
    actor: str,
    reason: str,
) -> dict[str, Any]:
    """Mark a finding approved without writing the schedule.

    Resume and a later successful run use this so they can keep the cadence
    ``next_run_at`` already stored. ``resolve_plan_change`` pulls that clock
    to now, which is the wrong catch-up for a pipeline that already has a slot.
    """
    return _resolved(request, status=STATUS_APPROVED, actor=actor, reason=reason)


def finding_closed_by_success(sched: Any) -> dict[str, Any] | None:
    """The fields that close ``sched``'s open finding after a completed run.

    A completed run makes the parked refusal stale. Leaving the finding open
    kept ``needs_approval`` after the operator had already proved the pipeline
    runs, so later beats never fired (QA R2-107). The cadence stays on the
    boundary ``mark_schedule_run`` computes.

    None when nothing is open. A run's finalizer stores them in the write that
    records the run, so a completed run is never visible still parked.
    """
    from services.schedule_store import has_open_approval

    if not has_open_approval(sched):
        return None
    request = sched.approval_request if isinstance(sched.approval_request, dict) else {}
    return {
        "approval_request": close_request_record(
            request,
            actor="system:run-succeeded",
            reason=(
                "A later run completed. The parked refusal no longer "
                "describes this pipeline, so the cadence is armed again."
            ),
        ),
    }


def is_system_actor(actor: str) -> bool:
    """A decision the scheduler took by itself (``system:…``), not a person's."""
    return str(actor or "").strip().lower().startswith("system:")


def resolve_plan_change(
    schedule_id: str,
    *,
    actor: str,
    reason: str,
) -> dict[str, Any] | None:
    """Close a non-approvable finding after the operator changed the plan.

    Source-schema Accept is the instrument for ``SOURCE_SCHEMA_DRIFT``: a
    signature would only refuse again, so the inbox must not leave the schedule
    parked after the baseline has been recorded.
    """
    sched = get_schedule(schedule_id)
    if not sched:
        return None
    request = sched.approval_request if isinstance(sched.approval_request, dict) else {}
    if not request or str(request.get("status") or STATUS_OPEN) != STATUS_OPEN:
        return None
    from services.schedule_mapping_contract import is_empty_mapping_finding
    from services.schedule_store import next_run_for

    now = schedule_clock.utc_now()
    rearm_reason = ""
    if is_empty_mapping_finding(str(request.get("code") or ""), str(request.get("finding") or "")):
        # Persisting the mapping contract arms the pipeline; it does not owe a
        # missed run. The first run is the next cadence slot, as on any enable
        # — "now" showed an unaligned next_run_at (QA SC8).
        next_due = next_run_for(sched, now)
    elif is_system_actor(actor):
        # Nobody asked for a run (D433): a release the scheduler decides by
        # itself keeps the cadence slot already stored — a window that passed
        # while parked fires once as a recorded catch-up, a future one waits.
        # "Now" started an unrequested run seconds after the release.
        next_due = str(sched.next_run_at or "") or next_run_for(sched, now)
    else:
        # The operator's drift/plan acceptance re-runs the refused beat
        # straight away, and the run records that it was this decision.
        next_due = now.isoformat()
        rearm_reason = "plan_change"
    patch = {
        "approval_request": _resolved(
            request, status=STATUS_APPROVED, actor=actor, reason=reason
        ),
        "next_run_at": next_due,
        "next_run_reason": rearm_reason,
        "retry_at": None,
        "retry_attempt": 0,
        "last_status": "approved",
    }
    updated = update_schedule(schedule_id, patch)
    _audit(
        action="schedule.approval.plan_changed",
        schedule_id=schedule_id,
        actor=actor,
        details={
            "approval_id": request.get("id"),
            "code": request.get("code"),
            "reason": reason,
        },
    )
    return {
        "schedule": updated,
        "approval": patch["approval_request"],
    }


def release_same_declaration_source_drift(workspace_id: str = "") -> int:
    """Unpark schedules whose only finding is a type-narrow of itself.

    ``joining_date: TIMESTAMP_NTZ → TIMESTAMP_NTZ (narrow_type)`` is dest-floor
    invent, not a plan change. Leaving it in the inbox after the kernel stopped
    classifying it would keep the hourly beat suppressed forever.
    """
    from services.schema_drift import is_same_declaration_narrow
    from services.schedule_store import has_open_approval, list_schedules

    released = 0
    for sched in list_schedules():
        if workspace_id and (sched.workspace_id or "") != workspace_id:
            continue
        if not has_open_approval(sched):
            continue
        request = sched.approval_request if isinstance(sched.approval_request, dict) else {}
        if str(request.get("code") or "") != "SOURCE_SCHEMA_DRIFT":
            continue
        evidence = request.get("evidence") if isinstance(request.get("evidence"), dict) else {}
        breaking = list(evidence.get("breaking") or [])
        if not is_same_declaration_narrow(breaking):
            continue
        resolve_plan_change(
            sched.id,
            actor="system:source-schema-kernel",
            reason=(
                "Released: the parked finding named a type-narrow of an unchanged "
                "declaration (same spelling both sides). That is dest-floor invent, "
                "not a source change."
            ),
        )
        released += 1
    return released


def is_decision_artifact_park_finding(finding: str) -> bool:
    """Parked copy that named a Decision Artifact refuse (or the old budget mask)."""
    text = (finding or "").strip().lower()
    if "decision artifact" in text and (
        "diverged from current map" in text
        or "dest schema drifted since validate" in text
        or "content_hash mismatch" in text
        or "content_hash does not match" in text
    ):
        return True
    return bool(re.search(r"retry budget exhausted after 0 attempt", text))


def dest_engine_from_schedule(sched: Any, dest_db: str = "") -> str:
    """Dest dialect the Validate stamp was hashed with (connector type)."""
    if dest_db:
        return str(dest_db).strip().lower()
    try:
        from services.connector_store import get_connector

        conn = get_connector(
            getattr(sched, "dest_connector_id", "") or "",
            workspace_id=getattr(sched, "workspace_id", None) or None,
        )
    except Exception:
        return ""
    if conn is None:
        return ""
    data = conn.to_dict() if hasattr(conn, "to_dict") else {}
    return str(data.get("type") or data.get("format") or "").strip().lower()


def create_new_stamp_matches_schedule(sched: Any, dest_db: str = "") -> bool:
    """True when the schedule's create-new Validate hash still matches Map."""
    from services.decision_kernel import build_artifact_from_mappings
    from services.decision_kernel.models import decision_stamps_match
    from services.schedule_mapping_contract import persisted_mapping_rows

    maps = persisted_mapping_rows(getattr(sched, "mappings", None))
    approved = str(getattr(sched, "approved_decision_artifact_hash", "") or "").strip()
    if not maps or len(approved) != 64:
        return False
    engine = dest_engine_from_schedule(sched, dest_db=dest_db)
    if not engine:
        return False
    from services.conversion_contract import bind_stream_maps

    # Each stream's own rows are part of the stamp, as at Execute (F1c).
    maps = bind_stream_maps(maps, list(getattr(sched, "stream_contracts", None) or []),
                            dest_db=engine)
    mode = str(getattr(sched, "sync_mode", "") or "").strip() or "full_refresh_overwrite"
    source_engine = ""
    source_connector_id = str(getattr(sched, "source_connector_id", "") or "").strip().lower()
    try:
        from services.connector_store import get_connector

        src = get_connector(
            getattr(sched, "source_connector_id", "") or "",
            workspace_id=getattr(sched, "workspace_id", None) or None,
        )
        if src is not None:
            data = src.to_dict() if hasattr(src, "to_dict") else {}
            source_engine = str(data.get("type") or data.get("format") or "").strip().lower()
    except Exception:
        source_engine = ""
    source_fp = str(getattr(sched, "source_schema_fingerprint", "") or "").strip()
    source_dbs = [source_engine]
    if source_connector_id and source_connector_id not in source_dbs:
        source_dbs.append(source_connector_id)
    if "" not in source_dbs:
        source_dbs.append("")
    from contextlib import nullcontext

    from services.decision_kernel.legacy_rules import legacy_plan_rules
    from services.stamp_key_records import lookup, record_schedule

    # A stored schedule read before any edit by this release: its rows are
    # the rows saved with its stamp (a no-op once it has a record).
    record_schedule(sched, trusted_rows=True)
    try:
        recorded = lookup(
            workspace_id=str(getattr(sched, "workspace_id", "") or ""),
            schedule_id=str(getattr(sched, "id", "") or ""), stamp=approved,
        )
    except Exception:  # noqa: BLE001 - no record: a keyed Map re-validates
        recorded = None
    # Review Q1: a stamp minted under the previous release's type rules.
    for legacy in (False, True):
        with legacy_plan_rules() if legacy else nullcontext():
            for src_db in source_dbs:
                art = build_artifact_from_mappings(
                    maps,
                    dest_db=engine,
                    source_db=src_db,
                    source_fingerprint=source_fp,
                    dest_fingerprint="",
                    sync_mode=mode,
                    route_id=f"validate:{engine or 'unknown'}",
                    tenant_id="anonymous",
                    artifact_id="da_inline",
                    created_at="1970-01-01T00:00:00+00:00",
                )
                if decision_stamps_match(approved, art, previous_formats_only=legacy,
                                         recorded_keys=recorded, require_record=True):
                    return True
    return False


def release_create_new_dest_exists_false_refuse(
    workspace_id: str = "",
    *,
    dest_db: str = "",
) -> int:
    """Unpark schedules whose only finding was dest-exists after create-new Validate.

    The first write created the table; later beats re-preflighted dest-exists and
    refused "DDL identity diverged from current Map". That is not a plan change
    when the operator Map hash still matches. A real Map edit stays parked.
    """
    from services.schedule_store import has_open_approval, list_schedules

    released = 0
    for sched in list_schedules():
        if workspace_id and (sched.workspace_id or "") != workspace_id:
            continue
        if not has_open_approval(sched):
            continue
        request = sched.approval_request if isinstance(sched.approval_request, dict) else {}
        code = str(request.get("code") or "").upper()
        if code not in {"RUN_REFUSED", ""}:
            continue
        finding = str(request.get("finding") or request.get("corrective_action") or "")
        if not is_decision_artifact_park_finding(finding):
            continue
        if not create_new_stamp_matches_schedule(sched, dest_db=dest_db):
            continue
        resolve_plan_change(
            sched.id,
            actor="system:decision-artifact-kernel",
            reason=(
                "Released: create-new Validate stamp still matches Map after dest "
                "exists. Dest appearing after the first write is not a plan change."
            ),
        )
        released += 1
    return released


def close_dest_exists_park_after_success(schedule_id: str) -> None:
    """Close a stale DA dest-exists park after a write succeeded."""
    from services.schedule_store import has_open_approval

    sched = get_schedule(schedule_id)
    if not sched or not has_open_approval(sched):
        return
    request = sched.approval_request if isinstance(sched.approval_request, dict) else {}
    finding = str(request.get("finding") or "")
    if not is_decision_artifact_park_finding(finding):
        return
    resolve_plan_change(
        schedule_id,
        actor="system:decision-artifact-kernel",
        reason=(
            "Scheduled write succeeded — create-new Validate stamp held after "
            "dest exists. Cadence is re-armed."
        ),
    )


def record_authorization_use(
    schedule_id: str,
    *,
    rebind: bool = False,
) -> dict[str, Any]:
    """Record that delegated authority was exercised on an unattended run.

    Counting uses is what makes a single-use approval single-use and what lets an
    auditor see how often a standing grant actually spoke. ``rebind`` additionally
    carries the grant across a source-shape advance it authorized — refused, and
    left untouched, if anything else in the plan moved.

    Best-effort by design: a run that has already been authorized is not failed
    because the bookkeeping write lost a race.
    """
    sched = get_schedule(schedule_id)
    if not sched:
        return {}
    grant = StandingAuthorization.from_dict(sched.standing_authorization)
    if grant is None:
        return {}
    updated = record_use(grant)
    if rebind:
        try:
            updated = rebind_authorization(updated, binding_now=binding_from_schedule(sched))
        except AuthorizationRefused:
            # Not our call to widen: leave the grant bound where the human left it.
            pass
    payload = updated.to_dict()
    update_schedule(schedule_id, {"standing_authorization": payload})
    return payload


def set_standing_authorization(
    schedule_id: str,
    *,
    actor: str,
    reason: str,
    scopes: list[str],
    acknowledgments: dict[str, bool] | None = None,
    expires_in_days: int = 30,
) -> dict[str, Any]:
    """Grant delegated authority for a schedule's *current* plan.

    Bound to the live mapping and source shape, so a grant can never be created
    for a plan the granter did not have in front of them.
    """
    sched = get_schedule(schedule_id)
    if not sched:
        raise LookupError("Schedule not found")
    grant = grant_authorization(
        actor=actor,
        reason=reason,
        scopes=scopes,
        binding=binding_from_schedule(sched),
        acknowledgments=acknowledgments,
        expires_in_days=expires_in_days,
    )
    updated = update_schedule(schedule_id, {"standing_authorization": grant.to_dict()})
    _audit(
        action="schedule.authorization.granted",
        schedule_id=schedule_id,
        actor=actor,
        details={
            "authorization_id": grant.id,
            "scopes": list(grant.scopes),
            "expires_at": grant.expires_at,
            "reason": reason,
            "binding_hash": grant.binding.get("binding_hash", ""),
        },
    )
    return {"schedule": updated, "authorization": grant.to_dict()}


def revoke_standing_authorization(
    schedule_id: str,
    *,
    actor: str,
    reason: str = "",
) -> dict[str, Any]:
    """Revoke delegated authority. The record is kept, permanently unusable."""
    sched = get_schedule(schedule_id)
    if not sched:
        raise LookupError("Schedule not found")
    grant = StandingAuthorization.from_dict(sched.standing_authorization)
    if grant is None:
        raise LookupError("This schedule has no standing authorization")
    revoked = revoke_authorization(grant, actor=actor, reason=reason)
    updated = update_schedule(schedule_id, {"standing_authorization": revoked.to_dict()})
    _audit(
        action="schedule.authorization.revoked",
        schedule_id=schedule_id,
        actor=actor,
        details={"authorization_id": revoked.id, "reason": reason},
    )
    return {"schedule": updated, "authorization": revoked.to_dict()}


def _derive_parked_corrective(request: dict[str, Any]) -> str:
    """The corrective a parked finding implies, for records stored without one."""
    from services.schedule_mapping_contract import (
        EMPTY_MAPPING_CORRECTIVE,
        is_empty_mapping_finding,
    )

    code = str(request.get("code") or "")
    finding = str(request.get("finding") or "")
    if is_empty_mapping_finding(code, finding):
        return EMPTY_MAPPING_CORRECTIVE
    return (
        "Open Validate for this schedule's route and resolve the blocking "
        "check, then run the schedule again."
    )


class _ConnectorLabels:
    """``{id, name, type, deleted}`` per connector, read once per inbox."""

    def __init__(self) -> None:
        self._seen: dict[tuple[str, str], dict[str, Any]] = {}

    def label(self, connector_id: str, workspace_id: str = "") -> dict[str, Any]:
        cid = str(connector_id or "").strip()
        key = (cid, str(workspace_id or ""))
        if key not in self._seen:
            self._seen[key] = self._read(cid, key[1])
        return dict(self._seen[key])

    @staticmethod
    def _read(cid: str, workspace_id: str) -> dict[str, Any]:
        out: dict[str, Any] = {"id": cid, "name": "", "type": "", "deleted": False}
        if not cid:
            return out
        try:
            from services.connector_store import get_connector

            conn = get_connector(cid, workspace_id=workspace_id or None)
        except Exception:  # noqa: BLE001 - an unreadable store is not a deleted connector
            _logger.debug("inbox connector label unavailable for %s", cid, exc_info=True)
            out["unavailable"] = True
            return out
        if conn is None:
            from services.connector_delete_guard import platform_connector

            try:
                legacy = platform_connector(cid)
            except Exception:  # noqa: BLE001 - unreadable is not deleted
                _logger.debug("inbox platform connector unavailable for %s", cid, exc_info=True)
                out["unavailable"] = True
                return out
            from services.connector_delete_guard import connector_unavailable_to

            if legacy is None or connector_unavailable_to(str(legacy.get("workspace_id") or ""), workspace_id):
                out["deleted"] = True
            else:
                out.update(name=str(legacy.get("name") or ""), type=str(legacy.get("type") or ""))
            return out
        out.update(name=str(conn.name or ""), type=str(conn.type or ""))
        return out


def _route_end_label(connector: dict[str, Any], table: str) -> str:
    """The route end in words, "QAR72-MY · r72_up_src2": current name and table (D435)."""
    if connector.get("deleted"):
        name = "Connection deleted"
    elif connector.get("unavailable"):
        # The connector store could not be read: the name is unknown, not empty.
        name = "Connection name unavailable"
    else:
        name = str(connector.get("name") or "").strip() or "Unnamed connection"
    return " · ".join(part for part in (name, str(table or "").strip()) if part)


def open_approvals(
    workspace_id: str = "", *, workspace_filter: WorkspaceFilter | None = None
) -> list[dict[str, Any]]:
    """The inbox: every schedule currently parked on a decision.

    ``workspace_filter`` is the caller's tenant scope; ``workspace_id`` is the
    older exact-workspace filter for internal callers."""
    from services.schedule_mapping_contract import (
        is_empty_mapping_finding,
        persisted_mapping_rows,
    )
    from services.schedule_store import has_open_approval, list_schedules

    out: list[dict[str, Any]] = []
    connectors = _ConnectorLabels()
    for sched in list_schedules(workspace_filter):
        if not has_open_approval(sched):
            continue
        if workspace_id and (sched.workspace_id or "") != workspace_id:
            continue
        request = dict(sched.approval_request or {})
        # Stale EMPTY_MAPPING after Studio persisted a contract — hide it even
        # if resolve_plan_change has not run yet. A signature still cannot
        # invent names; the plan already changed.
        if persisted_mapping_rows(sched.mappings) and is_empty_mapping_finding(
            str(request.get("code") or ""),
            str(request.get("finding") or ""),
        ):
            continue
        # Records parked before a corrective existed, or by a path that never
        # wrote one, read back as an empty action. Re-derive it from the stored
        # finding so the inbox always names the fix.
        if not str(request.get("corrective_action") or "").strip():
            request["corrective_action"] = _derive_parked_corrective(request)
        from services.finding_remedy import finding_remedy

        source = connectors.label(sched.source_connector_id, sched.workspace_id)
        destination = connectors.label(sched.dest_connector_id, sched.workspace_id)
        deleted = [side for side, c in (("source", source), ("destination", destination)) if c["deleted"]]
        remedy = finding_remedy(request)
        if remedy:
            # Records parked before D435 still carry "Open Validate…" for a
            # DNS or sign-in failure: the fix shown is the one that fits.
            request["corrective_action"] = remedy["corrective_action"]
        if deleted:
            # D435 AC-3: no finding outranks a connection that no longer
            # exists. The finding keeps its own corrective; the remedy (what
            # the inbox shows first) says the connection is gone.
            from services.connector_delete_guard import connection_deleted_reason

            remedy = {"target": "connection_deleted", "code": "", "sides": ",".join(deleted),
                      "corrective_action": connection_deleted_reason(deleted)}
        source_line = _route_end_label(source, sched.source_table)
        destination_line = _route_end_label(destination, sched.dest_table)
        out.append({
            "schedule_id": sched.id,
            "schedule_name": sched.name,
            "workspace_id": sched.workspace_id or "",
            # Kept for API clients: the raw "<connector id>:<table>" route.
            "source": f"{sched.source_connector_id}:{sched.source_table}",
            "destination": f"{sched.dest_connector_id}:{sched.dest_table}",
            # D435 (round 78): the route lines in names, never connector ids.
            "source_label": source_line,
            "destination_label": destination_line,
            "route": f"{source_line} → {destination_line}",
            # D435: the route in names an operator recognises.
            "source_connector": source,
            "source_table": sched.source_table,
            "destination_connector": destination,
            "dest_table": sched.dest_table,
            "remedy": remedy,
            "sync_mode": sched.sync_mode,
            "enabled": bool(sched.enabled),
            "approval": request,
        })
    out.sort(key=lambda r: str(r["approval"].get("created_at") or ""), reverse=True)
    return out


def _audit(
    *,
    action: str,
    schedule_id: str,
    actor: str,
    details: dict[str, Any],
) -> None:
    from services.audit_coverage import record_security_event
    from services.logging_config import log_context

    schedule = get_schedule(schedule_id)
    kwargs = {
        "outcome": "succeeded",
        "actor": str(actor or "").strip() or "system",
        "resource": f"schedule:{schedule_id}",
        "status": 200,
        "details": details,
    }
    with log_context(workspace_id=getattr(schedule, "workspace_id", "") or ""):
        if action == "schedule.approval.approved":
            record_security_event("schedule.approval.approved", **kwargs)
        elif action == "schedule.approval.rejected":
            record_security_event("schedule.approval.rejected", **kwargs)
        elif action == "schedule.approval.plan_changed":
            record_security_event("schedule.approval.plan_changed", **kwargs)
        elif action == "schedule.authorization.granted":
            record_security_event("schedule.authorization.granted", **kwargs)
        elif action == "schedule.authorization.revoked":
            record_security_event("schedule.authorization.revoked", **kwargs)


__all__ = [
    "APPROVE_ONCE_DAYS",
    "ApprovalRequired",
    "AuthorizationRefused",
    "KIND_AUTHORIZATION",
    "KIND_RUN_REFUSED",
    "KIND_SOURCE_DRIFT",
    "NEEDS_APPROVAL_STATUS",
    "STATUS_APPROVED",
    "STATUS_OPEN",
    "STATUS_REJECTED",
    "approval_from_decision",
    "approve_request",
    "build_approval_request",
    "open_approval_request",
    "open_approvals",
    "record_authorization_use",
    "reject_request",
    "release_same_declaration_source_drift",
    "resolve_plan_change",
    "revoke_standing_authorization",
    "set_standing_authorization",
]
