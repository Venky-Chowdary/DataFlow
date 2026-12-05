"""
Datawrap — Copilot API Router

Customer-facing chat + separate training agent endpoints.
"""

import asyncio
import logging

from typing import Any, Optional

from fastapi import APIRouter, BackgroundTasks, HTTPException, Request
from starlette.concurrency import run_in_threadpool
from pydantic import BaseModel, Field

from services.api_errors import ApiError
from services.rbac import require_admin_connector_access, require_admin_for_endpoints
from src.services import auth_service
from services.safe_errors import safe_http_exception

_logger = logging.getLogger(__name__)
router = APIRouter(prefix="/copilot", tags=["AI Copilot"])


def _confirm_failure(action: str, exc: BaseException) -> str:
    """Plain Confirm failure text; the driver/host detail goes to the log only.

    A connector-store failure carries its own credential-masked, operator-facing
    reason, so it is named instead of pointing at the API log (D292).
    """
    _logger.exception("Pilot confirm failed to %s: %s", action, exc)
    from services.connector_store import ConnectorStoreError

    if isinstance(exc, ConnectorStoreError):
        return (
            f"Failed to {action}. Nothing was changed and the approval was released, "
            f"so you can press Confirm again. Reason: {exc}"
        )
    return (
        f"Failed to {action}. Nothing was changed and the approval was released, "
        "so you can press Confirm again. The cause is in the API log."
    )



def _saved_connector_endpoint(conn: Any, table: str = "") -> Any:
    """The destination a saved connector names, keyed exactly as a job keys it.

    D204 — the rebaseline Confirm rebuilt the endpoint from the connector's
    fields but dropped its id, so the continuity key fell back to ``host:port``
    while every job started from that connector keys on ``id:<connector_id>``.
    The rebaseline then landed under a key no append ever reads ("previous":
    null) and the route stayed stuck on the old baseline.
    """
    from ..transfer.adapters import resolve_endpoint
    from ..transfer.models import EndpointConfig

    # The connector id is the whole identity; resolve_endpoint expands it the
    # way a job's own destination is expanded (adapters._lookup_saved_connector
    # owns the field list).
    return resolve_endpoint(
        EndpointConfig(
            kind="database",
            connector_id=str(getattr(conn, "id", "") or ""),
            table=str(table or "").strip(),
        )
    )

def _caller(request: Request) -> tuple[str, str]:
    """Return ``(role, actor)`` for the authenticated caller.

    The role is empty when authentication is not enforced: an open
    single-operator deployment has no identity to gate on, and Pilot has to keep
    working there. The actor comes from the session rather than the request body
    — an audit trail the client names itself is not an audit trail.

    The role is the one the request gate itself resolved for the addressed
    workspace, so a workspace editor asking Pilot to do an editor's work is not
    refused by a platform label that says only ``member``.
    """
    from services.effective_role import (
        resolve_effective_role,
        workspace_id_from_request_headers,
    )

    if not auth_service.auth_required():
        return "", ""
    user = getattr(request.state, "user", None) or {}
    role = resolve_effective_role(user, workspace_id_from_request_headers(request.headers))
    return role, str(user.get("email") or "")


class ChatMessage(BaseModel):
    role: str = Field(..., description="user or assistant")
    content: str = Field(..., description="Message text")


class CopilotChatRequest(BaseModel):
    message: str = Field(..., description="User message")
    history: list[ChatMessage] = Field(default_factory=list, description="Prior conversation")
    data_context: Optional[dict] = Field(None, description="Active upload/session data for analysis")
    model_config = {
        "json_schema_extra": {
            "example": {
                "message": "What's in my HR data?",
                "history": [],
                "data_context": {"name": "sample_hr.csv", "columns": ["employee_id", "email"], "row_count": 5},
            }
        }
    }


class CopilotChatResponse(BaseModel):
    answer: str
    intent: str
    confidence: float
    method: str
    reasoning: str = ""
    suggested_actions: list[dict] = []
    pending_actions: list[dict] = []
    needs_clarification: str = ""
    suggested_prompts: list[str] = []
    sources: list[dict] = []
    grounded: bool = False
    data_insight: Optional[dict] = None
    tools_used: list[dict] = []


class ToolRegistryResponse(BaseModel):
    tool_count: int
    generated_action_count: int
    total_routable_actions: int
    families: list[dict] = []
    tools: list[dict] = []


class ModelCapabilitiesResponse(BaseModel):
    active_provider: str
    active_model: str
    agent_mode: str
    pilot_engine: str = "local"
    pilot_engine_source: str = "default"
    pilot_engine_reason: str = ""
    configured_providers: list[str] = []
    fallback_order: list[str]
    providers: list[dict]
    settings_storage: dict = {}
    guarantees: list[str]


class TrainRequest(BaseModel):
    include_embedding_tune: bool = Field(False, description="Also fine-tune embedding model")
    force: bool = Field(False, description="Force full retrain")


class ConfirmActionRequest(BaseModel):
    ack_id: str = Field(..., description="Server-side approval id from pending_actions")
    actor: str = Field("", description="Who confirmed (user email / local id)")
    reason: str = Field("", description="Optional reason for audit trail")


class TrainResponse(BaseModel):
    run_id: str
    status: str
    metrics: dict = {}
    errors: list[str] = []


_MAX_MESSAGE_CHARS = 8000
_MAX_HISTORY_TURNS = 40
_MAX_HISTORY_CHARS = 8000


@router.post("/chat", response_model=CopilotChatResponse)
async def copilot_chat(request: CopilotChatRequest, http_request: Request):
    """
    Customer-facing AI Copilot chat.
    Uses trained knowledge from universal data + intent-aware responses.

    The caller's role is bound around the turn, so every tool the agent reaches
    — deterministic or LLM-chosen — is checked against the same permissions the
    equivalent REST route enforces.
    """
    try:
        from ..ai.copilot import get_copilot_agent
        from ..ai.copilot.pilot_agent import carries_evidence
        from ..ai.copilot.tool_permissions import bind_request_principal

        from services.workspace_access import tenant_scope

        agent = get_copilot_agent()
        message = (request.message or "")[:_MAX_MESSAGE_CHARS]
        # Only the recent turns steer follow-ups; an unbounded transcript would
        # make every turn slower and lets a client stuff the context window.
        history = [
            {"role": m.role if m.role in ("user", "assistant") else "user",
             "content": (m.content or "")[:_MAX_HISTORY_CHARS]}
            for m in request.history[-_MAX_HISTORY_TURNS:]
        ]
        role, _actor = _caller(http_request)
        from services.client_ip import client_ip_from_request
        from services.mcp_rate_limit import check_pilot_rate_limit

        limit = check_pilot_rate_limit(
            f"pilot:{_actor}" if _actor else f"pilot-ip:{client_ip_from_request(http_request) or 'unknown'}"
        )
        if not limit.get("allowed"):
            retry = max(1, int(float(limit.get("retry_after_sec") or 1)))
            raise HTTPException(
                status_code=429,
                detail=f"Too many Pilot messages in a short time. Try again in {retry} s.",
                headers={"Retry-After": str(retry)},
            )
        data_context = dict(request.data_context or {})
        # The workspace the turn works in is the actor's, never a bare header:
        # a workspace they do not belong to is a 403 (D162).
        ws = tenant_scope(http_request).header_workspace_id
        if ws:
            data_context["workspace_id"] = ws
        else:
            data_context.pop("workspace_id", None)
        def _turn():
            with bind_request_principal(http_request, role):
                return agent.chat(message, history, data_context=data_context or None)

        # A turn reads stores, connectors and maybe an LLM; on the event loop it
        # would stall every other request the API is serving.
        result = await run_in_threadpool(_turn)
        return CopilotChatResponse(
            answer=result.answer,
            intent=result.intent,
            confidence=result.confidence,
            method=result.method,
            reasoning=result.reasoning,
            suggested_actions=result.suggested_actions,
            pending_actions=getattr(result, "pending_actions", None) or [],
            needs_clarification=getattr(result, "needs_clarification", "") or "",
            suggested_prompts=result.suggested_prompts,
            sources=result.sources,
            # Grounded means the answer rests on a citation or a live read, never
            # on authored prose — the operator must be able to tell them apart.
            grounded=carries_evidence(result),
            data_insight=result.data_insight,
            tools_used=getattr(result, "tools_used", []) or [],
        )
    except HTTPException:
        raise
    except Exception as e:
        # The reason goes to the log; the chat shows a plain message, never a
        # driver error, path or stack text.
        _logger.exception("Pilot chat turn failed: %s", e)
        raise HTTPException(
            status_code=500,
            detail="Pilot could not answer that just now. Try again, or rephrase the question.",
        ) from e


def _stamp_confirmation(
    job_id: str,
    *,
    ack_id: str,
    actor: str,
    reason: str,
    extra: dict[str, Any] | None = None,
) -> None:
    """Record who confirmed the job and why on the job itself (QA MX3-19).

    The ack ledger kept the actor and reason, but get_job and audit readers
    only see the job document. Every confirmed job gets the same record —
    start_transfer, a confirmed rerun, a schedule run-now (D6) — merged over
    what the owning route already wrote (a rerun's ``action``/``of``), so
    ``governance.approval`` never reads null on an approved job.
    """
    if not job_id:
        return
    from datetime import datetime, timezone

    from services.mongodb_service import get_mongodb_service

    mongo = get_mongodb_service()
    try:
        existing = (mongo.get_job(job_id) or {}).get("confirmation")
    except Exception:  # noqa: BLE001 - the stamp below still carries the approval
        existing = None
    # The owning route's record wins (a rerun's ``action``/``of``); ``extra``
    # fills what it did not write; the ack's identity is always current.
    confirmation = {
        **(dict(extra) if extra else {}),
        **(dict(existing) if isinstance(existing, dict) else {}),
        "approved_by": actor,
        "reason": reason,
        "ack_id": ack_id,
        "confirmed_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
    }
    try:
        stamped = mongo.update_job_fields(job_id, {"confirmation": confirmation})
    except Exception as exc:  # noqa: BLE001 - the job runs; the audit gap is logged
        _logger.error(
            "Job %s: confirmation by %s could not be recorded: %s",
            job_id,
            actor,
            exc,
            exc_info=exc,
        )
        return
    if not stamped:
        _logger.error(
            "Job %s: confirmation by %s was not recorded (job not found)", job_id, actor
        )
        return
    _logger.info("Job %s confirmed by %s (ack %s)", job_id, actor, ack_id)


async def _start_confirmed_transfer(payload: dict) -> dict:
    """Launch a transfer the operator explicitly confirmed.

    The engine is reached through the same job-creation path the Transfer
    Studio uses, so chat-started runs are ordinary jobs: they appear in Jobs,
    stream progress, reconcile, and quarantine identically. ``skip_preflight``
    is forced off here as well as at staging time — a tampered ack still cannot
    bypass the gates.
    """
    from services.confirmed_transfer import transfer_request_from_ack
    from ..transfer.background import run_transfer_async
    from ..transfer.engine import get_transfer_engine

    src = dict(payload.get("source") or {})
    dst = dict(payload.get("destination") or {})
    require_admin_for_endpoints(None, src.get("workspace_id") or dst.get("workspace_id"), src, dst)
    from services.callable_intake import apply_callable_intake
    from services.procedure_source import ProcedureSourceError

    try:
        request_obj = transfer_request_from_ack(payload)
        apply_callable_intake(request_obj)
    except ProcedureSourceError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    from ..transfer.contract_engine import stamp_bound_contract

    try:
        stamp_bound_contract(
            request_obj,
            contract_id=str(payload.get("contract_id") or ""),
            require_signed=bool(payload.get("require_signed_contract", False)),
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    engine = get_transfer_engine()
    from services.confirmed_transfer import assert_source_schema_unchanged

    try:
        # Staging mapped the source as it was then; Confirm checks it still is.
        # It re-reads the source schema, so it runs off the event loop.
        await run_in_threadpool(assert_source_schema_unchanged, request_obj)
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    job_id = await run_in_threadpool(engine._create_pending_job, request_obj)
    run_transfer_async(job_id, request_obj)
    if request_obj.source.kind == "file":
        source_label = request_obj.source_filename or request_obj.source.table or "file"
    else:
        source_label = f"{src.get('connector_id')}.{src.get('table')}"
    return {
        "job_id": job_id,
        "status": "queued",
        "source": source_label,
        "destination": f"{dst.get('connector_id')}.{dst.get('table')}",
        "sync_mode": request_obj.sync_mode,
        "preflight_run_id": payload.get("preflight_run_id") or "",
    }


async def _run_lifecycle_confirm(
    kind: str,
    payload: dict,
    http_request: Request,
    background_tasks: BackgroundTasks,
) -> dict:
    """Perform a confirmed lifecycle ack through the REST handler that owns it.

    Pilot never re-implements cancel/retry/resume/replay/delete: the confirming
    request is handed to the same route function the screen calls, so workspace
    checks, duplicate-safety on retry and CDC capture release on schedule delete
    are applied once, by their owner.
    """
    import importlib

    from services.effective_role import workspace_id_from_request_headers

    pkg = __name__.rsplit(".", 1)[0]
    connectors_router = importlib.import_module(f"{pkg}.connectors_router")
    saved_connectors_router = importlib.import_module(f"{pkg}.saved_connectors_router")
    schedules_router = importlib.import_module(f"{pkg}.schedules_router")

    workspace_id = workspace_id_from_request_headers(http_request.headers) or ""
    job_id = str(payload.get("job_id") or "").strip()
    if kind == "cancel_job":
        return dict(await connectors_router.cancel_transfer_job(job_id, http_request))
    if kind == "retry_job":
        return dict(
            await connectors_router.retry_transfer_job(
                job_id,
                background_tasks,
                http_request,
                body=connectors_router.RetryRequest(
                    risk_acceptance=payload.get("risk_acceptance") or None
                ),
            )
        )
    if kind == "rerun_job":
        return dict(
            await connectors_router.rerun_transfer_job(
                job_id,
                background_tasks,
                http_request,
                force=bool(payload.get("force")),
                body=connectors_router.RerunRequest(
                    risk_acceptance=payload.get("risk_acceptance") or None
                ),
            )
        )
    if kind == "resume_job":
        return dict(
            await connectors_router.resume_transfer_job(job_id, background_tasks, http_request)
        )
    if kind == "replay_quarantine":
        from ..ai.copilot.lifecycle_tools import normalize_quarantine_replay_edits

        overrides, edited, edit_error = normalize_quarantine_replay_edits(
            payload.get("transform_overrides"),
            payload.get("rows"),
        )
        if edit_error:
            raise HTTPException(status_code=400, detail=edit_error)
        body = connectors_router.QuarantineReplayRequest(
            rows=edited,
            transform_overrides=overrides,
        )
        return dict(await connectors_router.replay_job_quarantine(job_id, body, http_request))
    if kind == "repair_cdc_drift":
        from services.cdc_drift_repair import run_fenced_drift_repair
        from services.cdc_lease import CdcLeaseConflict
        from services.workspace_access import resolve_tenant_scope

        role, actor = _caller(http_request)
        # The repair checks the job against the caller's workspace exactly. A
        # platform admin in the All view names none; the job's own workspace
        # stands in when the scope may read it (D218).
        scope = resolve_tenant_scope(http_request)
        repair_workspace_id = scope.header_workspace_id
        if not repair_workspace_id:
            from services.mongodb_service import get_mongodb_service

            job_doc = get_mongodb_service().get_job(job_id) or {}
            if scope.allows(job_doc.get("workspace_id")):
                repair_workspace_id = str(job_doc.get("workspace_id") or "")
        from services.team_store import WorkspaceStateUnavailable, workspace_closing

        try:
            closing = workspace_closing(repair_workspace_id, fail_closed=True)
        except WorkspaceStateUnavailable as exc:
            raise safe_http_exception(
                exc, event="copilot.workspace_state.unavailable",
                public_message="Workspace state is unavailable right now.", status_code=503,
            ) from exc
        if closing:
            # A repair writes to the workspace's destination (review 6).
            raise HTTPException(status_code=409, detail="This workspace is being deleted")
        try:
            return await asyncio.to_thread(
                run_fenced_drift_repair,
                job_id,
                list(payload.get("key_ids") or []),
                actor=actor,
                workspace_id=repair_workspace_id,
            )
        except PermissionError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except CdcLeaseConflict as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
    if kind == "delete_connector":
        cid = str(payload.get("connector_id") or "").strip()
        # D432: the same delete as REST — the acknowledgement staged with the
        # preview is re-checked against the schedules bound now.
        out = saved_connectors_router.remove_saved_connector(
            cid, http_request, workspace_id,
            bound_schedules=str(payload.get("bound_schedules_action") or ""),
            acknowledge_schedules=",".join(str(x) for x in payload.get("acknowledge_schedules") or []),
            repoint_to=str(payload.get("repoint_to") or ""),
        )
        return {**dict(out), "connector_id": cid, "name": payload.get("name") or ""}
    if kind == "update_connector":
        cid = str(payload.get("connector_id") or "").strip()
        existing = saved_connectors_router.get_connector(cid, workspace_id=workspace_id or None)
        if not existing:
            raise HTTPException(status_code=404, detail="Connector not found")
        dto_cls = saved_connectors_router.ConnectorSaveDTO
        data: dict = {}
        for field_name, field in dto_cls.model_fields.items():
            if field_name == "last_test_ok":
                continue
            key = field.alias or field_name
            value = getattr(existing, key, getattr(existing, field_name, None))
            if value is not None:
                data[key] = value
        data.update(dict(payload.get("changes") or {}))
        out = saved_connectors_router.update_saved_connector(
            cid, dto_cls(**data), http_request, workspace_id
        )
        return {
            **dict(out),
            "connector_id": cid,
            "name": data.get("name") or payload.get("name") or "",
            "changed_fields": sorted(dict(payload.get("changes") or {})),
            "next": "Run test_connector to prove the new settings connect.",
        }
    if kind == "set_schedule_enabled":
        sid = str(payload.get("schedule_id") or "").strip()
        body = schedules_router.ScheduleUpdate(enabled=bool(payload.get("enabled")))
        sched = await schedules_router.patch_pipeline_schedule(sid, body, http_request, workspace_id)
        return {
            "schedule_id": sid,
            "name": getattr(sched, "name", "") or payload.get("name") or "",
            "enabled": bool(getattr(sched, "enabled", payload.get("enabled"))),
            "next_run_at": getattr(sched, "next_run_at", "") or "",
        }
    if kind == "delete_schedule":
        sid = str(payload.get("schedule_id") or "").strip()
        out = await schedules_router.remove_pipeline_schedule(sid, http_request, workspace_id)
        return {**dict(out), "schedule_id": sid, "name": payload.get("name") or ""}
    if kind == "prepare_cdc_source":
        from services.cdc_host_prereq import apply_saved_cdc_prereq

        cid = str(payload.get("connector_id") or "").strip()
        if not cid:
            raise HTTPException(status_code=400, detail="Approval is missing connector_id")
        outcome = apply_saved_cdc_prereq(
            cid,
            restart=bool(payload.get("restart", True)),
            enable_gtid=bool(payload.get("enable_gtid", True)),
        )
        return {
            "connector_id": cid,
            "name": payload.get("name") or "",
            **outcome,
        }
    if kind == "clear_cursor_resnapshot":
        from services.sync_cursor import clear_watermark

        from services.cdc_ops_scope import assert_cursor_writable

        cursor_key = str(payload.get("cursor_key") or "").strip()
        if not cursor_key:
            raise HTTPException(status_code=400, detail="cursor_key is required")
        # SEC-1: the same workspace check as POST /ops/cdc-cursors/clear.
        assert_cursor_writable(http_request, cursor_key, workspace_id=workspace_id or None)
        role, actor = _caller(http_request)
        result = clear_watermark(cursor_key)
        result["actor"] = actor or None
        result["reason_note"] = (str(payload.get("reason") or "").strip() or None)
        if result.get("reason") == "missing_cursor_key":
            raise HTTPException(status_code=400, detail="cursor_key is required")
        return result
    if kind == "cleanup_cdc_captures":
        from .ops_router import CdcCaptureCleanupBody, post_cdc_captures_cleanup

        body = CdcCaptureCleanupBody(
            connector_id=str(payload.get("connector_id") or ""),
            slot_names=list(payload.get("slot_names") or []),
            publication_names=list(payload.get("publication_names") or []),
            include_unregistered=bool(payload.get("include_unregistered")),
            dry_run=False,
            reason=str(payload.get("reason") or ""),
        )
        return await post_cdc_captures_cleanup(body, http_request, workspace_id)
    if kind == "acknowledge_cdc_mapping_review":
        from .cdc_mapping_review_router import acknowledge_cdc_mapping_review

        rid = str(payload.get("review_id") or "").strip()
        if not rid:
            raise HTTPException(status_code=400, detail="Approval is missing review_id")
        return dict(await run_in_threadpool(acknowledge_cdc_mapping_review, rid, http_request))
    if kind == "rebaseline_transfer":
        from services.append_continuity import RebaselineError, rebaseline
        from services.connector_store import get_connector, list_connectors

        reason = str(payload.get("reason") or "").strip()
        if not reason:
            raise HTTPException(
                status_code=422, detail="A reason is required to rebaseline."
            )
        cid = str(payload.get("connector_id") or "").strip()
        cname = str(payload.get("name") or "").strip()
        conn = None
        if cid:
            conn = get_connector(cid, workspace_id=workspace_id or None)
        elif cname:
            conn = next(
                (
                    c
                    for c in list_connectors(workspace_id=workspace_id or None)
                    if str(getattr(c, "name", "") or "").strip() == cname
                ),
                None,
            )
        if not conn:
            raise HTTPException(
                status_code=404, detail="Destination connector not found"
            )
        role, actor = _caller(http_request)
        dst = _saved_connector_endpoint(conn, str(payload.get("table") or ""))
        try:
            return await asyncio.to_thread(
                rebaseline, dst, actor=actor or "", reason=reason,
                # The caller's workspace first; the connector's only when the
                # caller named none (QA C9 review 2).
                workspace_id=str(workspace_id or getattr(conn, "workspace_id", "") or ""),
            )
        except RebaselineError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
    if kind == "recover_schedule_destination":
        # The REST handler owns the recovery, its audit and the re-arm (QA C9).
        sid = str(payload.get("schedule_id") or "").strip()
        body = schedules_router.RecoverDestinationRequest(
            action=str(payload.get("action") or ""),
            reason=str(payload.get("reason") or ""),
            confirm_replace=bool(payload.get("confirm_replace")),
        )
        result = await schedules_router.recover_schedule_destination_route(
            sid, body, http_request, workspace_id
        )
        sched = result.get("schedule")
        return {
            "schedule_id": sid,
            "action": result.get("action"),
            "job_id": result.get("job_id") or "",
            "state": getattr(sched, "state", "") if sched is not None else "",
            "next_run_at": getattr(sched, "next_run_at", "") if sched is not None else "",
        }
    if kind == "update_schedule":
        # Cadence and name only. Connectors, tables, mappings, and sync mode
        # stay on the stored schedule — this patch must not re-plan the route.
        sid = str(payload.get("schedule_id") or "").strip()
        fields: dict = {}
        if "interval" in payload:
            fields["interval"] = payload.get("interval")
        if "cron" in payload:
            fields["cron"] = "" if payload.get("cron") is None else payload.get("cron")
        if "timezone" in payload:
            fields["timezone"] = payload.get("timezone")
        renamed = str(payload.get("name") or "").strip()
        if renamed:
            fields["name"] = renamed
        body = schedules_router.ScheduleUpdate(**fields)
        sched = await schedules_router.patch_pipeline_schedule(sid, body, http_request, workspace_id)
        return {
            "schedule_id": sid,
            "name": getattr(sched, "name", "") or renamed,
            "enabled": bool(getattr(sched, "enabled", True)),
            "interval": getattr(sched, "interval", "") or "",
            "cron": getattr(sched, "cron", "") or "",
            "timezone": getattr(sched, "timezone", "") or "",
            "next_run_at": getattr(sched, "next_run_at", "") or "",
        }
    raise HTTPException(status_code=400, detail=f"Unsupported approval kind: {kind}")


def lifecycle_confirm_succeeded(result: dict) -> tuple[bool, dict]:
    """``applied: false`` means the confirm changed nothing (R4-D11)."""
    applied = result.get("applied") if isinstance(result, dict) else None
    if applied is False:
        out = dict(result)
        if not out.get("status"):
            out["status"] = "not_applied"
        return False, out
    return True, result if isinstance(result, dict) else {}


@router.post("/confirm")
async def copilot_confirm(
    request: ConfirmActionRequest,
    http_request: Request,
    background_tasks: BackgroundTasks,
):
    """Consume a Pilot mutation ack.

    Secrets and schedule ids stay on the server ledger — the browser only sends ack_id.

    Permission is re-checked here rather than trusted from staging time: staging
    and confirming are separate requests, possibly minutes apart, and a role that
    was revoked in between must not still be able to spend the approval. An ack
    kind with no mapped permission is refused, so a future mutation cannot reach
    a write by being unlisted.
    """
    from services.connector_store import create_connector
    from services.workspace_access import tenant_scope
    from src.transfer.engine import DuplicateTransferSubmission

    from ..ai.copilot.ack_ledger import get_ack_ledger
    from ..ai.copilot.tool_permissions import (
        bind_request_principal,
        can_confirm_kind,
        confirm_denial_message,
    )

    ack_id = (request.ack_id or "").strip()
    if not ack_id:
        raise HTTPException(status_code=400, detail="ack_id required")

    ledger = get_ack_ledger()
    # Read the kind before peek. Peek garbage-collects an expired ack, and the
    # old 404 always said "create the connector again" — including for a transfer.
    unusable = ledger.unusable_reason(ack_id)
    if unusable:
        raise HTTPException(status_code=404, detail=unusable)
    peek = ledger.peek(ack_id)
    if not peek:
        raise HTTPException(
            status_code=404,
            detail=ledger.unusable_reason(ack_id),
        )

    # An approval is confirmed in the workspace it was staged in. To a caller
    # whose tenant scope does not cover that workspace it does not exist.
    staged_in = str(peek.get("workspace_id") or "").strip()
    if staged_in and not tenant_scope(http_request).allows(staged_in):
        from ..ai.copilot.ack_ledger import approval_restage_message

        raise HTTPException(status_code=404, detail=approval_restage_message(None, expired=False))

    role, session_actor = _caller(http_request)
    with bind_request_principal(http_request, role):
        can_confirm = can_confirm_kind(role, str(peek.get("kind") or ""))
    if not can_confirm:
        raise HTTPException(
            status_code=403,
            detail=confirm_denial_message(role, str(peek.get("kind") or "")),
        )
    # The human-in-the-loop gate: an approval is spent on the channel the
    # workspace requires (services.mcp_confirm_policy; default: an
    # interactive session of the person who staged it, or an admin). Checked
    # before the claim, so a refused confirm leaves the approval pending.
    from services.mcp_confirm_policy import ConfirmRefused, check_confirm_channel

    try:
        check_confirm_channel(
            http_request,
            staged_by=str(peek.get("staged_by") or ""),
            staged_in=staged_in,
            role=role,
            actor=session_actor,
            auth_enforced=auth_service.auth_required(),
        )
    except ConfirmRefused as exc:
        from services.audit_log import append_audit_event

        append_audit_event(
            action="pilot.confirm.refused_channel",
            resource=f"ack/{ack_id}",
            actor=session_actor or "unknown",
            details={"kind": str(peek.get("kind") or ""), "workspace_id": staged_in, "reason": str(exc)},
        )
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    kind = str(peek.get("kind") or "")
    studio_payload: dict | None = None
    if kind == "studio_remediation":
        from services.effective_role import workspace_id_from_request_headers

        studio_payload, payload_error = ledger.get_pending_payload(ack_id)
        if studio_payload is None:
            raise HTTPException(status_code=404, detail=payload_error or "Approval not found")
        staged_workspace_id = str(studio_payload.get("workspace_id") or "").strip()
        # The caller's tenant scope, not a raw header: a platform admin's All
        # view names no workspace yet may confirm in every one (D218).
        if staged_workspace_id and not tenant_scope(http_request).allows(staged_workspace_id):
            raise HTTPException(
                status_code=403,
                detail="This Studio approval belongs to a different workspace.",
            )
    # The audit actor is the authenticated identity when there is one; the
    # client-supplied name is only a fallback for open deployments.
    actor = session_actor or request.actor or "pilot-ui"

    def _finalize(result: dict[str, Any], *, extra: dict[str, Any] | None = None) -> None:
        """Close the ack and, when the mutation created a job, record the
        approval on it. One seam for every confirm kind (D6): a kind that
        acts on an existing job (cancel, resume) names it in its payload and
        keeps that job's original approval."""
        new_job_id = str(result.get("job_id") or "").strip()
        if new_job_id and new_job_id != str(payload.get("job_id") or "").strip():
            _stamp_confirmation(
                new_job_id,
                ack_id=ack_id,
                actor=actor,
                reason=request.reason or "confirmed",
                extra=extra,
            )
        ledger.finalize(
            ack_id,
            actor=actor,
            reason=request.reason or "confirmed",
            result=result,
        )

    payload, err = ledger.claim(
        ack_id,
        actor=actor,
        reason=request.reason or "confirmed",
    )
    if err:
        raise HTTPException(status_code=409 if "already" in err.lower() else 400, detail=err)
    assert payload is not None

    if payload.get("_idempotent"):
        # Replaying a confirmed ack returns the original outcome — it never
        # creates a second connector or launches a second transfer.
        echo = {k: v for k, v in payload.items() if k != "_idempotent"}
        return {"ok": True, "idempotent": True, "kind": peek.get("kind"), **echo}

    kind = peek.get("kind") or ""
    if kind == "studio_remediation":
        remediation_kind = str(payload.get("remediation_kind") or "").strip()
        if remediation_kind not in {"open_bad_data_fix", "quarantine_and_rerun"}:
            ledger.release_claim(ack_id)
            raise HTTPException(status_code=400, detail="Unsupported Studio remediation kind")

        run_id = str(payload.get("run_id") or "").strip()
        if run_id:
            from services.preflight_run_store import get_preflight_run

            preflight_run = await run_in_threadpool(get_preflight_run, run_id)
            if not preflight_run:
                ledger.release_claim(ack_id)
                raise HTTPException(status_code=404, detail="Preflight run not found")
            if isinstance(preflight_run, dict):
                run_workspace_id = str(preflight_run.get("workspace_id") or "").strip()
            else:
                run_workspace_id = str(getattr(preflight_run, "workspace_id", "") or "").strip()
            if run_workspace_id and not tenant_scope(http_request).allows(run_workspace_id):
                ledger.release_claim(ack_id)
                raise HTTPException(
                    status_code=403,
                    detail="This preflight run belongs to a different workspace.",
                )

        preview = peek.get("preview") if isinstance(peek.get("preview"), dict) else {}
        result = {
            "remediation_kind": remediation_kind,
            "run_id": run_id or None,
            "label": str(preview.get("label") or ""),
            "destructive": remediation_kind == "quarantine_and_rerun",
        }
        _finalize(result)
        return {"ok": True, "idempotent": False, "kind": kind, **result}

    if kind == "start_transfer":
        # Staging records the workspace when it still has the request stamp.
        # The connector executor can run that staging without the stamp, and
        # the job was then saved with no workspace: the member who confirmed
        # got 404 on the job, the trust report and the proof pack, while an
        # owner key that can read unscoped rows still saw them (D380).
        if not str(payload.get("workspace_id") or "").strip():
            payload["workspace_id"] = str(peek.get("workspace_id") or staged_in or "")
        from services.confirm_transfer_workspace import confirm_transfer_workspace

        try:
            # The confirming caller's workspace, and an unscoped approval only
            # for its stager or over that workspace's own connectors (D380).
            payload = confirm_transfer_workspace(
                payload,
                staged_by=str(peek.get("staged_by") or ""),
                http_request=http_request,
            )
        except HTTPException:
            ledger.release_claim(ack_id)
            raise
        try:
            result = await _start_confirmed_transfer(payload)
        except DuplicateTransferSubmission:
            ledger.release_claim(ack_id)
            raise
        except (HTTPException, ApiError):
            ledger.release_claim(ack_id)
            raise
        except Exception as exc:
            ledger.release_claim(ack_id)
            raise HTTPException(status_code=400, detail=_confirm_failure("start transfer", exc)) from exc
        _finalize(result)
        return {"ok": True, "idempotent": False, "kind": kind, **result}

    if kind == "sync_now":
        from services.sync_now import SyncNowRefused, begin_sync_now

        try:
            result, transfer_request = begin_sync_now(payload)
        except SyncNowRefused as exc:
            ledger.release_claim(ack_id)
            raise HTTPException(status_code=409, detail={"error": str(exc), **exc.details}) from exc
        except DuplicateTransferSubmission:
            # The global handler answers 409 with the blocking job id. Wrapping
            # this as 400 dropped that id and left the operator with a sentence
            # and no job to open.
            ledger.release_claim(ack_id)
            raise
        except (HTTPException, ApiError):
            ledger.release_claim(ack_id)
            raise
        except Exception as exc:
            ledger.release_claim(ack_id)
            raise HTTPException(status_code=400, detail=_confirm_failure("start sync", exc)) from exc
        if transfer_request is not None:
            from ..transfer.background import run_transfer_async

            background_tasks.add_task(
                run_transfer_async,
                str(result.get("job_id") or ""),
                transfer_request,
                resume=False,
            )
        _finalize(result)
        return {"ok": True, "idempotent": False, "kind": kind, **result}

    if kind == "create_connector":
        try:
            require_admin_connector_access(None, payload.get("type"))
            if not str(payload.get("workspace_id") or "").strip():
                # D363: an MCP-created connector lands where the approval was
                # staged, else where this confirmer may create (the REST
                # create's rule), never in the unscoped bucket.
                from services.workspace_access import resolve_write_workspace

                payload["workspace_id"] = staged_in or resolve_write_workspace(
                    http_request, http_request.headers.get("X-Workspace-Id", "")
                )
        except (HTTPException, ApiError):
            ledger.release_claim(ack_id)
            raise
        from services.connector_store import (
            connector_name_conflict_message,
            connector_name_taken,
        )

        if connector_name_taken(
            str(payload.get("name") or ""),
            workspace_id=str(payload.get("workspace_id") or "") or None,
        ):
            ledger.release_claim(ack_id)
            raise HTTPException(
                status_code=409,
                detail=connector_name_conflict_message(str(payload.get("name") or "")),
            )
        probe_passed_at = str(payload.get("probe_passed_at") or "")
        to_save = {k: v for k, v in payload.items() if k != "probe_passed_at"}
        from services.connector_save_policy import ConnectorRefused, as_http, connector_save_refusal

        # U1: the REST save check, on the payload as it will be saved. Staging
        # checked only the metadata endpoint, and the ledger is the only copy.
        refused = connector_save_refusal(to_save)
        if refused is not None:
            ledger.release_claim(ack_id)
            raise as_http(refused)
        try:
            conn = create_connector(to_save)
        except ConnectorRefused as exc:
            ledger.release_claim(ack_id)
            # The same plain refusal the REST save gives, not "see the API log".
            raise as_http(exc) from exc
        except Exception as exc:
            ledger.release_claim(ack_id)
            raise HTTPException(status_code=400, detail=_confirm_failure("save connector", exc)) from exc
        if probe_passed_at:
            from services.connector_store import mark_tested

            mark_tested(conn.id, True, tested_at=probe_passed_at)
        result = {
            "connector_id": conn.id,
            "name": conn.name,
            "type": conn.type,
        }
        _finalize(result)
        return {"ok": True, "idempotent": False, "kind": kind, **result}

    if kind == "create_transform_recipe":
        from services.transform_library import get_transform_library
        from services.transform_recipe_templates import clone_template
        from services.workspace_access import resolve_tenant_scope

        # The recipe lands where a create lands: the header workspace, else the
        # actor's own; a platform admin's view or no workspace is a 400, never
        # a recipe saved under "__all__" or in the legacy bucket (D218).
        try:
            recipe_workspace_id = resolve_tenant_scope(http_request).target_workspace_id(write=True)
        except HTTPException:
            ledger.release_claim(ack_id)
            raise
        recipe = clone_template(
            str(payload.get("template_key") or ""),
            workspace_id=recipe_workspace_id,
        )
        if recipe is None:
            ledger.release_claim(ack_id)
            raise HTTPException(status_code=404, detail="Transform template not found")
        try:
            saved = get_transform_library().save(recipe)
        except Exception as exc:
            ledger.release_claim(ack_id)
            raise HTTPException(status_code=400, detail=_confirm_failure("save transform", exc)) from exc
        result = {"recipe_id": saved.id, "name": saved.name, "steps": len(saved.steps)}
        _finalize(result)
        return {"ok": True, "idempotent": False, "kind": kind, **result}

    if kind == "run_schedule":
        schedule_id = str(payload.get("schedule_id") or "").strip()
        if not schedule_id:
            ledger.release_claim(ack_id)
            raise HTTPException(status_code=400, detail="Approval is missing schedule_id")
        try:
            from services.schedule_store import get_schedule
            from ..services.schedule_runner import ScheduleStartError, _run_schedule

            sched = get_schedule(schedule_id)
            if not sched:
                ledger.release_claim(ack_id)
                raise HTTPException(status_code=404, detail="Schedule not found")
            try:
                from services.schedule_store import assert_schedule_run_allowed

                assert_schedule_run_allowed(sched)
            except ValueError as exc:
                ledger.release_claim(ack_id)
                raise HTTPException(status_code=400, detail=str(exc)) from exc
            try:
                # D6: the person who confirmed is the trigger, as on the REST
                # Run now; a blank triggered_by erased the audit trail.
                job_id = _run_schedule(schedule_id, manual=True, triggered_by=actor)
            except ScheduleStartError as exc:
                ledger.release_claim(ack_id)
                raise HTTPException(
                    status_code=exc.http_status, detail=str(exc), headers=exc.headers
                ) from exc
            except ApiError:
                ledger.release_claim(ack_id)
                raise
            if not job_id:
                ledger.release_claim(ack_id)
                raise HTTPException(
                    status_code=400,
                    detail=(
                        "Could not start this schedule. Open the schedule for the "
                        "parked finding, or confirm the source and destination "
                        "connectors still resolve."
                    ),
                )
        except (HTTPException, ApiError):
            raise
        except Exception as exc:
            ledger.release_claim(ack_id)
            raise HTTPException(status_code=400, detail=_confirm_failure("run pipeline", exc)) from exc
        result = {
            "job_id": job_id,
            "schedule_id": schedule_id,
            "name": str(payload.get("name") or getattr(sched, "name", "") or ""),
            "status": "queued",
        }
        _finalize(result, extra={"action": "run_schedule", "schedule_id": schedule_id})
        return {"ok": True, "idempotent": False, "kind": kind, **result}

    if kind == "create_schedule":
        try:
            schedule_payload = _confirm_schedule_workspace(dict(payload), http_request)
        except HTTPException:
            ledger.release_claim(ack_id)
            raise
        try:
            from services.schedule_store import create_schedule as store_create_schedule

            # The store owns cadence, sync-mode and signed-contract validation —
            # chat supplies the payload, it does not get its own rule set.
            # Off the event loop: the save may ask the source server (D422).
            from services.schedule_save_pool import ScheduleSavesBusy, run_schedule_save

            sched = await run_schedule_save(
                store_create_schedule, schedule_payload, refuse_unrunnable_mappings=True
            )
        except ScheduleSavesBusy:
            ledger.release_claim(ack_id)
            raise  # retriable 503, not a refused payload
        except ValueError as exc:
            ledger.release_claim(ack_id)
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except Exception as exc:
            ledger.release_claim(ack_id)
            raise HTTPException(
                status_code=400, detail=_confirm_failure("create pipeline", exc)
            ) from exc
        result = {
            "schedule_id": sched.id,
            "name": sched.name,
            "interval": sched.interval,
            "cron": sched.cron,
            "timezone": sched.timezone,
            "sync_mode": sched.sync_mode,
            "enabled": sched.enabled,
            "next_run_at": sched.next_run_at or "",
            "workspace_id": sched.workspace_id or "",
        }
        # Same audit trail as POST /schedules (QA Snowflake D12: an MCP-created
        # schedule left no create event at all).
        from services.schedule_audit import (
            audit_schedule_acknowledgment,
            record_schedule_created,
        )

        record_schedule_created(sched, request=http_request)
        audit_schedule_acknowledgment(sched, request=http_request, via="pilot_confirm")
        _finalize(result)
        return {"ok": True, "idempotent": False, "kind": kind, **result}

    from ..ai.copilot.lifecycle_tools import ACK_KIND_BY_TOOL

    if kind in ACK_KIND_BY_TOOL.values():
        try:
            result = await _run_lifecycle_confirm(kind, payload, http_request, background_tasks)
        except (HTTPException, ApiError):
            ledger.release_claim(ack_id)
            raise
        except Exception as exc:
            ledger.release_claim(ack_id)
            raise HTTPException(status_code=400, detail=_confirm_failure(kind.replace('_', ' '), exc)) from exc
        _finalize(result, extra={"action": kind})
        # Confirm itself succeeded, but a CDC prepare that changed nothing
        # (role is not superuser, wal_level stayed replica) is not "ok"
        # (R4-D11). Other lifecycle results omit ``applied``.
        ok, result = lifecycle_confirm_succeeded(result)
        return {"ok": ok, "idempotent": False, "kind": kind, **result}

    ledger.release_claim(ack_id)
    raise HTTPException(status_code=400, detail=f"Unsupported approval kind: {kind}")


def _confirm_schedule_workspace(payload: dict[str, Any], http_request: Request) -> dict[str, Any]:
    """Bind a staged schedule to the workspace the confirming caller writes to.

    QA Snowflake D12: the staged payload carried no ``workspace_id``, so the
    confirmed schedule was stored unscoped — run by the scheduler and counted
    by the destination-conflict check, but 404 on GET, list and DELETE for its
    own workspace. The staging call now records its workspace; Confirm refuses
    a caller who cannot write there, and stamps the caller's workspace on an
    older approval that has none. Under workspace isolation an approval that
    resolves to no workspace is refused rather than saved invisible.
    """
    from services.team_store import require_workspace_isolation
    from services.tenant_scope import resolve_tenant_scope

    staged = str(payload.get("workspace_id") or "").strip()
    scope = resolve_tenant_scope(http_request)
    if staged:
        if not scope.can_write(staged):
            raise HTTPException(
                status_code=403,
                detail="This schedule approval belongs to a workspace you cannot write to.",
            )
        return payload
    try:
        target = scope.target_workspace_id(write=True)
    except HTTPException:
        target = ""
    if target:
        return {**payload, "workspace_id": target}
    if require_workspace_isolation():
        raise HTTPException(
            status_code=400,
            detail=(
                "This schedule would belong to no workspace, so nobody but a platform "
                "admin could see or delete it. Confirm with X-Workspace-Id set to the "
                "workspace that owns it."
            ),
        )
    return payload


@router.get("/datasets")
async def copilot_datasets():
    """List universal datasets available for copilot analysis."""
    from ..ai.copilot.data_analyst import get_data_analyst
    return {"datasets": get_data_analyst().list_datasets()}


@router.get("/prompts")
async def copilot_prompts():
    """Suggested starter prompts for the copilot UI."""
    from ..ai.copilot import get_copilot_agent
    return {"prompts": get_copilot_agent().get_suggested_prompts()}


@router.get("/tools", response_model=ToolRegistryResponse)
async def copilot_tools():
    """Expose Datawrap Pilot tool registry and generated connector actions."""
    from ..ai.copilot.tools import get_tool_registry
    return get_tool_registry()


@router.get("/models", response_model=ModelCapabilitiesResponse)
async def copilot_models():
    """Expose cloud/local AI model capabilities and safe fallback order."""
    from ..ai.llm.provider import get_model_capabilities
    return get_model_capabilities()


@router.post("/train", response_model=TrainResponse)
async def train_copilot(request: TrainRequest, http_request: Request):
    """
    Run the separate Training Agent.
    Feeds universal data, synthesizes conversations, updates RAG knowledge.
    Runs on the app's training runtime thread; API shutdown stops it.
    Platform-wide, so platform administrators only (SEC-10).
    """
    from services.workspace_access import require_platform_admin, tenant_scope

    require_platform_admin(
        http_request, tenant_scope(http_request), "ai.training.run",
        "Training runs for every workspace: platform administrators only.",
    )
    try:
        from ..ai.training.training_runtime import app_training_runtime
        from ..ai.training.training_scheduler import run_admin_training

        run = await run_admin_training(
            app_training_runtime(http_request.app),
            include_embedding_tune=request.include_embedding_tune,
            force=request.force,
        )
        return TrainResponse(
            run_id=run.id,
            status=run.status,
            metrics=run.metrics,
            errors=run.errors,
        )
    except Exception as e:
        _logger.exception("Pilot training run failed: %s", e)
        raise HTTPException(status_code=500, detail="Training run failed; see the API log.") from e


@router.get("/train/status")
async def train_status():
    """Training agent status and last run metrics."""
    from ..ai.training.training_agent import get_training_agent
    return get_training_agent().get_status()


@router.get("/status")
async def copilot_status():
    """Copilot and training agent health."""
    from ..ai.copilot import get_copilot_agent
    from ..ai.rag.pipeline import get_rag_pipeline
    from ..ai.training.training_agent import get_training_agent

    rag = get_rag_pipeline()
    training = get_training_agent()
    from ..ai.copilot.tools import get_tool_registry
    from ..ai.llm.provider import get_model_capabilities
    model_capabilities = get_model_capabilities()
    return {
        "copilot": "ready",
        "data_pilot": "ready",
        "agent_mode": model_capabilities["agent_mode"],
        "suggested_prompts": get_copilot_agent().get_suggested_prompts(),
        "tool_registry": get_tool_registry(),
        "model_capabilities": model_capabilities,
        "rag": rag.get_status(),
        "training_agent": training.get_status(),
    }


def _openai_available() -> bool:
    from ..ai.llm.provider import DataTransferOpenAIProvider
    return DataTransferOpenAIProvider().is_available()


def _ollama_available() -> bool:
    from ..ai.llm.provider import DataTransferOllamaProvider
    return DataTransferOllamaProvider().is_available()
