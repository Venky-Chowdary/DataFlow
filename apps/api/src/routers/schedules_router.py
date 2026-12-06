"""Scheduled pipeline syncs — recurring database-to-database transfers."""

from __future__ import annotations

import asyncio
import functools

from typing import Any, Literal, Optional

from fastapi import APIRouter, Header, HTTPException, Request, Response
from pydantic import BaseModel, ConfigDict, Field, PrivateAttr, field_validator, model_validator

from services.acknowledgment_contract import MIN_ACTOR_LEN
from services.transfer_policy_values import PolicyFieldsModel
from services.api_errors import ApiError
from services.procedure_source import ProcedureSourceError
from services.audit_coverage import record_security_event
from services.brand import PRODUCT_SLUG
from services.cdc_capture_release import release_schedule_cdc_capture
from services.gitops_yaml import dump_artifact_yaml
from services.schedule_approvals import STATUS_OPEN
from services.schedule_audit import (
    audit_schedule_acknowledgment,
    record_schedule_created,
    record_schedule_deleted,
    schedule_acknowledgment_fields,
)
from services.schedule_save_pool import run_schedule_save
from services.schedule_store import (
    INTERVALS,
    SYNC_MODES,
    PipelineSchedule,
    create_schedule,
    delete_schedule,
    get_schedule,
    list_schedules,
    project_operator_cadence,
    update_schedule,
)
from services.workspace_access import (
    assert_resource_workspace,
    resolve_read_workspace,
    resolve_write_workspace,
    tenant_scope,
)
from services.safe_errors import classified_http_exception

router = APIRouter(prefix="/schedules", tags=["Scheduled Pipelines"])


def _acknowledgment_fields(
    request: Request, payload: dict[str, Any], *, previous: Any = None
) -> dict[str, Any]:
    """Validate and stamp a schedule's PII acknowledgement (QA Snowflake D10).

    The actor defaults to the authenticated caller, as on ``/transfer/run``.
    """
    from services.workspace_access import actor_email

    return schedule_acknowledgment_fields(
        payload, default_actor=actor_email(request), previous=previous
    )


def _assert_upsert_key(plan: dict[str, Any]) -> None:
    """``sync_mode=upsert`` with no resolvable key is a 422 here, as on /transfer/execute."""
    from services.connector_store import get_connector
    from services.schedule_source_probe import _callable_source
    from services.upsert_key_door import assert_upsert_key_resolvable

    source_type = ""
    connector_id = str(plan.get("source_connector_id") or "")
    if connector_id:
        try:
            conn = get_connector(connector_id, workspace_id=str(plan.get("workspace_id") or "") or None)
            source_type = str(getattr(conn, "type", "") or "") if conn else ""
        except Exception:  # noqa: BLE001 - an unread connector is judged without its type
            source_type = ""
    assert_upsert_key_resolvable(
        sync_mode=plan.get("sync_mode"),
        primary_key=plan.get("primary_key") or "",
        stream_contracts=plan.get("stream_contracts") or [],
        source_connector_id=connector_id,
        source_table=str(plan.get("source_table") or ""),
        source_type=source_type,
        callable_source=_callable_source(plan),
    )


def _schedule_or_404(schedule_id: str) -> PipelineSchedule:
    sched = get_schedule(schedule_id)
    if not sched:
        raise HTTPException(status_code=404, detail="Schedule not found")
    return sched


def _bound_schedule(request: Request, schedule_id: str, *, write: bool = False) -> PipelineSchedule:
    """Load a schedule and refuse cross-workspace access (``write`` for mutations)."""
    sched = _schedule_or_404(schedule_id)
    assert_resource_workspace(request, getattr(sched, "workspace_id", "") or "", write=write)
    return sched

#: What a create that names no sync mode gets (the model's declared default).
DEFAULT_SCHEDULE_SYNC_MODE = "full_refresh_overwrite"


def _schedule_sync_mode(value: Any, *, blank: Any) -> Any:
    """The one sync-mode vocabulary (services.transfer_policy_values), schedule spelling.

    A Literal copy of the modes here omitted ``upsert``, so a mode the one-off
    route and the store accept was a 422 on schedule create (QA MySQL D13).
    Blank means "not given" (transfer_policy_values' rule): a create takes
    ``blank`` (the documented default), a PATCH ``None`` — no change, never a
    silent switch to a truncating overwrite.
    """
    if value is None:
        return None
    from services.schedule_store import accepted_schedule_sync_mode
    from services.transfer_policy_values import canonical_sync_mode

    if not canonical_sync_mode(value):
        return blank
    return accepted_schedule_sync_mode(str(value))


IntervalPreset = Literal["hourly", "daily", "weekly"]


class _ScheduleBody(PolicyFieldsModel):
    """A schedule body names only fields the schedule keeps and its runs apply.

    DW-D442: an undeclared ``source_filter`` was accepted with 200 and ignored,
    so every run copied the rows the plan filtered out. Any key the model does
    not declare is now a 422 naming it — except a field a schedule read returns
    (``id``, ``run_count``, ``cadence_label`` ...): a GET body sent back with one
    field edited is set aside in ``echoed_read_only`` and the handler ignores it
    with a warning, or refuses it by name when it tries to change an identity
    field (:mod:`services.schedule_request_fields`).
    """

    model_config = ConfigDict(extra="forbid")
    _echoed: dict[str, Any] = PrivateAttr(default_factory=dict)

    @model_validator(mode="wrap")
    @classmethod
    def _set_aside_read_only_then_refuse_unknown(cls, data: Any, handler: Any) -> Any:
        from services.schedule_request_fields import refuse_unknown_fields, split_read_only_fields

        data, echoed = split_read_only_fields(
            data, read_only_schedule_fields() - set(cls.model_fields)
        )
        model = handler(refuse_unknown_fields(data, cls.model_fields))
        model._echoed = echoed
        return model

    @property
    def echoed_read_only(self) -> dict[str, Any]:
        return dict(self._echoed)


class ScheduleCreate(_ScheduleBody):
    name: str = Field(..., min_length=1, max_length=120)
    #: Free-text note for people (what this pipeline is for); never read by a run.
    description: str = Field(default="", max_length=2000)
    source_connector_id: str
    source_table: str
    dest_connector_id: str
    dest_table: str
    #: Destination namespace; empty is the connector's default (QA Snowflake D11).
    dest_schema: str = Field(default="", max_length=255)
    dest_database: str = Field(default="", max_length=255)
    #: PII/compliance acknowledgement carried by every run, exactly as a
    #: one-off ``/transfer/run`` accepts it (QA Snowflake D10).
    compliance_acknowledged: bool = False
    acknowledgment_actor: str = Field(default="", max_length=320)
    acknowledgment_reason: str = Field(default="", max_length=2000)
    interval: str = "daily"
    #: Runner token sent beside ``interval`` (the Schedules form sends both); it wins.
    interval_preset: Optional[str] = None
    cron: str = ""
    timezone: str = "UTC"
    sync_mode: str = DEFAULT_SCHEDULE_SYNC_MODE

    @field_validator("sync_mode", mode="before")
    @classmethod
    def _sync_mode_vocabulary(cls, value: Any) -> Any:
        return _schedule_sync_mode(value, blank=DEFAULT_SCHEDULE_SYNC_MODE)
    validation_mode: str = "strict"
    schema_policy: str = "manual_review"
    backfill_new_fields: bool = False
    write_via_staging: bool = False
    priority_column: str = ""
    priority_direction: str = "desc"
    row_limit: int = Field(default=0, ge=0)
    delivery_guarantee: str = "auto"
    snapshot_mode: str = ""
    allow_append_only: bool = False
    cdc_row_filter: str = ""
    multi_subnet_failover: bool = False
    #: The row filter every run applies, exactly as /transfer/run takes it (DW-D442).
    source_filter: dict[str, Any] = Field(default_factory=dict)
    mappings: list[dict[str, Any]] = Field(default_factory=list)
    stream_contracts: list[dict[str, Any]] = Field(default_factory=list)
    cursor_column: str = ""
    cursor_semantics: str = ""
    primary_key: str = ""
    source_read_mode: str = ""
    procedure_call: str = ""
    source_query: str = ""
    procedure_params: dict[str, Any] = Field(default_factory=dict)
    workspace_id: str = ""
    contract_id: str = ""
    require_signed_contract: Optional[bool] = None
    require_reversibility: bool = False
    date_locale: str = ""
    number_locale: str = ""
    shape_recipe: dict[str, Any] = Field(default_factory=dict)
    approved_shape_recipe_hash: str = ""
    # Transform Library binding — pick a library recipe by id; pin a version
    # or follow latest; pass parameter values (the only per-use override).
    transform_recipe_id: str = ""
    transform_recipe_version: int = Field(default=0, ge=0)
    transform_recipe_version_mode: Literal["pin", "follow"] = "pin"
    transform_recipe_params: dict[str, Any] = Field(default_factory=dict)
    approved_set_hash: str = ""
    approved_decision_artifact_hash: str = ""
    approved_ddl_identity_hash: str = ""
    max_retries: int = Field(default=0, ge=0, le=10)
    retry_backoff_seconds: int = Field(default=60, ge=0, le=3600)
    notify_on_failure: bool = True
    notify_on_success: bool = False
    #: Parity at Scale: the next run waits while the previous run is verified after the write.
    wait_for_verification: bool = True
    #: Hold one snapshot per side while verifying (None: the workspace setting), for at most N minutes.
    verification_snapshot: Optional[bool] = None
    verification_snapshot_max_minutes: Optional[int] = Field(default=None, ge=1, le=1440)
    #: How long the next run waits for a verification that is only queued.
    verification_queue_wait_minutes: int = Field(default=30, ge=0, le=1440)
    enabled: bool = True
    file_wait_seconds: int = Field(default=0, ge=0, le=86400)
    duplicate_policy: str = ""
    in_file_dedupe: str = "block"
    dedupe_key: str = ""
    dedupe_key_equality: str = ""
    #: Inbox → Studio footer: persist mappings onto this draft instead of a new row.
    replay_schedule_id: str = ""
    #: Schedules page: with no mappings, plan the route server-side (the
    #: Studio/Pilot plan: live schemas, mapping, Validate) and save only a
    #: schedule whose plan clears Execute (QA batch 1). Not stored.
    plan_mappings: bool = False

    @field_validator("interval")
    @classmethod
    def _interval_names_the_accepted_forms(cls, value: str) -> str:
        """D-11: the old Literal 422 hid that `cron` is a first-class cadence."""
        from services.schedule_store import INTERVALS, rolling_minutes

        v = (value or "").strip().lower()
        if v in INTERVALS or v == "cron" or rolling_minutes(v) is not None:
            return v
        raise ValueError(
            f"Invalid interval {value!r}. Accepted: hourly, daily, weekly; "
            "pass interval='cron' with a 5-field cron expression in `cron` for "
            "custom cadences; or a rolling form like 'every_15m'."
        )


class ScheduleUpdate(_ScheduleBody):
    name: Optional[str] = None
    description: Optional[str] = Field(default=None, max_length=2000)
    source_connector_id: Optional[str] = None
    source_table: Optional[str] = None
    dest_connector_id: Optional[str] = None
    dest_table: Optional[str] = None
    dest_schema: Optional[str] = Field(default=None, max_length=255)
    dest_database: Optional[str] = Field(default=None, max_length=255)
    compliance_acknowledged: Optional[bool] = None
    acknowledgment_actor: Optional[str] = Field(default=None, max_length=320)
    acknowledgment_reason: Optional[str] = Field(default=None, max_length=2000)
    interval: Optional[str] = None
    #: Runner token when ``interval`` is the displayed cadence label.
    interval_preset: Optional[str] = None
    cron: Optional[str] = None
    timezone: Optional[str] = None
    sync_mode: Optional[str] = None

    @field_validator("sync_mode", mode="before")
    @classmethod
    def _sync_mode_vocabulary(cls, value: Any) -> Any:
        return _schedule_sync_mode(value, blank=None)
    validation_mode: Optional[str] = None
    schema_policy: Optional[str] = None
    backfill_new_fields: Optional[bool] = None
    write_via_staging: Optional[bool] = None
    priority_column: Optional[str] = None
    priority_direction: Optional[str] = None
    row_limit: Optional[int] = Field(default=None, ge=0)
    delivery_guarantee: Optional[str] = None
    snapshot_mode: Optional[str] = None
    allow_append_only: Optional[bool] = None
    cdc_row_filter: Optional[str] = None
    multi_subnet_failover: Optional[bool] = None
    #: ``{}`` clears the filter; the next run applies what is saved (DW-D442).
    source_filter: Optional[dict[str, Any]] = None
    mappings: Optional[list[dict[str, Any]]] = None
    stream_contracts: Optional[list[dict[str, Any]]] = None
    cursor_column: Optional[str] = None
    cursor_semantics: Optional[str] = None
    primary_key: Optional[str] = None
    source_read_mode: Optional[str] = None
    procedure_call: Optional[str] = None
    source_query: Optional[str] = None
    procedure_params: Optional[dict[str, Any]] = None
    workspace_id: Optional[str] = None
    contract_id: Optional[str] = None
    require_signed_contract: Optional[bool] = None
    require_reversibility: Optional[bool] = None
    date_locale: Optional[str] = None
    number_locale: Optional[str] = None
    shape_recipe: Optional[dict[str, Any]] = None
    approved_shape_recipe_hash: Optional[str] = None
    transform_recipe_id: Optional[str] = None
    transform_recipe_version: Optional[int] = Field(default=None, ge=0)
    transform_recipe_version_mode: Optional[Literal["pin", "follow"]] = None
    transform_recipe_params: Optional[dict[str, Any]] = None
    approved_set_hash: Optional[str] = None
    approved_decision_artifact_hash: Optional[str] = None
    approved_ddl_identity_hash: Optional[str] = None
    max_retries: Optional[int] = Field(default=None, ge=0, le=10)
    retry_backoff_seconds: Optional[int] = Field(default=None, ge=0, le=3600)
    notify_on_failure: Optional[bool] = None
    notify_on_success: Optional[bool] = None
    wait_for_verification: Optional[bool] = None
    verification_snapshot: Optional[bool] = None
    verification_snapshot_max_minutes: Optional[int] = Field(default=None, ge=1, le=1440)
    verification_queue_wait_minutes: Optional[int] = Field(default=None, ge=0, le=1440)
    enabled: Optional[bool] = None
    file_wait_seconds: Optional[int] = Field(default=None, ge=0, le=86400)
    duplicate_policy: Optional[str] = None
    in_file_dedupe: Optional[str] = None
    dedupe_key: Optional[str] = None
    dedupe_key_equality: Optional[str] = None


class ScheduleResponse(BaseModel):
    id: str
    name: str
    description: str = ""
    source_connector_id: str
    source_table: str
    dest_connector_id: str
    dest_table: str
    dest_schema: str = ""
    dest_database: str = ""
    compliance_acknowledged: bool = False
    acknowledgment_actor: str = ""
    acknowledgment_reason: str = ""
    acknowledgment_at: str = ""
    interval: str
    #: hourly | daily | weekly | cron | every_Nm. Present even when
    #: ``interval`` is a label; ``cron`` whenever a cron expression is set.
    interval_preset: str = ""
    #: Human cadence. Cron wins over the preset.
    cadence_label: str = ""
    cron: str = ""
    timezone: str = "UTC"
    sync_mode: str = "full_refresh_overwrite"
    validation_mode: str = "strict"
    schema_policy: str = "manual_review"
    backfill_new_fields: bool = False
    write_via_staging: bool = False
    priority_column: str = ""
    priority_direction: str = "desc"
    row_limit: int = 0
    delivery_guarantee: str = "at_least_once"
    snapshot_mode: str = ""
    allow_append_only: bool = False
    cdc_row_filter: str = ""
    multi_subnet_failover: bool = False
    #: The row filter every run applies (DW-D442).
    source_filter: dict[str, Any] = Field(default_factory=dict)
    #: False: saved before filters were kept — a filter its create body sent was
    #: discarded; ``source_filter_note`` says what to do.
    source_filter_recorded: bool = True
    source_filter_note: str = ""
    cursor_column: str = ""
    cursor_semantics: str = ""
    primary_key: str = ""
    cursor_value: str = ""
    source_read_mode: str = ""
    procedure_call: str = ""
    source_query: str = ""
    procedure_params: dict[str, Any] = Field(default_factory=dict)
    workspace_id: str = ""
    contract_id: str = ""
    require_signed_contract: bool = False
    require_reversibility: bool = False
    date_locale: str = ""
    number_locale: str = ""
    shape_recipe: dict[str, Any] = Field(default_factory=dict)
    approved_shape_recipe_hash: str = ""
    transform_recipe_id: str = ""
    transform_recipe_version: int = 0
    transform_recipe_version_mode: str = "pin"
    transform_recipe_params: dict[str, Any] = Field(default_factory=dict)
    approved_set_hash: str = ""
    approved_decision_artifact_hash: str = ""
    approved_ddl_identity_hash: str = ""
    max_retries: int = 0
    retry_backoff_seconds: int = 60
    notify_on_failure: bool = True
    notify_on_success: bool = False
    wait_for_verification: bool = True
    verification_snapshot: Optional[bool] = None
    verification_snapshot_max_minutes: Optional[int] = None
    verification_queue_wait_minutes: int = 30
    enabled: bool
    file_wait_seconds: int = 0
    duplicate_policy: str = ""
    #: Why duplicate_policy holds its value (R6: ``grandfathered_upsert`` on an
    #: older keyed incremental_append schedule), with the change history.
    duplicate_policy_origin: str = ""
    policy_history: list[dict] = Field(default_factory=list)
    in_file_dedupe: str = "block"
    dedupe_key: str = ""
    dedupe_key_equality: str = ""
    last_run_at: Optional[str] = None
    next_run_at: Optional[str] = None
    last_job_id: Optional[str] = None
    last_status: Optional[str] = None
    run_count: int = 0
    # A retry owed after a failed attempt, and cadence windows that elapsed with
    # no run: both are invisible from run_count alone.
    retry_at: Optional[str] = None
    retry_attempt: int = 0
    missed_window_count: int = 0
    last_missed_windows: int = 0
    #: Operator-approved catch-up replays still queued (POST /{id}/catch-up).
    catch_up_windows_left: int = 0
    running: bool = False
    created_at: str
    # Pipeline Detail needs schema map without a second Transfer Studio hop.
    mappings: list[dict[str, Any]] = Field(default_factory=list)
    stream_contracts: list[dict[str, Any]] = Field(default_factory=list)
    # The source shape this schedule last read. A run is refused when a column
    # it carries changes type, is dropped or is renamed, so the operator has to
    # be able to see the baseline that judged it — otherwise the refusal is a
    # dead end rather than a finding.
    source_schema: dict[str, str] = Field(default_factory=dict)
    source_schema_fingerprint: str = ""
    source_schema_observed_at: str = ""
    mapping_count: int = 0
    #: ``missing`` when the schedule has no persisted Map contract. Run now
    #: must not invent one. ``present`` when at least one mapping row is stored.
    mapping_contract: str = ""
    # Autopilot: the finding this schedule is parked on, and the standing
    # authority (if any) that lets later identical runs proceed unattended.
    approval_request: dict[str, Any] = Field(default_factory=dict)
    standing_authorization: dict[str, Any] = Field(default_factory=dict)
    # Derived from the run records (``last_status`` too): the latest run's
    # reason, the run in flight, and the newest beat that was skipped and why.
    last_status_reason: str = ""
    last_status_code: str = ""
    last_run_id: str = ""
    current_run: Optional[dict[str, Any]] = None
    last_skip: Optional[dict[str, Any]] = None
    #: Why the store saved this schedule differently from the request (e.g.
    #: "Created disabled: ..."); empty once it no longer applies.
    enabled_note: str = ""
    #: One word for whether this schedule will fire: ``paused`` (disabled),
    #: ``running``, ``scheduled`` (next_run_at is set) or ``stalled`` (enabled
    #: but nothing will fire until a human acts). ``stalled_reason`` says why
    #: and what clears it — enabled=true with next_run_at=null was the only
    #: signal before (QA r12 Mongo D9).
    state: str = ""
    stalled_reason: str = ""
    #: ``source`` / ``destination`` when that connection was deleted (D432
    #: AC-4): the schedule shows "connection deleted" instead of looking
    #: healthy until its next run is refused.
    connection_deleted: list[str] = Field(default_factory=list)
    #: What this write must tell the caller without refusing it (draft saved
    #: disabled, source table unverifiable). Empty on reads.
    warnings: list[str] = Field(default_factory=list)

    @classmethod
    def from_schedule(
        cls,
        s: PipelineSchedule,
        *,
        warnings: Optional[list[str]] = None,
        connector_ids: Optional[dict[str, str]] = None,
    ) -> ScheduleResponse:
        from services.schedule_run_lifecycle import derive_status

        data = project_operator_cadence(s.to_dict())
        data.update(derive_status(s))
        mappings = list(data.get("mappings") or [])
        data["mappings"] = mappings
        data["mapping_count"] = len(mappings)
        data["mapping_contract"] = "present" if mappings else "missing"
        from services.schedule_request_fields import SOURCE_FILTER_NOT_RECORDED_NOTE

        data["source_filter_note"] = (
            "" if getattr(s, "source_filter_recorded", True) else SOURCE_FILTER_NOT_RECORDED_NOTE
        )
        # Paused / parked schedules do not fire — surface no next run (M24/D96).
        from services.schedule_store import visible_next_run_at

        data["next_run_at"] = visible_next_run_at(s)
        from services.schedule_store import schedule_run_state

        data["state"], data["stalled_reason"] = schedule_run_state(s)
        from services.connector_delete_guard import connection_deleted_reason, orphaned_sides

        from services.connector_delete_guard import connector_unavailable_to

        workspace = str(getattr(s, "workspace_id", "") or "")
        sides = (
            orphaned_sides(s)
            if connector_ids is None
            else [side for side, cid in (("source", s.source_connector_id), ("destination", s.dest_connector_id))
                  if str(cid or "").strip() and (
                      str(cid) not in connector_ids
                      or connector_unavailable_to(connector_ids[str(cid)], workspace))]
        )
        if sides:
            data["connection_deleted"] = sides
            data["stalled_reason"] = connection_deleted_reason(sides)
            if data["state"] not in ("paused", "running"):
                data["state"] = "stalled"
        data["warnings"] = list(warnings or [])
        # run_history / running_instance stay on the history endpoint.
        allowed = set(cls.model_fields)
        return cls(**{k: v for k, v in data.items() if k in allowed})


class ScheduleSummaryResponse(BaseModel):
    """List-row payload — omits bulky mappings for table views."""
    id: str
    name: str
    description: str = ""
    source_connector_id: str
    source_table: str
    dest_connector_id: str
    dest_table: str
    dest_schema: str = ""
    dest_database: str = ""
    compliance_acknowledged: bool = False
    interval: str
    interval_preset: str = ""
    cadence_label: str = ""
    cron: str = ""
    timezone: str = "UTC"
    sync_mode: str = "full_refresh_overwrite"
    validation_mode: str = "strict"
    schema_policy: str = "manual_review"
    backfill_new_fields: bool = False
    write_via_staging: bool = False
    priority_column: str = ""
    priority_direction: str = "desc"
    row_limit: int = 0
    date_locale: str = ""
    number_locale: str = ""
    delivery_guarantee: str = "at_least_once"
    snapshot_mode: str = ""
    allow_append_only: bool = False
    cdc_row_filter: str = ""
    multi_subnet_failover: bool = False
    source_filter: dict[str, Any] = Field(default_factory=dict)
    source_filter_recorded: bool = True
    source_filter_note: str = ""
    cursor_column: str = ""
    cursor_semantics: str = ""
    primary_key: str = ""
    cursor_value: str = ""
    source_read_mode: str = ""
    workspace_id: str = ""
    contract_id: str = ""
    require_signed_contract: bool = False
    require_reversibility: bool = False
    max_retries: int = 0
    retry_backoff_seconds: int = 60
    notify_on_failure: bool = True
    notify_on_success: bool = False
    enabled: bool
    file_wait_seconds: int = 0
    duplicate_policy: str = ""
    duplicate_policy_origin: str = ""
    in_file_dedupe: str = "block"
    dedupe_key: str = ""
    dedupe_key_equality: str = ""
    last_run_at: Optional[str] = None
    next_run_at: Optional[str] = None
    last_job_id: Optional[str] = None
    last_status: Optional[str] = None
    run_count: int = 0
    retry_at: Optional[str] = None
    retry_attempt: int = 0
    missed_window_count: int = 0
    last_missed_windows: int = 0
    catch_up_windows_left: int = 0
    running: bool = False
    created_at: str
    mapping_count: int = 0
    # Validate≡Execute stamps. Hashes only — shape_recipe stays on GET /{id}.
    approved_shape_recipe_hash: str = ""
    approved_set_hash: str = ""
    approved_decision_artifact_hash: str = ""
    approved_ddl_identity_hash: str = ""
    # A parked schedule reads as "off" from run_count and last_status alone. The
    # list row has to say a human owes it a decision, without the full finding.
    needs_approval: bool = False
    approval_id: str = ""
    approval_code: str = ""
    approval_finding: str = ""
    approvable: bool = False
    authorized: bool = False
    state: str = ""
    stalled_reason: str = ""
    connection_deleted: list[str] = Field(default_factory=list)
    # Due but not started: how late, and exactly what holds the one-writer
    # claim (schedule + job). "Next run in the past" alone was a dead end.
    overdue_seconds: int = 0
    blocked_by: dict[str, Any] = Field(default_factory=dict)
    blocked_reason: str = ""
    last_status_reason: str = ""
    last_status_code: str = ""
    last_run_id: str = ""
    current_run: Optional[dict[str, Any]] = None
    last_skip: Optional[dict[str, Any]] = None

    @classmethod
    def from_schedule(
        cls, s: PipelineSchedule, *, connector_ids: Optional[dict[str, str]] = None
    ) -> ScheduleSummaryResponse:
        from services.schedule_store import (
            claim_holder,
            describe_claim_holder,
            schedule_overdue_seconds,
        )

        full = ScheduleResponse.from_schedule(s, connector_ids=connector_ids)
        payload = full.model_dump()
        payload.pop("mappings", None)
        overdue = schedule_overdue_seconds(s)
        if overdue:
            holder = claim_holder(s)
            payload["overdue_seconds"] = overdue
            if holder:
                payload["blocked_by"] = holder
                payload["blocked_reason"] = describe_claim_holder(holder)
        req = dict(s.approval_request or {})
        open_req = str(req.get("status") or "").strip().lower() == STATUS_OPEN
        grant = dict(s.standing_authorization or {})
        payload.update(
            needs_approval=open_req,
            approval_id=str(req.get("id") or "") if open_req else "",
            approval_code=str(req.get("code") or "") if open_req else "",
            approval_finding=str(req.get("finding") or "") if open_req else "",
            approvable=bool(req.get("approvable")) if open_req else False,
            authorized=bool(grant.get("id")) and not grant.get("revoked_at"),
        )
        return cls(**{k: v for k, v in payload.items() if k in cls.model_fields})


_READ_ONLY_FIELDS: frozenset[str] | None = None


def read_only_schedule_fields() -> frozenset[str]:
    """Every field a schedule read returns: derived from the response models, so
    a field added to GET can never become an unknown-field 422 on the echo.

    A request model subtracts the fields it takes itself.
    """
    global _READ_ONLY_FIELDS
    if _READ_ONLY_FIELDS is None:
        _READ_ONLY_FIELDS = frozenset(ScheduleResponse.model_fields) | frozenset(
            ScheduleSummaryResponse.model_fields
        )
    return _READ_ONLY_FIELDS


def _echo_warnings(body: _ScheduleBody, existing: Any = None) -> list[str]:
    """Read-only fields a write carried: 422 when one tries to change an identity
    field, else one warning naming what was ignored (DW-D442 review)."""
    from services.schedule_request_fields import (
        read_only_change_refusal,
        read_only_ignored_warning,
    )

    echoed = body.echoed_read_only
    if not echoed:
        return []
    current = ScheduleResponse.from_schedule(existing).model_dump() if existing is not None else None
    refusal = read_only_change_refusal(echoed, current)
    if refusal:
        raise HTTPException(status_code=422, detail=refusal)
    return [read_only_ignored_warning(echoed)]


class NextRunsPreviewBody(BaseModel):
    interval: str = Field(default="daily", max_length=64)
    cron: str = Field(default="", max_length=256)
    timezone: str = Field(default="UTC", max_length=64)
    stored_next_run_at: str | None = Field(default=None, max_length=64)
    cadence_changed: bool = True
    enabled: bool = True
    count: int = Field(default=5, ge=1, le=10)


#: Preview calls per caller per window (10 per 10 s), shared by every worker
#: and replica through the shared limiter (Redis when REDIS_URL is set).
PREVIEW_RATE_LIMIT = 10
PREVIEW_RATE_WINDOW_SEC = 10


def _preview_caller_key(request: Request) -> str:
    """Who the preview limit counts: the authenticated principal, else the trusted client address.

    A signed-in account or an API key / service account is one caller
    whatever address it comes from (services.audit_coverage.request_principal:
    the key id for keys, the account for sessions; hashed, so no address book
    lands in the limiter store). An anonymous caller is its client address as
    the app's forwarded-for trust setting resolves it (services.client_ip:
    TRUSTED_PROXY_COUNT hops), never a header it could choose.
    """
    import hashlib

    from services.audit_coverage import request_principal
    from services.client_ip import client_ip_from_request

    who = request_principal(request)
    if who.get("actor_id"):
        digest = hashlib.sha256(f"{who['actor_type']}:{who['actor_id'].strip().lower()}".encode()).hexdigest()[:32]
        return f"schedule-preview:principal:{digest}"
    return f"schedule-preview:ip:{client_ip_from_request(request) or 'unknown'}"


@router.post("/preview")
def preview_schedule_next_runs(body: NextRunsPreviewBody, request: Request):
    # Sync on purpose: FastAPI runs it on the worker thread pool, never on the
    # event loop; next_run is milliseconds and the service caps count and time.
    """The next runs the scheduler will use for a cadence (the schedule form's preview).

    Pure computation with the scheduler's own functions: reads no schedule
    and writes nothing, so the form can never show times the beat will not use.
    Limited per caller across every worker (the form asks once per edit); a
    loop asking faster gets 429 and Retry-After.
    """
    from services.auth_state import get_auth_state
    from services.schedule_store import preview_next_runs

    allowed, retry_after = get_auth_state().rate_limit_hit(
        _preview_caller_key(request), limit=PREVIEW_RATE_LIMIT, window_sec=PREVIEW_RATE_WINDOW_SEC
    )
    if not allowed:
        raise HTTPException(
            status_code=429,
            detail="Too many schedule previews; try again in a moment.",
            headers={"Retry-After": str(max(1, int(retry_after or PREVIEW_RATE_WINDOW_SEC)))},
        )
    return preview_next_runs(
        body.interval, body.cron, body.timezone,
        stored_next_run_at=body.stored_next_run_at, cadence_changed=body.cadence_changed,
        enabled=body.enabled, count=body.count,
    )


@router.get("/intervals")
async def schedule_intervals():
    from services.schedule_store import SCHEMA_POLICIES

    return {
        "intervals": [{"id": k, "label": k.capitalize()} for k in INTERVALS],
        "sync_modes": sorted(SYNC_MODES),
        "schema_policies": sorted(SCHEMA_POLICIES),
    }


@router.get("/export/manifest")
@router.get("/export/dataflow")  # pre-rename path, kept for API and CLI clients
def export_dataflow_manifest(
    request: Request,
    format: Literal["yaml", "json"] = "yaml",
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    """Export schedules (+ contracts) visible in this workspace as a GitOps manifest.

    ``/export/manifest`` is the path the web app calls (QA r12 #4b: no old
    brand in the bundle); ``/export/dataflow`` answers the same for older clients.
    """
    from services.gitops_manifest import build_dataflow_manifest
    from services.team_store import require_workspace_isolation

    scope = tenant_scope(request, workspace_id)
    artifact = build_dataflow_manifest(
        workspace_id=scope.workspace_id,
        isolation=require_workspace_isolation(),
        workspace_filter=scope.filter,
    )
    if format == "yaml":
        return Response(
            content=dump_artifact_yaml(artifact),
            media_type="application/x-yaml",
            headers={"Content-Disposition": f"attachment; filename={PRODUCT_SLUG}.yaml"},
        )
    return artifact


def _record_gitops_scope_denial(request: Request) -> None:
    from services.audit_coverage import record_authz_denial

    record_authz_denial(
        request,
        required_permission="workspace.resource",
        effective_role=str(getattr(request.state, "effective_role", "") or "member"),
        reason="cross_workspace",
    )


@router.post("/gitops/plan")
async def gitops_plan_manifest(
    payload: dict[str, Any],
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    """Dry-run a DatawrapManifest / PipelineSchedule / DataContract YAML body."""
    from services.gitops_manifest import WorkspaceScopeError, plan_manifest

    scope = tenant_scope(request, workspace_id)
    try:
        return plan_manifest(payload, workspace_id=scope.workspace_id, workspace_filter=scope.filter)
    except WorkspaceScopeError as exc:
        _record_gitops_scope_denial(request)
        raise HTTPException(status_code=403, detail="Resource belongs to another workspace") from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.post("/gitops/apply")
async def gitops_apply_manifest(
    payload: dict[str, Any],
    request: Request,
    dry_run: bool = False,
    require_signed_contracts: bool = False,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    """Apply a GitOps manifest (create/update schedules + draft contracts).

    Contracts land as DRAFT — sign explicitly before ``require_signed_contract`` runs.
    Pass ``require_signed_contracts=true`` for CD/staging: every schedule must
    reference a SIGNED contract.
    """
    from services.gitops_manifest import WorkspaceScopeError, apply_manifest

    from services.body_id_ownership import assert_schedule_body_ids

    ws = resolve_write_workspace(request, workspace_id)
    try:
        # Off the loop, on the save pool: the ownership check reads the connector
        # and plan stores, and each schedule save may ask its source (D422).
        result = await run_schedule_save(
            apply_manifest,
            payload,
            dry_run=dry_run,
            require_signed_contracts=require_signed_contracts,
            workspace_id=ws,
            workspace_filter=tenant_scope(request, workspace_id).filter,
            # The same connector/contract/recipe ownership check as POST /schedules (SEC-5).
            authorize_schedule=functools.partial(assert_schedule_body_ids, request),
        )
    except WorkspaceScopeError as exc:
        _record_gitops_scope_denial(request)
        raise HTTPException(status_code=403, detail="Resource belongs to another workspace") from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    if any(
        item.get("error_code") == "cross_workspace"
        for item in result.get("results", [])
    ):
        _record_gitops_scope_denial(request)
        raise HTTPException(status_code=403, detail="Resource belongs to another workspace")
    rows = result.get("results") or result.get("actions") or []
    successful_schedules = [
        row for row in rows
        if row.get("kind") == "PipelineSchedule"
        and row.get("ok", True)
        and row.get("action") in {"create", "update", "unchanged"}
    ]
    created = sum(1 for row in successful_schedules if row.get("action") == "create")
    updated = sum(1 for row in successful_schedules if row.get("action") == "update")
    unchanged = sum(1 for row in successful_schedules if row.get("action") == "unchanged")
    created_count = result.get("creates")
    updated_count = result.get("updates")
    deleted_count = result.get("deletes")
    unchanged_count = result.get("unchanged")
    created_count = created_count if isinstance(created_count, int) else created
    updated_count = updated_count if isinstance(updated_count, int) else updated
    deleted_count = deleted_count if isinstance(deleted_count, int) else 0
    unchanged_count = unchanged_count if isinstance(unchanged_count, int) else unchanged
    schedule_id = successful_schedules[0].get("id") if successful_schedules else None
    record_security_event(
        "schedule.gitops.apply",
        outcome="succeeded",
        request=request,
        resource=f"schedule:{schedule_id or 'gitops'}",
        status=200,
        details={
            "created": created_count,
            "updated": updated_count,
            "deleted": deleted_count,
            "unchanged": unchanged_count,
            "dry_run": bool(dry_run),
        },
    )
    return result


class OrphanReconcileRequest(BaseModel):
    #: Dry run is the default: report what an apply would do, change nothing.
    dry_run: bool = True
    #: schedule id -> "adopt" | "disable" | "delete" | "none", or
    #: {"action": "adopt", "workspace_id": "<ws>"}.
    actions: dict[str, Any] = Field(default_factory=dict)
    #: Limit the run to these schedule ids (default: every orphan).
    schedule_ids: Optional[list[str]] = None


def _require_platform_admin(request: Request) -> str:
    """Orphans belong to no workspace: platform admins only, the denial audited."""
    from services.rbac import Permission
    from services.tenant_scope import resolve_tenant_scope
    from services.workspace_access import actor_email, require_platform_admin

    require_platform_admin(
        request,
        resolve_tenant_scope(request, ""),
        Permission.WORKSPACE_MANAGE,
        detail="Platform administrator role required",
    )
    return actor_email(request)


@router.get("/admin/orphans")
async def list_orphaned_schedules(request: Request):
    """Pipeline registrations no workspace can see (QA Snowflake D12). Platform admin."""
    import asyncio

    from services.schedule_orphans import find_orphans

    actor = _require_platform_admin(request)
    orphans = await asyncio.to_thread(find_orphans)
    record_security_event(
        "schedule.orphan.list",
        outcome="succeeded",
        request=request,
        actor=actor,
        resource="schedules:orphans",
        status=200,
        workspace_id="",
        details={"orphan_count": len(orphans), "ids": [o.id for o in orphans]},
    )
    return {"orphans": [o.to_dict() for o in orphans], "count": len(orphans)}


@router.post("/admin/orphans/reconcile")
async def reconcile_orphaned_schedules(body: OrphanReconcileRequest, request: Request):
    """Adopt, disable or delete orphaned registrations. Dry run unless asked."""
    import asyncio

    from services.schedule_orphans import reconcile_orphans

    actor = _require_platform_admin(request)
    try:
        return await asyncio.to_thread(
            reconcile_orphans,
            dry_run=body.dry_run,
            actions=body.actions,
            only_ids=body.schedule_ids,
            actor=actor,
            request=request,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.get("/", response_model=list[ScheduleSummaryResponse])
async def list_pipeline_schedules(
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    import asyncio

    scope = tenant_scope(request, workspace_id).filter
    schedules = await asyncio.to_thread(list_schedules, scope)
    # One connector read for the page, not two per row (D432 "connection deleted").
    known = await asyncio.to_thread(_visible_connector_ids)
    return [ScheduleSummaryResponse.from_schedule(s, connector_ids=known) for s in schedules]


def _visible_connector_ids() -> dict[str, str] | None:
    """Every connector a schedule can resolve (the saved store and the platform
    store the scheduler falls back to), id -> owning workspace; None when either
    is unreadable. The owner decides, as in the runner, whether it resolves."""
    try:
        from services.connector_store import list_connectors
        from services.mongodb_service import get_mongodb_service

        ids: dict[str, str] = {}
        for doc in get_mongodb_service().list_connectors():
            for key in ("_id", "id"):
                if doc.get(key):
                    ids[str(doc.get(key))] = str(doc.get("workspace_id") or "")
        # The saved store wins, as in the runner's lookup order.
        ids.update({c.id: str(c.workspace_id or "") for c in list_connectors()})
        return ids
    except Exception:  # noqa: BLE001 - unknown is not "deleted": fall back per row
        return None


@router.get("/{schedule_id}", response_model=ScheduleResponse)
async def get_pipeline_schedule(
    schedule_id: str,
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    import asyncio

    resolve_read_workspace(request, workspace_id)
    sched = await asyncio.to_thread(get_schedule, schedule_id)
    if not sched:
        raise HTTPException(status_code=404, detail="Schedule not found")
    assert_resource_workspace(request, getattr(sched, "workspace_id", "") or "")
    return ScheduleResponse.from_schedule(sched)


def _claim_warnings(sched: Any) -> list[str]:
    """Unproven engines and unrefreshable Salesforce tokens (CLM-7, CLM-13)."""
    from services.schedule_claim_warnings import schedule_claim_warnings

    return schedule_claim_warnings(
        str(getattr(sched, "source_connector_id", "") or ""),
        str(getattr(sched, "dest_connector_id", "") or ""),
    )


def _apply_interval_preset(payload: dict[str, Any]) -> None:
    """``interval_preset`` is the runner token; it wins over ``interval``, as on PATCH."""
    preset = str(payload.pop("interval_preset", "") or "").strip()
    if not preset:
        return
    from services.schedule_store import resolve_machine_interval

    try:
        payload["interval"] = resolve_machine_interval({"interval_preset": preset}, "daily")
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


def _refuse_stamp_for_other_filter(merged: dict[str, Any]) -> None:
    """422 when the sent Validate stamp approved a different row filter (DW-D442)."""
    from services.schedule_request_fields import SOURCE_FILTER_REFUSED_CODE
    from services.validate_approvals import schedule_stamp_filter_refusal

    refusal = schedule_stamp_filter_refusal(merged)
    if refusal:
        raise ApiError(422, SOURCE_FILTER_REFUSED_CODE, refusal, extra={"field": "source_filter"})


def _bind_filter_to_source(payload: dict[str, Any]) -> None:
    """Bind ``payload["source_filter"]`` to the source's own columns, or 422 by name (DW-D442)."""
    from services.schedule_filter_binding import bind_schedule_filter

    bound = bind_schedule_filter(payload)
    if bound is not None:
        payload["source_filter"] = bound


def _rebind_kept_filter(saved: dict[str, Any], data: dict[str, Any], *, store: bool = False) -> None:
    """Bind a PATCH's filter, or re-bind a kept one when the streams or the source change (D442 r8).

    A new ``source_table`` / ``source_connector_id`` is judged by its own
    catalog: the saved mappings and recorded ``source_schema`` describe the
    old table, so they do not vouch for a name unless the PATCH sends them.
    A sent filter (``store``) is stored as bound; a kept one is re-stored only
    when the new source spells it differently.
    """
    payload = {**saved, **data}
    moved = any(k in data and str(data[k] or "") != str(saved.get(k) or "")
                for k in ("source_table", "source_connector_id"))
    if moved:
        for key in ("source_schema", "mappings"):
            if key not in data:
                payload.pop(key, None)
    _bind_filter_to_source(payload)
    if store or (moved and payload.get("source_filter")
                 and payload["source_filter"] != dict(saved.get("source_filter") or {})):
        data["source_filter"] = payload["source_filter"]


@router.post("/", response_model=ScheduleResponse, status_code=201)
async def create_pipeline_schedule(
    body: ScheduleCreate,
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    ws = resolve_write_workspace(request, workspace_id)
    echo_warnings = _echo_warnings(body)
    payload = body.model_dump(exclude_none=True)
    _apply_interval_preset(payload)
    plan_mappings = bool(payload.pop("plan_mappings", False))
    if plan_mappings and "in_file_dedupe" not in body.model_fields_set:
        payload["in_file_dedupe"] = ""  # follow the plan's dedupe answer (D402)
    if ws and not payload.get("workspace_id"):
        payload["workspace_id"] = ws
    elif payload.get("workspace_id"):
        assert_resource_workspace(request, str(payload.get("workspace_id") or ""), write=True)
    for key in ("dest_schema", "dest_database"):
        payload[key] = str(payload.get(key) or "").strip()
    from services.body_id_ownership import assert_schedule_body_ids

    await asyncio.to_thread(assert_schedule_body_ids, request, payload)  # before the key probe reads any catalog
    warnings: list[str] = list(echo_warnings)
    from services.schedule_decision_stamp import drop_unrecorded_stamp

    await asyncio.to_thread(_refuse_stamp_for_other_filter, payload)
    await asyncio.to_thread(_bind_filter_to_source, payload)
    # SEC-APPROVAL-1 P3: a stamp is kept only when a real Validate approved these rows.
    dropped = await asyncio.to_thread(drop_unrecorded_stamp, payload)
    if dropped:
        warnings.append(dropped)
    from services.schedule_mapping_contract import persisted_mapping_rows

    if plan_mappings and not persisted_mapping_rows(payload.get("mappings")):
        # QA batch 1: the Schedules page saved cadence only, and Run now then
        # had no mappings. Plan the route as Studio does; refuse, unsaved,
        # when the plan would not run.
        from services.schedule_planning import SchedulePlanRefused, plan_schedule_route

        try:
            planned = await asyncio.to_thread(plan_schedule_route, payload)
        except SchedulePlanRefused as exc:
            raise HTTPException(
                status_code=422,
                detail={"message": str(exc), "blockers": exc.blockers[:8]},
            ) from exc
        payload.update(planned)
    # The key probe may read the source catalog (bounded 8 s): off the event loop.
    await asyncio.to_thread(_assert_upsert_key, payload)
    from services.reversibility_schedule import schedule_reversibility_block

    reversible = schedule_reversibility_block(payload)
    if reversible:
        raise HTTPException(status_code=422, detail=reversible)
    try:
        payload.update(_acknowledgment_fields(request, payload))
        # Off the event loop: the save may ask the source server (D422 review H2).
        sched = await run_schedule_save(
            create_schedule,
            payload,
            # Only an explicit enabled:true is a request to arm (QA SC7); an
            # omitted flag saves an unmapped schedule as a draft and says so.
            refuse_empty_enable="enabled" in body.model_fields_set and body.enabled,
            refuse_unrunnable_mappings=True,
            warnings=warnings,
        )
    except ApiError:
        raise
    except PermissionError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except ProcedureSourceError as exc:
        # QA C3: a query/procedure the schedule cannot honour (unknown mode
        # word, callable word with no statement) is the request's fault.
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    record_schedule_created(sched, request=request)
    audit_schedule_acknowledgment(sched, request=request, via="rest")
    warnings.extend(_claim_warnings(sched))
    return ScheduleResponse.from_schedule(sched, warnings=warnings)


@router.put("/{schedule_id}", response_model=ScheduleResponse)
@router.patch("/{schedule_id}", response_model=ScheduleResponse)
async def patch_pipeline_schedule(
    schedule_id: str,
    body: ScheduleUpdate,
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    resolve_write_workspace(request, workspace_id)
    existing = get_schedule(schedule_id)
    if not existing:
        raise HTTPException(status_code=404, detail="Schedule not found")
    assert_resource_workspace(request, getattr(existing, "workspace_id", "") or "", write=True)
    echo_warnings = await asyncio.to_thread(_echo_warnings, body, existing)
    data = {k: v for k, v in body.model_dump().items() if v is not None}
    # A PATCH must not re-home a schedule into another workspace.
    data.pop("workspace_id", None)
    for key in ("dest_schema", "dest_database"):
        if key in data:
            data[key] = str(data[key] or "").strip()
    if (
        body.echoed_read_only.get("source_filter_recorded") is False
        and data.get("source_filter") == dict(existing.source_filter or {})
    ):
        # A GET of an unrecorded pipeline sent back unchanged: its filter was
        # echoed, not stated, so the "not recorded" flag stays (DW-D442).
        data.pop("source_filter", None)
    if not data:
        return ScheduleResponse.from_schedule(existing, warnings=echo_warnings)
    from services.body_id_ownership import assert_schedule_body_ids

    await asyncio.to_thread(assert_schedule_body_ids, request, data)  # review 3, body routes
    if {"sync_mode", "primary_key", "stream_contracts", "source_table", "source_connector_id"} & set(data):
        await asyncio.to_thread(_assert_upsert_key, {**existing.to_dict(), **data})
    warnings: list[str] = list(echo_warnings)
    from services.schedule_decision_stamp import drop_unrecorded_stamp

    if "approved_decision_artifact_hash" in data:
        await asyncio.to_thread(_refuse_stamp_for_other_filter, {**existing.to_dict(), **data})
    if data.get("source_filter") and data["source_filter"] != dict(existing.source_filter or {}):
        await asyncio.to_thread(_rebind_kept_filter, existing.to_dict(), data, store=True)
    elif {"stream_contracts", "source_table", "source_connector_id"} & set(data) and (
        data.get("source_filter") or existing.source_filter
    ):
        # Rounds 7-8: the kept filter applies to every stream now selected and to a
        # new source table, bound to its spelling (422 names one without it).
        await asyncio.to_thread(_rebind_kept_filter, existing.to_dict(), data)
    # SEC-APPROVAL-1 P3: a stamp is kept only when a real Validate approved these rows.
    dropped = await asyncio.to_thread(drop_unrecorded_stamp, data, existing.to_dict())
    if dropped:
        warnings.append(dropped)
    try:
        if "compliance_acknowledged" in data or (
            {"acknowledgment_actor", "acknowledgment_reason"} & set(data)
            and existing.compliance_acknowledged
        ):
            data.setdefault("compliance_acknowledged", bool(existing.compliance_acknowledged))
            data.update(_acknowledgment_fields(request, data, previous=existing))
        else:
            data.pop("acknowledgment_actor", None)
            data.pop("acknowledgment_reason", None)
        from services.reversibility_schedule import schedule_reversibility_block

        reversible = schedule_reversibility_block({**existing.to_dict(), **data})
        if reversible:
            raise HTTPException(status_code=422, detail=reversible)
        updated = await run_schedule_save(
            update_schedule, schedule_id, data, warnings=warnings, refuse_unrunnable_mappings=True
        )
    except ApiError:
        raise
    except PermissionError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except ProcedureSourceError as exc:
        # QA C3: a query/procedure the schedule cannot honour (unknown mode
        # word, callable word with no statement) is the request's fault.
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    if not updated:
        raise HTTPException(status_code=404, detail="Schedule not found")
    record_security_event(
        "schedule.definition.update",
        outcome="succeeded",
        request=request,
        resource=f"schedule:{updated.id}",
        status=200,
        details={
            "id": updated.id,
            "source_connector_id": updated.source_connector_id,
            "source_table": updated.source_table,
            "dest_connector_id": updated.dest_connector_id,
            "dest_table": updated.dest_table,
            "sync_mode": updated.sync_mode,
            "enabled": bool(updated.enabled),
            "dest_schema": updated.dest_schema,
            "dest_database": updated.dest_database,
        },
    )
    if updated.compliance_acknowledged and (
        updated.acknowledgment_at != existing.acknowledgment_at
    ):
        audit_schedule_acknowledgment(updated, request=request, via="rest")
    warnings.extend(_claim_warnings(updated))
    return ScheduleResponse.from_schedule(updated, warnings=warnings)


@router.get("/{schedule_id}/export")
def export_pipeline_schedule(
    schedule_id: str,
    request: Request,
    format: Literal["yaml", "json"] = "yaml",
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    """Export a schedule as a versionable YAML/JSON artifact for GitOps."""
    from services.gitops_manifest import schedule_artifact

    resolve_read_workspace(request, workspace_id)
    sched = _bound_schedule(request, schedule_id)
    artifact = schedule_artifact(sched)
    if format == "yaml":
        return Response(
            content=dump_artifact_yaml(artifact),
            media_type="application/x-yaml",
            headers={"Content-Disposition": f"attachment; filename=schedule-{schedule_id}.yaml"},
        )
    return artifact


@router.get("/{schedule_id}/notifications")
async def list_schedule_notifications(
    schedule_id: str,
    request: Request,
    limit: int = 50,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    """Alert deliveries for this schedule's runs, newest first (QA SC9).

    Includes runs refused before a job existed. Records carry no URL, secret
    or payload.
    """
    import asyncio

    from services.notification_delivery_log import list_deliveries

    resolve_read_workspace(request, workspace_id)
    sched = _bound_schedule(request, schedule_id)
    rows = await asyncio.to_thread(
        list_deliveries,
        workspace_id=getattr(sched, "workspace_id", "") or "",
        schedule_id=schedule_id,
        limit=limit,
    )
    return {"schedule_id": schedule_id, "deliveries": rows}


@router.post("/import", response_model=ScheduleResponse, status_code=201)
async def import_pipeline_schedule(
    payload: dict[str, Any],
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    """Import a PipelineSchedule GitOps artifact (create or replace by id)."""
    from services.gitops_manifest import apply_manifest

    ws = resolve_write_workspace(request, workspace_id)
    if ws:
        # Bind the imported spec to the caller's workspace so a pasted YAML
        # cannot land in another tenant.
        spec = payload.get("spec") if isinstance(payload.get("spec"), dict) else payload
        if isinstance(spec, dict):
            spec["workspace_id"] = ws
    from services.body_id_ownership import assert_schedule_body_ids
    from services.gitops_manifest import WorkspaceScopeError

    try:
        # Off the loop, on the save pool: the ownership check reads the connector
        # and plan stores, and each schedule save may ask its source (D422).
        result = await run_schedule_save(
            apply_manifest,
            payload,
            dry_run=False,
            workspace_id=ws,
            workspace_filter=tenant_scope(request, workspace_id).filter,
            # The same connector/contract/recipe ownership check as POST /schedules (SEC-5).
            authorize_schedule=functools.partial(assert_schedule_body_ids, request),
        )
    except WorkspaceScopeError as exc:
        _record_gitops_scope_denial(request)
        raise HTTPException(status_code=403, detail="Resource belongs to another workspace") from exc
    rows = result.get("results") or []
    sched_row = next((r for r in rows if r.get("kind") == "PipelineSchedule" and r.get("ok")), None)
    if not sched_row:
        err = next((r.get("error") for r in rows if r.get("error")), None)
        raise HTTPException(status_code=400, detail=err or "Could not import PipelineSchedule")
    sched = get_schedule(str(sched_row.get("id") or ""))
    if not sched:
        raise HTTPException(status_code=500, detail="Schedule imported but not readable")
    assert_resource_workspace(request, getattr(sched, "workspace_id", "") or "", write=True)
    record_security_event(
        "schedule.definition.import",
        outcome="succeeded",
        request=request,
        resource=f"schedule:{sched.id}",
        status=201,
        details={
            "id": sched.id,
            "source_connector_id": sched.source_connector_id,
            "source_table": sched.source_table,
            "dest_connector_id": sched.dest_connector_id,
            "dest_table": sched.dest_table,
            "sync_mode": sched.sync_mode,
            "enabled": bool(sched.enabled),
        },
    )
    return ScheduleResponse.from_schedule(sched)

@router.delete("/{schedule_id}")
async def remove_pipeline_schedule(
    schedule_id: str,
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    resolve_write_workspace(request, workspace_id)
    sched = _bound_schedule(request, schedule_id, write=True)
    capture = release_schedule_cdc_capture(sched)
    if not delete_schedule(schedule_id):
        raise HTTPException(status_code=404, detail="Schedule not found")
    record_schedule_deleted(sched, request=request)
    return {"success": True, "capture_release": capture}


@router.get("/{schedule_id}/history")
async def get_pipeline_history(
    schedule_id: str,
    request: Request,
    limit: int = 25,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    """Return the run records, most recent first: open, finished and skipped.

    Each record carries ``run_id``, ``status``, ``reason``, ``reason_code`` and
    its persisted ``transitions``. Legacy rows are filled on read.
    """
    from services.schedule_run_lifecycle import derive_status, run_view

    resolve_read_workspace(request, workspace_id)
    sched = _bound_schedule(request, schedule_id)
    rows = [run_view(r, i) for i, r in enumerate(sched.run_history or [])]
    history = list(reversed(rows))[: max(1, min(limit, 100))]
    return {"schedule_id": schedule_id, "runs": history, "status": derive_status(sched)}


def _flat_schema_map(raw: Any) -> dict[str, str]:
    if not isinstance(raw, dict):
        return {}
    nested = raw.get("columns")
    if isinstance(nested, dict):
        raw = nested
    return {
        str(k): str(v)
        for k, v in raw.items()
        if not str(k).startswith("_") and not isinstance(v, (dict, list))
    }


def _probe_source_schema_timed(endpoint, seconds: float = 12.0) -> dict[str, Any]:
    """Live introspect with a hard ceiling so Accept cannot spin on a warehouse.

    The ceiling holds: ``with ThreadPoolExecutor`` waited for the probe on exit,
    so a silent warehouse held the request well past 12 s, and every such
    probe kept a thread (D447 review). A probe abandoned at the deadline is
    bounded per workspace.
    """
    import contextvars

    from services.platform_capacity import bounded_scope, raise_unless_finished, run_bounded
    from services.schedule_runner import probe_schedule_source_schema

    # The request's workspace binding goes with the probe (follow-up review 5, H1).
    ctx = contextvars.copy_context()
    result = run_bounded(
        "schedule-accept-probe", lambda: ctx.run(probe_schedule_source_schema, endpoint),
        seconds=seconds, limit=2, scope=bounded_scope(),
    )
    return raise_unless_finished(
        result,
        what="this source schema check",
        slow=(
            "The source did not answer in time. Accept records the shape "
            "this finding already compared — a sleeping warehouse cannot "
            "block that."
        ),
    ) or {}


@router.post("/{schedule_id}/accept-source-schema")
async def accept_source_schema(
    schedule_id: str,
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    """Record the source's current shape as this schedule's baseline.

    A run refused for source drift is a finding, not a verdict: the operator has
    to be able to look at what changed and say whether the mapping still holds.
    Without this the refusal had no exit — the message asked for a review that no
    control performed, which is the dead end this product exists to remove.

    Deliberately explicit. Re-baselining is the operator asserting the change is
    understood, so it is never done for them by a retry.

    The shape that parked the run is preferred over a second live introspect.
    Re-probing Snowflake while the warehouse is asleep is what made Accept hang
    with no error. A same-spelling ``narrow_type`` (TIMESTAMP_NTZ →
    TIMESTAMP_NTZ) uses the remembered baseline — there is nothing new to read.
    """
    from datetime import datetime, timezone

    from services.schema_drift import is_same_declaration_narrow
    from services.schedule_approvals import resolve_plan_change
    from services.schedule_runner import (
        _apply_callable_schedule_source,
        _endpoint_from_connector,
        _resolve_connector,
    )
    from services.source_schema_memory import fingerprint_source

    resolve_write_workspace(request, workspace_id)
    sched = _bound_schedule(request, schedule_id, write=True)
    open_req = sched.approval_request if isinstance(sched.approval_request, dict) else {}
    evidence = (
        dict(open_req.get("evidence") or {})
        if str(open_req.get("status") or "") == STATUS_OPEN
        else {}
    )

    schema = _flat_schema_map(evidence.get("current_schema"))
    columns = [str(c) for c in (evidence.get("current_columns") or schema.keys()) if str(c).strip()]
    source = "finding"

    if not schema and is_same_declaration_narrow(evidence.get("breaking")):
        schema = _flat_schema_map(getattr(sched, "source_schema", None) or {})
        columns = list(schema.keys())
        source = "unchanged-declaration"

    if not schema:
        src = _resolve_connector(sched.source_connector_id)
        if not src:
            raise HTTPException(
                status_code=400,
                detail=(
                    "Source connector is unavailable — cannot read the current "
                    "schema. Open Map once the connector answers, or retry Accept."
                ),
            )
        try:
            endpoint = _endpoint_from_connector(src, sched.source_table)
            _apply_callable_schedule_source(endpoint, sched)
            info = _probe_source_schema_timed(endpoint)
        except TimeoutError as exc:
            raise classified_http_exception(
                exc, side="source", phase="introspect", status_code=504, event="schedules.accept_source_schema.timeout"
            ) from exc
        except Exception as exc:
            raise classified_http_exception(
                exc, side="source", phase="introspect", status_code=502, event="schedules.accept_source_schema.failed"
            ) from exc
        schema = _flat_schema_map(info.get("schema"))
        columns = [str(c) for c in (info.get("columns") or schema.keys())]
        source = "live-probe"

    if not schema:
        raise HTTPException(
            status_code=502,
            detail="Source returned no schema — nothing to record as a baseline.",
        )
    fingerprint = fingerprint_source(columns or list(schema.keys()), schema)
    pk = [
        str(p).strip()
        for p in (evidence.get("current_primary_key") or getattr(sched, "source_primary_key", None) or [])
        if str(p).strip()
    ]
    from services.schedule_store import has_open_approval

    had_open = has_open_approval(sched)
    updated = await run_schedule_save(
        update_schedule,
        schedule_id,
        {
            "source_schema": schema,
            "source_schema_fingerprint": fingerprint,
            "source_schema_observed_at": datetime.now(timezone.utc).isoformat(),
            "source_primary_key": pk,
        },
    )
    if not updated:
        raise HTTPException(status_code=404, detail="Schedule not found")

    user = getattr(request.state, "user", None) or {}
    actor = str(user.get("email") or user.get("name") or "").strip() or "operator"
    closed = await run_schedule_save(
        resolve_plan_change,
        schedule_id,
        actor=actor,
        reason="Accepted the source's current shape as this schedule's baseline.",
    )
    if not closed and had_open:
        # The baseline write can already release the finding itself.
        after = get_schedule(schedule_id)
        closed = after is not None and not has_open_approval(after)

    return {
        "success": True,
        "schedule_id": schedule_id,
        "source_schema_fingerprint": fingerprint,
        "columns": len(schema),
        "recorded_from": source,
        "approval_closed": bool(closed),
        "message": (
            f"Baseline updated to the source's current shape ({len(schema)} columns). "
            + (
                "The parked finding is closed — the next run compares against this."
                if closed
                else "The next run compares against this."
            )
        ),
    }


class ScheduleRecipeUpgrade(BaseModel):
    """Explicit recipe-version upgrade for a bound schedule (B3).

    ``expected_from_version`` is optimistic concurrency: the operator
    reviewed a preview at version N — if another operator re-pinned the
    schedule to something else since, the upgrade refuses with 409.
    ``expected_diff_hash`` binds the upgrade to the exact diff hash the
    preview returned, refusing a stale review after further recipe edits.
    """

    target_version: int = Field(ge=1)
    expected_from_version: Optional[int] = Field(default=None, ge=1)
    expected_diff_hash: Optional[str] = None


@router.post("/{schedule_id}/transform-recipe/upgrade")
def upgrade_schedule_recipe(
    schedule_id: str,
    body: ScheduleRecipeUpgrade,
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    """Re-pin a schedule's transform recipe to a newer version — explicit.

    The companion GET preview is ``POST /transform-library/{id}/
    upgrade-preview``: this call applies the re-pin the operator already
    reviewed, re-resolving the compiled shape_recipe at the target version
    so the bound steps always match the binding they claim. Pin mode is
    forced — a follow-latest schedule upgrades by editing its mode, not
    this endpoint.
    """
    resolve_write_workspace(request, workspace_id)
    existing = get_schedule(schedule_id)
    if not existing:
        raise HTTPException(status_code=404, detail="Schedule not found")
    assert_resource_workspace(request, getattr(existing, "workspace_id", "") or "", write=True)
    recipe_id = str(getattr(existing, "transform_recipe_id", "") or "").strip()
    if not recipe_id:
        raise HTTPException(
            status_code=409,
            detail="Schedule has no transform recipe binding to upgrade",
        )
    from_version = int(getattr(existing, "transform_recipe_version", 0) or 0)
    if (
        body.expected_from_version is not None
        and int(body.expected_from_version) != from_version
    ):
        raise HTTPException(
            status_code=409,
            detail=(
                f"Schedule binding moved: expected pinned version "
                f"{int(body.expected_from_version)}, currently {from_version}. "
                "Re-run upgrade-preview before re-pinning."
            ),
        )

    from services.transform_library import (
        get_transform_library,
        recipe_diff_hash,
        recipe_step_diff,
    )

    store = get_transform_library()
    ws = getattr(existing, "workspace_id", "") or ""
    old = store.get(recipe_id, workspace_id=ws or None, version=from_version)
    new = store.get(
        recipe_id, workspace_id=ws or None, version=body.target_version
    )
    if new is None:
        raise HTTPException(
            status_code=404,
            detail=(
                f"Transform recipe {recipe_id} version "
                f"{body.target_version} not found"
            ),
        )
    step_diff = (
        recipe_step_diff(
            [st.to_dict() for st in old.steps],
            [st.to_dict() for st in new.steps],
        )
        if old is not None
        else []
    )
    if body.expected_diff_hash:
        actual_hash = recipe_diff_hash(
            recipe_id, from_version, int(body.target_version), step_diff
        )
        if actual_hash != body.expected_diff_hash.strip():
            raise HTTPException(
                status_code=409,
                detail=(
                    "Stale preview: the recipe or binding changed after "
                    "the preview was taken. Re-run upgrade-preview before "
                    "re-pinning."
                ),
            )
    is_rollback = int(body.target_version) < from_version
    try:
        updated = update_schedule(
            schedule_id,
            {
                "transform_recipe_id": recipe_id,
                "transform_recipe_version": int(body.target_version),
                "transform_recipe_version_mode": "pin",
            },
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    if not updated:
        raise HTTPException(status_code=404, detail="Schedule not found")
    record_security_event(
        "schedule.recipe.upgrade",
        outcome="succeeded",
        request=request,
        resource=f"schedule:{updated.id}",
        status=200,
        details={
            "recipe_id": recipe_id,
            "from_version": from_version,
            "to_version": int(body.target_version),
            "rollback": is_rollback,
        },
    )
    return {
        "schedule_id": schedule_id,
        "recipe_id": recipe_id,
        "from_version": from_version,
        "to_version": int(body.target_version),
        "rollback": is_rollback,
        "bound_version": int(
            getattr(updated, "transform_recipe_version", 0) or 0
        ),
        "step_diff": step_diff,
    }


@router.post("/{schedule_id}/sync")
async def sync_pipeline(
    schedule_id: str,
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    """Stage Sync now or a full re-sync of a schedule's signed contract."""
    from services.schedule_store import assert_schedule_run_allowed
    from services.sync_now import SyncNowRefused, prepare_sync

    resolve_write_workspace(request, workspace_id)
    sched = _bound_schedule(request, schedule_id, write=True)
    try:
        assert_schedule_run_allowed(sched)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    try:
        raw = await request.json()
    except Exception:
        raw = {}
    if not isinstance(raw, dict):
        raw = {}
    mode = str(raw.get("mode") or "sync")
    parent = {
        "sync_mode": getattr(sched, "sync_mode", "") or "",
        "primary_key": getattr(sched, "primary_key", "") or "",
        "mappings": list(getattr(sched, "mappings", None) or []),
        "stream_contracts": list(getattr(sched, "stream_contracts", None) or []),
        "schema_policy": getattr(sched, "schema_policy", "") or "",
        "contract_id": getattr(sched, "contract_id", "") or "",
    }
    try:
        return prepare_sync(
            mode=mode,
            parent_request=parent,
            parent_id=schedule_id,
            schedule_id=schedule_id,
            source_connected=True,
            destination_connected=True,
            connectivity_checked=False,
        )
    except SyncNowRefused as exc:
        raise HTTPException(status_code=409, detail={"error": str(exc), **exc.details}) from exc


@router.post("/{schedule_id}/plan-mappings", response_model=ScheduleResponse)
async def plan_schedule_mappings(
    schedule_id: str,
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    """Plan a mapping-less schedule's route server-side and arm it (QA batch 1).

    The same plan Transfer Studio and the Pilot run (live schemas, mapping,
    Validate). A plan that does not clear Execute changes nothing (422).
    """
    from services.schedule_mapping_contract import persisted_mapping_rows
    from services.schedule_planning import SchedulePlanRefused, plan_schedule_route

    resolve_write_workspace(request, workspace_id)
    sched = _bound_schedule(request, schedule_id, write=True)
    if persisted_mapping_rows(sched.mappings):
        raise HTTPException(
            status_code=409,
            detail="This schedule already has mappings; edit them in Transfer Studio.",
        )
    try:
        planned = await asyncio.to_thread(plan_schedule_route, sched.to_dict())
    except SchedulePlanRefused as exc:
        raise HTTPException(
            status_code=422, detail={"message": str(exc), "blockers": exc.blockers[:8]},
        ) from exc
    # The same checks and record as a PATCH of these fields (QA review Q5); the
    # plan does not change whether the schedule is enabled.
    merged = {**sched.to_dict(), **planned}
    await asyncio.to_thread(_assert_upsert_key, merged)
    from services.reversibility_schedule import schedule_reversibility_block

    reversible = schedule_reversibility_block(merged)
    if reversible:
        raise HTTPException(status_code=422, detail=reversible)
    try:
        updated = await run_schedule_save(
            update_schedule, schedule_id, planned, refuse_unrunnable_mappings=True
        )
    except ApiError:
        raise
    except PermissionError as exc:  # as PATCH: a refused write is 403, not 500
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    if not updated:
        raise HTTPException(status_code=404, detail="Schedule not found")
    record_security_event(
        "schedule.definition.update",
        outcome="succeeded",
        request=request,
        resource=f"schedule:{updated.id}",
        status=200,
        details={
            "id": updated.id,
            "source_connector_id": updated.source_connector_id,
            "source_table": updated.source_table,
            "dest_connector_id": updated.dest_connector_id,
            "dest_table": updated.dest_table,
            "sync_mode": updated.sync_mode,
            "enabled": bool(updated.enabled),
            "dest_schema": updated.dest_schema,
            "dest_database": updated.dest_database,
            "via": "plan-mappings",
        },
    )
    return ScheduleResponse.from_schedule(updated)


@router.post("/{schedule_id}/run")
async def run_pipeline_now(
    schedule_id: str,
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    """Trigger an immediate run (does not change the regular cadence).

    Paused / disabled is a cadence switch, not a Run now refusal. A paused
    schedule still has connectors — collapsing that skip into "check
    connectors" sent operators to Test on healthy Snowflake rows.
    """
    from services.schedule_store import assert_schedule_run_allowed
    from ..services.schedule_runner import ScheduleStartError, _run_schedule

    resolve_write_workspace(request, workspace_id)
    sched = _bound_schedule(request, schedule_id, write=True)
    from services.schedule_mapping_contract import persisted_mapping_rows

    if not persisted_mapping_rows(sched.mappings):
        # Refused before any job: say why and the way out (QA batch 1).
        from services.schedule_planning import NO_MAPPINGS_RUN_REFUSAL

        raise HTTPException(status_code=409, detail=NO_MAPPINGS_RUN_REFUSAL)
    try:
        assert_schedule_run_allowed(sched)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    try:
        user = getattr(request.state, "user", None) or {}
        actor = (
            str(user.get("email") or user.get("name") or "").strip()
            or str(request.headers.get("X-Actor") or "").strip()
        )
        job_id = _run_schedule(
            schedule_id,
            manual=True,
            triggered_by=actor or "run-now",
        )
    except ApiError:
        raise
    except PermissionError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except ScheduleStartError as exc:
        raise HTTPException(
            status_code=exc.http_status, detail=str(exc), headers=exc.headers
        ) from exc
    if not job_id:
        raise HTTPException(
            status_code=400,
            detail=(
                "Could not start this schedule. Open the schedule for the parked "
                "finding, or confirm the source and destination connectors still resolve."
            ),
        )
    updated = get_schedule(schedule_id)
    return {"success": True, "job_id": job_id, "schedule": ScheduleResponse.from_schedule(updated)}


class RecoverDestinationRequest(BaseModel):
    #: ``rebaseline`` accepts the destination as it is now (or its removal);
    #: ``rebuild`` reloads it from the source with a full re-sync. Both are
    #: required, and checked after the schedule's workspace: another
    #: workspace's caller is refused 403/404 before the body is judged.
    action: str = Field(default="", max_length=32)
    reason: str = Field(default="", max_length=2000)
    #: Return the plan (what it does to the destination) and change nothing.
    dry_run: bool = False
    #: Required when a rebuild replaces the table (no key to upsert on).
    confirm_replace: bool = False


@router.post("/{schedule_id}/recover")
async def recover_schedule_destination_route(
    schedule_id: str,
    body: RecoverDestinationRequest,
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    """Recover a destination that changed under this schedule, then re-arm it (QA C9).

    The finding a dropped / externally changed append destination parks on is
    answered here, audited with the operator and reason. MCP
    ``recover_schedule_destination`` confirms through this same handler.
    """
    import asyncio

    from services.schedule_recovery import (
        ScheduleRecoveryRefused,
        recover_schedule_destination,
    )

    resolve_write_workspace(request, workspace_id)
    _bound_schedule(request, schedule_id, write=True)
    required = ("action",) if body.dry_run else ("action", "reason")
    missing = [k for k in required if not str(getattr(body, k) or "").strip()]
    if missing:
        raise HTTPException(
            status_code=422,
            detail=f"{' and '.join(missing)} required: action is rebaseline or rebuild; "
            "the reason is audited.",
        )
    from ..services.schedule_runner import ScheduleStartError

    actor = "" if body.dry_run else _decider(request)
    try:
        result = await asyncio.to_thread(
            recover_schedule_destination,
            schedule_id,
            action=body.action,
            actor=actor,
            reason=body.reason,
            dry_run=body.dry_run,
            confirm_replace=body.confirm_replace,
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ScheduleRecoveryRefused as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ScheduleStartError as exc:
        # The rebuild could not start; the finding stays open (audited as failed).
        raise HTTPException(
            status_code=exc.http_status, detail=str(exc), headers=exc.headers
        ) from exc
    except PermissionError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except ApiError:
        raise
    sched = result.pop("schedule", None) or get_schedule(schedule_id)
    return {
        "success": True,
        **result,
        "schedule": ScheduleResponse.from_schedule(sched) if sched else None,
    }


class CatchUpRequest(BaseModel):
    #: How many overdue cadence windows to replay as individual runs.
    #: 0 = every outstanding window, still capped (server-side) per request.
    windows: int = Field(default=0, ge=0, le=24)


@router.post("/{schedule_id}/catch-up")
async def request_schedule_catch_up(
    schedule_id: str,
    request: Request,
    body: CatchUpRequest | None = None,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    """Replay missed cadence windows — operator-approved, bounded, audited.

    An outage or a long-running window leaves skipped slots counted on the
    schedule but never replayed; for schedules where each window is a distinct
    batch (e.g. daily file drops) that is a real coverage gap. This queues up
    to 24 runs — one per missed window, oldest first — each tagged ``catch_up``
    in run history. The claim path still serializes them: one writer at a time.
    """
    from services.schedule_store import (
        CATCH_UP_WINDOW_CAP,
        request_schedule_catch_up as _queue_catch_up,
    )

    resolve_write_workspace(request, workspace_id)
    _bound_schedule(request, schedule_id, write=True)
    updated, queued = _queue_catch_up(schedule_id, (body.windows if body else 0))
    if updated is None:
        raise HTTPException(status_code=404, detail="Schedule not found")
    return {
        "success": True,
        "windows_queued": queued,
        "cap": CATCH_UP_WINDOW_CAP,
        "schedule": ScheduleResponse.from_schedule(updated),
    }


# --- Autopilot: the approval inbox -------------------------------------------
#
# A scheduled run that a gate refuses used to record one more failed run and fail
# identically on every later beat. It now parks on a single durable finding that a
# human can decide, and a decision can optionally mint a scoped, expiring,
# hash-bound standing authorization so later runs of the *same plan* proceed
# unattended. Nothing here weakens execution: preflight, the destination reread
# and Gate-8 reconciliation still decide whether a run is green.


class ApprovalDecision(BaseModel):
    reason: str = Field(..., min_length=8, max_length=1000)
    #: Attestations the operator is making. Only those the finding asked for are
    #: honoured; a scope with nothing signed behind it is refused.
    compliance: bool = False
    schema_drift: bool = False
    fk_risk: bool = False
    #: False approves this run only. True delegates the same signature to future
    #: runs of the identical plan, and needs ``schedule.authorize``.
    grant_standing: bool = False
    expires_in_days: int = Field(default=30, ge=1, le=90)
    scopes: Optional[list[str]] = None


class RejectDecision(BaseModel):
    reason: str = Field(..., min_length=8, max_length=1000)
    #: Leave the schedule paused (default) rather than let the next beat re-raise
    #: the same refusal.
    disable: bool = True


class AuthorizationGrant(BaseModel):
    reason: str = Field(..., min_length=8, max_length=1000)
    scopes: list[str] = Field(..., min_length=1)
    compliance: bool = False
    schema_drift: bool = False
    fk_risk: bool = False
    expires_in_days: int = Field(default=30, ge=1, le=90)


def _decider(request: Request, *, authorize: bool = False) -> str:
    """The named human behind this decision, or 403.

    The actor is taken from the verified session whenever there is one, never from
    the body: an audit trail the client names itself is not an audit trail. A
    signed-in operator therefore decides without naming themselves twice, and the
    role on that identity is still enforced. Only when no identity was verified —
    a single-operator deployment with enforcement off — may the caller name
    themselves through the ``X-Actor`` header.
    """
    from services.effective_role import (
        effective_permissions,
        workspace_id_from_request_headers,
    )
    from services.rbac import Permission
    from src.services import auth_service

    user = getattr(request.state, "user", None) or {}
    needed = Permission.SCHEDULE_AUTHORIZE if authorize else Permission.SCHEDULE_MANAGE
    if user:
        granted = effective_permissions(user, workspace_id_from_request_headers(request.headers))
        if needed not in granted:
            raise HTTPException(status_code=403, detail=f"Permission denied: {needed}")
        actor = str(user.get("email") or user.get("name") or "").strip()
        if len(actor) >= MIN_ACTOR_LEN:
            return actor
    if not auth_service.auth_required():
        actor = str(request.headers.get("X-Actor") or "").strip()
        if len(actor) >= MIN_ACTOR_LEN:
            return actor
        raise HTTPException(
            status_code=400,
            detail=(
                "X-Actor must name the person making this decision "
                f"(at least {MIN_ACTOR_LEN} characters)."
            ),
        )
    raise HTTPException(status_code=403, detail=f"Permission denied: {needed}")


@router.get("/approvals/open")
async def list_open_approvals(
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    """Every schedule currently parked on a decision, newest first.

    The tenant comes from the same header every other schedule route reads. As a
    plain argument it was a query parameter no caller sends, so the scope
    resolved empty and the inbox listed schedules — with their connector ids —
    from every workspace the operator was not looking at.
    """
    import asyncio

    from services.schedule_approvals import open_approvals

    scope = tenant_scope(request, workspace_id).filter
    items = await asyncio.to_thread(open_approvals, workspace_filter=scope)
    return {"count": len(items), "approvals": items}


@router.get("/{schedule_id}/approval")
async def get_schedule_approval(schedule_id: str, request: Request):
    """This schedule's open finding and its standing authorization, if any."""
    sched = get_schedule(schedule_id)
    if not sched:
        raise HTTPException(status_code=404, detail="Schedule not found")
    assert_resource_workspace(request, sched.workspace_id or "")
    return {
        "schedule_id": schedule_id,
        "approval": dict(sched.approval_request or {}),
        "authorization": dict(sched.standing_authorization or {}),
    }


@router.post("/{schedule_id}/approvals/{approval_id}/approve")
async def approve_schedule_finding(
    schedule_id: str,
    approval_id: str,
    payload: ApprovalDecision,
    request: Request,
):
    """Approve one finding, and optionally delegate it to future identical runs."""
    from services.schedule_approvals import (
        AuthorizationRefused,
        approve_request,
    )

    actor = _decider(request, authorize=bool(payload.grant_standing))
    sched = get_schedule(schedule_id)
    if not sched:
        raise HTTPException(status_code=404, detail="Schedule not found")
    assert_resource_workspace(request, sched.workspace_id or "", write=True)
    try:
        # Off the event loop: approving can re-arm a CDC route and ask its source (D422).
        result = await run_schedule_save(
            approve_request,
            schedule_id,
            approval_id,
            actor=actor,
            reason=payload.reason,
            acknowledgments={
                "compliance": payload.compliance,
                "schema_drift": payload.schema_drift,
                "fk_risk": payload.fk_risk,
            },
            scopes=payload.scopes,
            grant_standing=payload.grant_standing,
            expires_in_days=payload.expires_in_days,
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except AuthorizationRefused as exc:
        # A refused delegation writes nothing, so the schedule is never left
        # half-approved.
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return {
        "success": True,
        "approval": result["approval"],
        "authorization": result["authorization"],
        "schedule": ScheduleResponse.from_schedule(result["schedule"]),
    }


@router.post("/{schedule_id}/approvals/{approval_id}/reject")
async def reject_schedule_finding(
    schedule_id: str,
    approval_id: str,
    payload: RejectDecision,
    request: Request,
):
    """Reject a finding; the schedule is paused rather than left to re-refuse."""
    from services.schedule_approvals import reject_request

    actor = _decider(request)
    sched = get_schedule(schedule_id)
    if not sched:
        raise HTTPException(status_code=404, detail="Schedule not found")
    assert_resource_workspace(request, sched.workspace_id or "", write=True)
    try:
        result = await run_schedule_save(
            reject_request,
            schedule_id,
            approval_id,
            actor=actor,
            reason=payload.reason,
            disable=payload.disable,
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return {
        "success": True,
        "approval": result["approval"],
        "schedule": ScheduleResponse.from_schedule(result["schedule"]),
    }


@router.post("/{schedule_id}/authorization")
async def grant_schedule_authorization(
    schedule_id: str,
    payload: AuthorizationGrant,
    request: Request,
):
    """Grant scoped, expiring standing authority for this schedule's current plan."""
    from services.schedule_approvals import (
        AuthorizationRefused,
        set_standing_authorization,
    )

    actor = _decider(request, authorize=True)
    sched = get_schedule(schedule_id)
    if not sched:
        raise HTTPException(status_code=404, detail="Schedule not found")
    assert_resource_workspace(request, sched.workspace_id or "", write=True)
    try:
        result = await run_schedule_save(
            set_standing_authorization,
            schedule_id,
            actor=actor,
            reason=payload.reason,
            scopes=list(payload.scopes),
            acknowledgments={
                "compliance": payload.compliance,
                "schema_drift": payload.schema_drift,
                "fk_risk": payload.fk_risk,
            },
            expires_in_days=payload.expires_in_days,
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except AuthorizationRefused as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return {
        "success": True,
        "authorization": result["authorization"],
        "schedule": ScheduleResponse.from_schedule(result["schedule"]),
    }


@router.delete("/{schedule_id}/authorization")
async def revoke_schedule_authorization(
    schedule_id: str,
    request: Request,
    reason: str = "",
):
    """Revoke standing authority. The record is kept, permanently unusable."""
    from services.schedule_approvals import revoke_standing_authorization

    actor = _decider(request, authorize=True)
    sched = get_schedule(schedule_id)
    if not sched:
        raise HTTPException(status_code=404, detail="Schedule not found")
    assert_resource_workspace(request, sched.workspace_id or "", write=True)
    try:
        result = await run_schedule_save(
            revoke_standing_authorization, schedule_id, actor=actor, reason=reason
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return {"success": True, "authorization": result["authorization"]}
