"""Recurring pipeline schedules — shared persistence.

When a real MongoDB is available schedules are stored in a collection so
multi-instance Railway deployments share the same schedule state.  Otherwise
they fall back to a JSON file in ``data_dir``.
"""

from __future__ import annotations

import json
import logging
import re
import threading
import time
import uuid
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from functools import partial
from typing import Any, Callable, Mapping, Sequence

from services import schedule_clock
from services.atomic_file import write_json_atomic
from services.brand_env import getenv_brand
from services.cron_schedule import CronError, resolve_timezone, validate_cron
from services.cron_schedule import count_matches as _cron_count_matches
from services.cron_schedule import next_run as _cron_next_run
from services.ops_events import emit_event
from services.platform_config import data_dir
# One canonical schema-policy set (QA r12 bug 7), block_all included; this
# module used to keep its own shorter copy. Re-exported as SCHEMA_POLICIES.
from services.schema_drift import SCHEMA_POLICIES  # noqa: F401
from services.value_serializer import (
    bson_safe_document,
    json_default,
    python_document_from_bson,
)
from services.workspace_filter import WorkspaceFilter

logger = logging.getLogger(__name__)

try:
    from src.services.mongodb_service import get_mongodb_service
except ImportError:
    from services.mongodb_service import get_mongodb_service

STORE_PATH = data_dir() / "schedules.json"
STORE_MIGRATED_PATH = data_dir() / "schedules.json.migrated"

INTERVALS = {"hourly": timedelta(hours=1), "daily": timedelta(days=1), "weekly": timedelta(weeks=1)}
# Rolling minute steps. ``*/7`` is not every 7 minutes: the hour restarts at
# :00, four minutes after :56 (R12-002). A step that does not divide 60 is
# this token, measured from the previous run, not a clock cron.
_ROLLING_MINUTE = re.compile(r"^every_(\d+)m$")
def _schedule_sync_modes() -> frozenset[str]:
    from services.sync_cursor import CANONICAL_SYNC_MODES

    # The engine's one vocabulary (services.transfer_policy_values / sync_cursor,
    # QA MySQL D13) plus the stored schedule spelling ``incremental``, which
    # keeps its token (it runs as incremental_append).
    return frozenset(CANONICAL_SYNC_MODES | {"incremental"})


SYNC_MODES = _schedule_sync_modes()


def _first_contract_snapshot(contracts: Any) -> str:
    for row in contracts or []:
        if not isinstance(row, dict):
            continue
        mode = str(row.get("snapshot_mode") or "").strip()
        if mode:
            return mode
    return ""


def _schedule_snapshot_mode(sync_mode: str, raw: Any) -> str:
    from services.cdc_snapshot_mode import schedule_snapshot_mode

    try:
        return schedule_snapshot_mode(sync_mode, raw)
    except ValueError:
        return schedule_snapshot_mode(sync_mode, "initial") if str(sync_mode or "").strip().lower() == "cdc" else ""


def _schedule_cdc_extras(data: Mapping[str, Any]) -> dict[str, Any]:
    from services.schedule_cdc_extras import schedule_cdc_extras

    return schedule_cdc_extras(
        data.get("sync_mode") or "full_refresh_overwrite",
        allow_append_only=data.get("allow_append_only", False),
        cdc_row_filter=data.get("cdc_row_filter"),
        multi_subnet_failover=data.get("multi_subnet_failover", False),
    )


# Keep only the most recent N runs per schedule so the history document stays small.
RUN_HISTORY_LIMIT = 25
# Window between taking a claim and its job becoming visible; a claim whose job
# has ended is reclaimable once this has passed.
CLAIM_GRACE = timedelta(minutes=5)
# Only used when the job cannot be looked up at all — a claim of unknown state
# must not wedge a schedule forever.
CLAIM_MAX_RUNTIME = timedelta(hours=4)

_file_import_attempted = False
# Same-process Run-now + beat must not both observe running=false.
# Re-entrant: Run now holds this lock from the claim through the job bind, and
# the bind writes the same schedule. A second Run now waits, then sees the job
# id, instead of observing a claim that says "no job bound yet" (R14-001).
#
# One lock for every read-modify-write of the store. The claim writers and the
# name writers (create/update) used two locks, so an edit and a run finishing at
# the same moment each saved its own snapshot of the whole file store and the
# later save dropped the other's change - a schedule created while a run was
# recorded was lost. Re-entrant because create can replay onto update and the
# claim section binds the job.
_CLAIM_LOCK = threading.RLock()
_NAME_LOCK = _CLAIM_LOCK
_NAME_INDEX_READY = False


def _load_schedules_from_file(path=STORE_PATH) -> list[PipelineSchedule]:
    if not path.exists():
        return []
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        return [PipelineSchedule.from_dict(s) for s in raw.get("schedules", [])]
    except Exception:
        return []


def import_file_schedules_into_mongo(*, force: bool = False) -> int:
    """One-shot recovery: if Mongo is empty but ``schedules.json`` has rows, import them.

    Prevents the silent “Next run shown / Runs=0 / scheduler idle” failure mode when
    the API switches from file persistence to a real MongoDB with an empty collection.
    Returns the number of schedules imported.
    """
    global _file_import_attempted
    if _file_import_attempted and not force:
        return 0

    svc = _mongo_backend()
    if not svc:
        # Do not latch attempted — Mongo may come up later in the same process.
        return 0
    _file_import_attempted = True

    existing = _load_mongo(svc)
    if existing:
        return 0

    file_schedules = _load_schedules_from_file(STORE_PATH)
    if not file_schedules and STORE_MIGRATED_PATH.exists():
        # Allow re-import from the backup if the primary file was already renamed.
        file_schedules = _load_schedules_from_file(STORE_MIGRATED_PATH)
    if not file_schedules:
        return 0

    _save_mongo(svc, file_schedules)
    try:
        if STORE_PATH.exists():
            STORE_PATH.replace(STORE_MIGRATED_PATH)
    except Exception as exc:
        logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
    return len(file_schedules)


def coerce_enabled(value: Any, default: bool = True) -> bool:
    """``bool("false")`` is True. A paused schedule stored as the string stays paused."""
    if value is None:
        return default
    if isinstance(value, str):
        token = value.strip().lower()
        if token in {"", "false", "0", "no", "off", "paused", "disabled"}:
            return False
        if token in {"true", "1", "yes", "on", "enabled"}:
            return True
        return default
    return bool(value)


def schedule_is_enabled(sched: Any, default: bool = True) -> bool:
    """The schedule's enabled flag, whether the caller holds the object or its dict."""
    if isinstance(sched, dict):
        raw = sched.get("enabled", default)
    else:
        raw = getattr(sched, "enabled", default)
    return coerce_enabled(raw, default=default)


@dataclass
class PipelineSchedule:
    id: str
    name: str
    source_connector_id: str
    source_table: str
    dest_connector_id: str
    dest_table: str
    interval: str  # hourly | daily | weekly (preset cadence)
    enabled: bool = True
    #: Destination namespace the runs write into. Empty is the destination
    #: connector's own default (its saved schema / database). A REST schedule
    #: used to drop these, so a pipeline aimed at ``DST`` wrote into the
    #: connector's default schema instead (QA Snowflake D11). ``dest_database``
    #: is also the catalog for engines that name it so (Databricks, Trino).
    dest_schema: str = ""
    dest_database: str = ""
    #: Why the schedule sits disabled when the caller asked for enabled — e.g.
    #: a create with ``enabled:true`` but no persisted mappings is stored
    #: disabled rather than silently downgraded. Empty means no downgrade
    #: happened; cleared when the missing piece arrives.
    enabled_note: str = ""
    # Cadence — cron (5-field) takes precedence over ``interval`` when set.
    cron: str = ""
    timezone: str = "UTC"  # IANA timezone for cron/preset evaluation
    # Transfer configuration used to build the scheduled TransferRequest.
    sync_mode: str = "full_refresh_overwrite"  # full_refresh_* | incremental | cdc
    validation_mode: str = "strict"
    schema_policy: str = "manual_review"
    backfill_new_fields: bool = False
    # Stage-then-promote. Default off so unattended runs match Studio unless set.
    write_via_staging: bool = False
    # Priority-first sync + optional row cap (0 = no limit).
    priority_column: str = ""
    priority_direction: str = "desc"
    row_limit: int = 0
    # CDC dest-owned watermark EOS is opt-in; default stays at_least_once.
    delivery_guarantee: str = "at_least_once"
    # Debezium snapshot mode (CDC only). Empty on full/incremental.
    snapshot_mode: str = ""
    # Destination Advanced CDC extras. Empty/false on full/incremental.
    allow_append_only: bool = False
    cdc_row_filter: str = ""
    multi_subnet_failover: bool = False
    #: The row filter every run applies (``TransferRequest.source_filter``).
    #: POST /schedules used to accept it and drop it, so every run copied the
    #: rows the plan had filtered out (DW-D442).
    source_filter: dict[str, Any] = field(default_factory=dict)
    #: False on a schedule stored before filters were kept: a filter its create
    #: body sent was discarded and cannot be recovered, so GET flags it
    #: (``services.schedule_request_fields``) until a PATCH states the filter.
    source_filter_recorded: bool = True
    #: Digest of the row filter the last completed run applied ("" = none). A
    #: schedule whose filter differs has not yet read under its current filter:
    #: an incremental upsert's next run is a full pass (services.full_pass_rerun).
    source_filter_run_digest: str = ""
    #: Free-text note for people; never read by a run.
    description: str = ""
    mappings: list[dict] = field(default_factory=list)
    stream_contracts: list[dict] = field(default_factory=list)
    cursor_column: str = ""  # watermark column for incremental syncs
    #: What ``cursor_column`` means in the source (services.cursor_semantics).
    #: The g9 gate refuses an undeclared cursor on a strict incremental run, so
    #: a schedule that cannot carry the declaration can never run unattended.
    cursor_semantics: str = ""
    primary_key: str = ""  # key for idempotent incremental/cdc upserts
    #: Callable extract — persist the CALL/SELECT, not just the stream label.
    source_read_mode: str = ""
    procedure_call: str = ""
    source_query: str = ""
    procedure_params: dict[str, Any] = field(default_factory=dict)
    cursor_value: str = ""  # last observed watermark (advances each run)
    #: Parity at Scale (owner decision 2): the next tick waits while the previous
    #: tick's verification is still running. Set False to let ticks overlap it.
    wait_for_verification: bool = True
    #: Parity at Scale: hold one snapshot per side while verifying (None = the workspace setting).
    verification_snapshot: bool | None = None
    verification_snapshot_max_minutes: int | None = None
    #: How long the next run waits for a verification that is only queued (minutes).
    verification_queue_wait_minutes: int = 30
    workspace_id: str = ""
    # Data contract — when set, scheduled runs enforce the signed contract.
    contract_id: str = ""
    require_signed_contract: bool = False
    # Reversibility gate (g24): scheduled runs block unless every table is reversible.
    require_reversibility: bool = False
    # Validate≡Execute identity — scheduled runs must replay the same locales,
    # pre-load recipe, and approved hashes the operator signed in Studio.
    date_locale: str = ""
    number_locale: str = ""
    shape_recipe: dict[str, Any] = field(default_factory=dict)
    approved_shape_recipe_hash: str = ""
    #: Transform Library binding — the reusable-recipe side of the
    #: two-transform model. The compiled steps land in ``shape_recipe``;
    #: these fields record *which* library recipe produced them, at what
    #: version, and whether runs re-resolve (follow) or stay baked (pin).
    transform_recipe_id: str = ""
    transform_recipe_version: int = 0
    transform_recipe_version_mode: str = "pin"
    transform_recipe_params: dict[str, Any] = field(default_factory=dict)
    approved_set_hash: str = ""
    approved_decision_artifact_hash: str = ""
    approved_ddl_identity_hash: str = ""
    #: The source shape observed on the last successful run, so a later run can
    #: tell a renamed or retyped column from one that was always that way. A
    #: schedule that remembers only its cursor cannot notice that the column it
    #: reads changed meaning, which is the largest single cause of pipeline
    #: incidents and the one that keeps succeeding while writing wrong values.
    source_schema: dict[str, str] = field(default_factory=dict)
    source_schema_fingerprint: str = ""
    source_schema_observed_at: str = ""
    #: Live source primary-key columns observed with the type map. PK-only
    #: identity changes keep the same col→type map, so a type-only baseline
    #: cannot see them — Confluent NONE / Airbyte hard-break.
    source_primary_key: list[str] = field(default_factory=list)
    #: Dual Run campaign: consecutive parallel-run cycles on this route.
    #: ``evaluate_campaign`` is the kernel; this is durable memory for it.
    fidelity_campaign: dict[str, Any] = field(default_factory=dict)
    #: Autopilot — a named human's advance signature for unattended runs, bound
    #: by hash to the mapping and source shape it was granted against. Empty is
    #: the safe default: with no grant the gates decide exactly as before.
    #: ``services/standing_authorization.py`` owns its shape and its rules.
    standing_authorization: dict[str, Any] = field(default_factory=dict)
    #: An open finding waiting on a human. While this is set the cadence is
    #: suppressed, because re-deciding an identical configuration against
    #: identical catalogs produces an identical refusal — every night, forever.
    approval_request: dict[str, Any] = field(default_factory=dict)
    # Retry policy applied on run failure.
    max_retries: int = 0
    retry_backoff_seconds: int = 60
    # Notification preferences (delivered via notification_service).
    notify_on_failure: bool = True
    notify_on_success: bool = False
    # Bookkeeping.
    last_run_at: str | None = None
    next_run_at: str | None = None
    #: Set only by a human decision that re-armed the schedule at once
    #: (``approval``, ``plan_change``, ``rebaseline``) so the run it starts is
    #: recorded with that reason; cleared when a run claims the slot (D433).
    next_run_reason: str = ""
    last_job_id: str | None = None
    last_status: str | None = None
    run_count: int = 0
    #: Due instants that elapsed without a run (outage, overrun, paused deploy).
    #: Counted rather than dropped so a cadence gap is visible after the fact.
    missed_window_count: int = 0
    last_missed_windows: int = 0
    #: Slots skipped when the claim advanced next_run_at, recorded on the
    #: run that finishes. Counting them only at completion saw the already
    #: advanced next_run_at and stored 0 (R3-H2).
    claimed_missed_windows: int = 0
    #: Operator-approved replay of missed cadence windows. While positive,
    #: each claim advances next_run_at by exactly ONE boundary (one run per
    #: overdue window) and the counter drains at claim time. When it reaches
    #: 0, the next claim jumps to the current cadence boundary. Set only via
    #: request_schedule_catch_up — never silently replayed.
    catch_up_windows_left: int = 0
    #: True on the claim consumed by a catch-up run, so the run record can
    #: say it was a replayed window rather than a normal fire.
    claimed_catch_up: bool = False
    #: Operator accepted additive schema drift when the schedule was staged.
    #: Hard-breaking drift still blocks. Standing authorization can also ack.
    schema_drift_acknowledged: bool = False
    #: Operator named the PII columns at schedule time. Unattended runs carry
    #: the same acknowledgement a one-shot Confirm records on the job. Empty
    #: stays fail-closed: a name column still blocks until someone signs.
    compliance_acknowledged: bool = False
    #: Seconds to wait for a glob/prefix file that is not in the bucket yet.
    file_wait_seconds: int = 0
    #: upsert | skip_duplicates | append. Empty means the sync mode's own
    #: default at run time (``duplicate_policy.schedule_default_duplicate_policy``):
    #: upsert on a keyed schedule, except incremental_append, which keeps every
    #: version and refuses a repeated key (R6). A keyed incremental_append
    #: schedule created before R6 ran as upsert; it is stamped with an explicit
    #: upsert when first read (``services.schedule_policy_upgrade``). An explicit
    #: append keeps full_refresh_append as insert (2N).
    duplicate_policy: str = ""
    #: ``mode_default`` (created after R6, or older and not keyed incremental_append
    #: when first read), ``grandfathered_upsert`` (an older keyed incremental_append
    #: schedule's implicit upsert made explicit on first read; a later edit of its
    #: mode or key resets it to ``mode_default``), ``explicit`` (the user set the
    #: policy in an edit of a grandfathered one), or "" (not read since R6).
    duplicate_policy_origin: str = ""
    #: Changes the system made to this schedule's write policy, with the reason.
    policy_history: list[dict] = field(default_factory=list)
    #: In-file duplicate keys: ``block`` refuses the load, ``keep_last``
    #: writes the last row for each key.
    in_file_dedupe: str = "block"
    #: The key keep_last keeps the last row of (comma-separated), as the
    #: one-off plan's ``dedupe_key``. Not an upsert identity (D402).
    dedupe_key: str = ""
    #: ``exact`` | ``destination`` | "" — the key equality the dedupe collapses
    #: under when spellings differ only to the destination (services.dedupe_equality).
    dedupe_key_equality: str = ""
    acknowledgment_actor: str = ""
    acknowledgment_reason: str = ""
    #: When the stored acknowledgement was given (ISO-8601 UTC); empty when
    #: nothing is acknowledged (QA Snowflake D10).
    acknowledgment_at: str = ""
    #: A pending retry is durable state, not an in-process timer: a redeploy
    #: between attempt 1 and attempt 2 must not drop the retry on the floor.
    retry_at: str | None = None
    retry_attempt: int = 0
    running: bool = False
    running_instance: str = ""
    running_started_at: str | None = None
    #: The job the claim was taken for. Liveness of that job — not a clock —
    #: decides whether the claim may be reclaimed.
    running_job_id: str = ""
    run_history: list[dict] = field(default_factory=list)
    created_at: str = field(default_factory=lambda: _now())
    #: Store revision this copy was read at. Writes are three-way merged against
    #: it, so a stale in-memory copy can neither clobber a concurrent change nor
    #: resurrect a deleted schedule.
    version: int = 0

    def __post_init__(self) -> None:
        # map_target is Execute's own adoption record: a saved schedule never
        # carries one, in its Map or a stream's (security re-check F1a; an
        # older document loses it when read).
        from services.target_name_legacy import (
            strip_client_map_targets,
            strip_contract_map_targets,
        )

        self.mappings = strip_client_map_targets(list(self.mappings or []))
        self.stream_contracts = strip_contract_map_targets(list(self.stream_contracts or []))

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        from src.ai.copilot.schedule_cadence import describe_stored_cadence

        payload["cadence_label"] = describe_stored_cadence(
            self.interval, self.cron, self.timezone
        )
        return payload

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> PipelineSchedule:
        # The reversibility rule reads its own flag (one parser for plans, requests and schedules).
        from services.reversibility_sources import flag as _reversibility_flag
        from services.schedule_request_fields import stored_filter_recorded, stored_source_filter

        cdc_extras = _schedule_cdc_extras(data)
        return cls(
            id=data["id"],
            name=data["name"],
            source_connector_id=data["source_connector_id"],
            source_table=data["source_table"],
            dest_connector_id=data["dest_connector_id"],
            dest_table=data["dest_table"],
            interval=data.get("interval", "daily"),
            enabled=coerce_enabled(data.get("enabled", True)),
            dest_schema=str(data.get("dest_schema") or "").strip(),
            dest_database=str(data.get("dest_database") or "").strip(),
            enabled_note=str(data.get("enabled_note") or ""),
            cron=(data.get("cron") or "").strip(),
            timezone=(data.get("timezone") or "UTC").strip() or "UTC",
            sync_mode=data.get("sync_mode") or "full_refresh_overwrite",
            validation_mode=data.get("validation_mode") or "strict",
            schema_policy=data.get("schema_policy") or "manual_review",
            backfill_new_fields=bool(data.get("backfill_new_fields", False)),
            write_via_staging=bool(data.get("write_via_staging", False)),
            priority_column=str(data.get("priority_column") or "").strip(),
            priority_direction=(
                "asc"
                if str(data.get("priority_direction") or "").strip().lower() == "asc"
                else "desc"
            ),
            row_limit=max(0, int(data.get("row_limit", 0) or 0)),
            delivery_guarantee=(
                str(data.get("delivery_guarantee") or "at_least_once")
                .strip()
                .lower()
                .replace("-", "_")
                or "at_least_once"
            ),
            snapshot_mode=_schedule_snapshot_mode(
                data.get("sync_mode") or "full_refresh_overwrite",
                data.get("snapshot_mode")
                or _first_contract_snapshot(data.get("stream_contracts")),
            ),
            allow_append_only=bool(cdc_extras["allow_append_only"]),
            cdc_row_filter=str(cdc_extras["cdc_row_filter"]),
            multi_subnet_failover=bool(cdc_extras["multi_subnet_failover"]),
            source_filter=stored_source_filter(data),
            source_filter_recorded=stored_filter_recorded(data),
            source_filter_run_digest=str(data.get("source_filter_run_digest") or ""),
            description=str(data.get("description") or ""),
            mappings=list(data.get("mappings") or []),
            stream_contracts=list(data.get("stream_contracts") or []),
            cursor_column=(data.get("cursor_column") or "").strip(),
            cursor_semantics=str(data.get("cursor_semantics") or "").strip().lower(),
            primary_key=(data.get("primary_key") or "").strip(),
            source_read_mode=str(data.get("source_read_mode") or "").strip().lower(),
            procedure_call=str(data.get("procedure_call") or "").strip(),
            source_query=str(data.get("source_query") or "").strip(),
            procedure_params=dict(data.get("procedure_params") or {})
            if isinstance(data.get("procedure_params"), dict)
            else {},
            cursor_value=str(data.get("cursor_value") or ""),
            wait_for_verification=data.get("wait_for_verification") is not False,
            verification_snapshot=(None if data.get("verification_snapshot") is None
                                   else bool(data.get("verification_snapshot"))),
            verification_snapshot_max_minutes=(int(data["verification_snapshot_max_minutes"])
                                               if data.get("verification_snapshot_max_minutes") else None),
            verification_queue_wait_minutes=int(data.get("verification_queue_wait_minutes") or 30),
            workspace_id=(data.get("workspace_id") or "").strip(),
            contract_id=(data.get("contract_id") or "").strip(),
            require_signed_contract=bool(
                data.get(
                    "require_signed_contract",
                    bool((data.get("contract_id") or "").strip()),
                )
            ),
            require_reversibility=_reversibility_flag(data.get("require_reversibility")),
            date_locale=str(data.get("date_locale") or "").strip(),
            number_locale=str(data.get("number_locale") or "").strip(),
            shape_recipe=dict(data.get("shape_recipe") or {})
            if isinstance(data.get("shape_recipe"), dict)
            else {},
            approved_shape_recipe_hash=str(data.get("approved_shape_recipe_hash") or "").strip(),
            transform_recipe_id=str(data.get("transform_recipe_id") or "").strip(),
            transform_recipe_version=int(data.get("transform_recipe_version") or 0),
            transform_recipe_version_mode=(
                str(data.get("transform_recipe_version_mode") or "pin").strip().lower()
                or "pin"
            ),
            transform_recipe_params=dict(data.get("transform_recipe_params") or {})
            if isinstance(data.get("transform_recipe_params"), dict)
            else {},
            approved_set_hash=str(data.get("approved_set_hash") or "").strip(),
            approved_decision_artifact_hash=str(
                data.get("approved_decision_artifact_hash") or ""
            ).strip(),
            approved_ddl_identity_hash=str(data.get("approved_ddl_identity_hash") or "").strip(),
            source_schema={
                str(k): str(v)
                for k, v in (data.get("source_schema") or {}).items()
                if not isinstance(v, (dict, list))
            },
            source_schema_fingerprint=str(data.get("source_schema_fingerprint") or ""),
            source_schema_observed_at=str(data.get("source_schema_observed_at") or ""),
            source_primary_key=[
                str(p).strip()
                for p in (data.get("source_primary_key") or [])
                if str(p).strip()
            ],
            fidelity_campaign=dict(data.get("fidelity_campaign") or {})
            if isinstance(data.get("fidelity_campaign"), dict)
            else {},
            standing_authorization=dict(data.get("standing_authorization") or {})
            if isinstance(data.get("standing_authorization"), dict)
            else {},
            approval_request=dict(data.get("approval_request") or {})
            if isinstance(data.get("approval_request"), dict)
            else {},
            max_retries=max(0, int(data.get("max_retries", 0) or 0)),
            retry_backoff_seconds=max(0, int(data.get("retry_backoff_seconds", 60) or 0)),
            notify_on_failure=bool(data.get("notify_on_failure", True)),
            notify_on_success=bool(data.get("notify_on_success", False)),
            last_run_at=data.get("last_run_at"),
            next_run_at=data.get("next_run_at"),
            next_run_reason=str(data.get("next_run_reason") or ""),
            last_job_id=data.get("last_job_id"),
            last_status=data.get("last_status"),
            run_count=int(data.get("run_count", 0)),
            missed_window_count=max(0, int(data.get("missed_window_count", 0) or 0)),
            last_missed_windows=max(0, int(data.get("last_missed_windows", 0) or 0)),
            claimed_missed_windows=max(0, int(data.get("claimed_missed_windows", 0) or 0)),
            catch_up_windows_left=max(0, int(data.get("catch_up_windows_left", 0) or 0)),
            claimed_catch_up=bool(data.get("claimed_catch_up", False)),
            schema_drift_acknowledged=bool(data.get("schema_drift_acknowledged", False)),
            compliance_acknowledged=bool(data.get("compliance_acknowledged", False)),
            file_wait_seconds=max(0, int(data.get("file_wait_seconds") or 0)),
            duplicate_policy=str(data.get("duplicate_policy") or "").strip().lower(),
            duplicate_policy_origin=str(data.get("duplicate_policy_origin") or "").strip(),
            policy_history=[
                dict(h) for h in (data.get("policy_history") or []) if isinstance(h, Mapping)
            ],
            in_file_dedupe=(
                "keep_last"
                if str(data.get("in_file_dedupe") or "block").strip().lower().replace("-", "_")
                in {"keep_last", "last", "last_wins"}
                else "block"
            ),
            dedupe_key=",".join(
                p.strip() for p in str(data.get("dedupe_key") or "").replace(";", ",").split(",")
                if p.strip()
            ),
            dedupe_key_equality=(
                str(data.get("dedupe_key_equality") or "").strip().lower()
                if str(data.get("dedupe_key_equality") or "").strip().lower() in {"exact", "destination"}
                else ""
            ),
            acknowledgment_actor=str(data.get("acknowledgment_actor") or ""),
            acknowledgment_reason=str(data.get("acknowledgment_reason") or ""),
            acknowledgment_at=str(data.get("acknowledgment_at") or ""),
            retry_at=data.get("retry_at"),
            retry_attempt=max(0, int(data.get("retry_attempt", 0) or 0)),
            running=bool(data.get("running", False)),
            running_instance=data.get("running_instance", ""),
            running_started_at=data.get("running_started_at"),
            running_job_id=(data.get("running_job_id") or "").strip(),
            run_history=list(data.get("run_history") or []),
            created_at=data.get("created_at", _now()),
            version=_as_version(data.get("version")),
        )


def _as_version(raw: Any) -> int:
    try:
        return max(0, int(raw or 0))
    except (TypeError, ValueError):
        return 0


def _now() -> str:
    return schedule_clock.utc_now().isoformat()


def _parse_ts(value: str | datetime | None) -> datetime | None:
    """UTC-aware instant, or None when the stored value cannot be read.

    Mongo returns ``datetime``; the file store returns ISO text. A naive value
    is UTC, the same clock ``_now`` writes. Mixing that naive value with
    ``schedule_clock.utc_now()`` raised ``TypeError`` inside ``due_schedules``
    and aborted every schedule on the beat.
    """
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError:
            return None
    else:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _known_interval(interval: str) -> bool:
    token = (interval or "").strip().lower()
    return token in INTERVALS or token == "cron" or rolling_minutes(token) is not None


def rolling_minutes(interval: str) -> int | None:
    """Minute count of an ``every_Nm`` token, or ``None`` when it is not one."""
    match = _ROLLING_MINUTE.fullmatch((interval or "").strip().lower())
    if match is None:
        return None
    count = int(match.group(1))
    if 1 <= count <= 59:
        return count
    return None


def interval_delta(interval: str) -> timedelta:
    """Rolling offset for a preset or an ``every_Nm`` step.

    Unknown tokens stay on the daily preset. Callers that must refuse an
    unknown token check ``INTERVALS`` / :func:`rolling_minutes` first.
    """
    minutes = rolling_minutes(interval)
    if minutes is not None:
        return timedelta(minutes=minutes)
    return INTERVALS.get(interval, INTERVALS["daily"])


_UNEVEN_MINUTE_CRON = re.compile(r"^\*/(\d+) \* \* \* \*$")


def uneven_minute_step(cron: str) -> int | None:
    """Minute step of a ``*/N * * * *`` cron that does not divide 60.

    ``*/7`` fires at :00,:07,...,:56 and then waits four minutes for the next
    hour. That is not every 7 minutes (R12-002). ``None`` means the expression
    is not that shape, or the step does divide the hour (``*/5`` stays cron).
    """
    match = _UNEVEN_MINUTE_CRON.fullmatch((cron or "").strip())
    if match is None:
        return None
    count = int(match.group(1))
    if not 1 <= count <= 59 or 60 % count == 0:
        return None
    return count


def _refuse_keep_last_that_cannot_run(payload: dict[str, Any]) -> None:
    """Save-time twin of Validate's keep_last rule for a table (QA C2 review 3),
    and of the plan's dedupe_key answer (D402)."""
    from services.duplicate_policy import (
        DuplicatePolicyError,
        schedule_dedupe_key_refusal,
        schedule_keep_last_refusal,
    )

    refusal = schedule_keep_last_refusal(payload) or schedule_dedupe_key_refusal(payload)
    if refusal:
        raise DuplicatePolicyError(refusal)


def _refuse_dedupe_skip_that_cannot_run(payload: Mapping[str, Any]) -> None:
    """Save-time twin of Validate's skip_duplicates destination rule."""
    from services.duplicate_policy import DuplicatePolicyError, schedule_dedupe_skip_refusal

    refusal = schedule_dedupe_skip_refusal(payload)
    if refusal:
        raise DuplicatePolicyError(refusal)


def _refuse_history_route_recipe(payload: Mapping[str, Any], sync_mode: str) -> None:
    """Save-time twin of Execute's recipe refusal on a history route (D361)."""
    from services.history_route_recipe import schedule_recipe_refusal

    refusal = schedule_recipe_refusal(payload.get("shape_recipe"), sync_mode)
    if refusal:
        raise ValueError(refusal)
    _refuse_unapplied_source_filter(payload, sync_mode)
    _refuse_plan_blocker({**payload, "sync_mode": sync_mode})


def _refuse_unapplied_source_filter(payload: Mapping[str, Any], sync_mode: str) -> None:
    """A row filter every run could not apply is a 422, never stored and dropped (DW-D442 AC-3)."""
    from services.schedule_mapping_contract import SchedulePlanBlocked
    from services.schedule_request_fields import SOURCE_FILTER_REFUSED_CODE, schedule_filter_refusal

    refusal = schedule_filter_refusal(
        payload.get("source_filter"), sync_mode, payload.get("stream_contracts") or []
    )
    if refusal:
        raise SchedulePlanBlocked(
            422, SOURCE_FILTER_REFUSED_CODE,
            f"This schedule was not saved, because its runs would not apply the row filter. {refusal}",
            extra={"field": "source_filter"},
        )


#: Fields a plan blocker is judged on; editing one re-asks the question (D422).
_PLAN_ROUTE_KEYS = frozenset({
    "mappings", "stream_contracts", "cursor_column", "source_connector_id", "source_table",
    "source_filter",
})

def _refuse_plan_blocker(payload: Mapping[str, Any]) -> None:
    """Save-time twin of Execute's up-front plan blockers (D422, R8)."""
    from services.plan_execute_blockers import schedule_plan_refusal
    from services.schedule_mapping_contract import PLAN_BLOCKED_CODE, SchedulePlanBlocked

    refusal = schedule_plan_refusal(payload)
    if refusal:
        blocker = str(getattr(refusal, "gate_id", "") or "")
        raise SchedulePlanBlocked(
            422, PLAN_BLOCKED_CODE,
            f"This schedule was not saved, because every run would be refused for this "
            f"reason. {refusal}",
            extra={"blocker_id": blocker, "blocker_message": str(refusal)},
        )


def canonicalize_cadence(interval: str, cron: str) -> tuple[str, str]:
    """Land a spoken or gapped minute cadence on an anchored interval.

    ``every 7 minutes`` and a stored ``*/7 * * * *`` both become ``every_7m``
    with an empty cron, measured from the previous run. A step that divides
    60 stays a clock cron.
    """
    spoken = (interval or "").strip()
    if re.search(r"\bevery\s+\d+", spoken, re.I):
        try:
            from src.ai.copilot.schedule_cadence import parse_cadence
        except ImportError:  # pragma: no cover
            from ai.copilot.schedule_cadence import parse_cadence

        spec = parse_cadence(spoken)
        if getattr(spec, "resolved", False) and spec.interval:
            interval, cron = spec.interval, spec.cron or ""
    step = uneven_minute_step(cron)
    if step is not None:
        return f"every_{step}m", ""
    cron = (cron or "").strip()
    if cron:
        # The expression *is* the cadence. Keeping a preset beside it (the
        # create default ``daily``) showed ``interval_preset: daily`` for a
        # ``*/2`` cron (QA SC8 / D11).
        return "cron", cron
    return (interval or "").strip(), cron


def compute_next_run(
    interval: str,
    from_time: datetime | None = None,
    *,
    cron: str = "",
    tz: str = "UTC",
) -> str:
    """Compute the next due time as an ISO-8601 UTC timestamp.

    A cron expression (5-field) takes precedence over the interval preset and is
    evaluated in the schedule's IANA ``tz``. Preset cadences (hourly/daily/weekly)
    are **rolling** offsets from ``from_time`` (typically last run), not fixed
    wall-clock times — use cron for “every day at 10:10”. A minute step that
    does not divide 60 is anchored to the previous run instead of ``*/N``.
    """
    base = from_time or schedule_clock.utc_now()
    if base.tzinfo is None:
        base = base.replace(tzinfo=timezone.utc)
    interval, cron = canonicalize_cadence(interval, cron)
    cron = (cron or "").strip()
    if cron:
        return _cron_next_run(cron, base, tz or "UTC").isoformat()
    delta = interval_delta(interval)
    return (base.astimezone(timezone.utc) + delta).isoformat()


#: Ceiling on how many skipped windows are counted; an outage of months on a
#: minutely cron must not turn a bookkeeping update into an unbounded loop.
MISSED_WINDOW_SCAN_LIMIT = 1000


def count_missed_windows(
    *,
    cron: str,
    interval: str,
    tz: str,
    next_run_at: str | None,
    now: datetime | None = None,
) -> int:
    """How many due instants elapsed before this run, excluding the one running.

    A scheduler outage, a paused deployment or a run that overran its own
    cadence leaves due times in the past. The next beat runs the schedule once
    and the next due time is recomputed from the present, so the windows in
    between disappear with nothing recording that they were skipped — an
    operator reading `Runs: 7` cannot tell it should have been 10.
    """
    due = _parse_ts(next_run_at)
    if due is None:
        return 0
    current = now or schedule_clock.utc_now()
    if due.tzinfo is None:
        due = due.replace(tzinfo=timezone.utc)
    if due > current:
        return 0
    cron = (cron or "").strip()
    if cron:
        # Counted a local day at a time: this runs inside the claim lock, and
        # one next_run per missed instant took 28 s for "* * * * *" overdue
        # three days (review round 4).
        try:
            return _cron_count_matches(cron, due, current, tz or "UTC", limit=MISSED_WINDOW_SCAN_LIMIT)
        except CronError:
            return 0
    missed = 0
    cursor = due
    for _ in range(MISSED_WINDOW_SCAN_LIMIT):
        cursor = cursor + interval_delta(interval)
        if cursor > current:
            return missed
        missed += 1
    return missed


#: Most runs one preview lists.
PREVIEW_MAX_RUNS = 10
#: Wall-clock budget for one preview (next_run itself is milliseconds).
PREVIEW_TIME_BUDGET_SECONDS = 1.0


def preview_next_runs(
    interval: str,
    cron: str = "",
    tz: str = "UTC",
    *,
    stored_next_run_at: str | None = None,
    cadence_changed: bool = True,
    enabled: bool = True,
    count: int = 5,
    now: datetime | None = None,
) -> dict[str, Any]:
    """The next runs the scheduler will use, for the schedule form (re-review F).

    The same functions save and the beat use, so the form can never disagree
    with the scheduler (a browser's own time-zone data can: Africa/Casablanca).
    ``kind`` is ``clock`` (a cron), ``rolling`` (a preset or an uneven
    ``*/N``, measured from the previous run), ``paused`` or ``invalid``.
    An unchanged rolling cadence keeps its stored next run; a new or changed
    one is anchored when it is saved (now), as update_schedule does.
    """
    count = max(1, min(PREVIEW_MAX_RUNS, int(count or 5)))
    current = now or schedule_clock.utc_now()
    if not enabled:
        return {"kind": "paused", "runs": []}
    interval, cron = canonicalize_cadence(interval, cron)
    cron = (cron or "").strip()
    stored = _parse_ts(stored_next_run_at) if stored_next_run_at and not cadence_changed else None
    if stored is not None and stored.tzinfo is None:
        stored = stored.replace(tzinfo=timezone.utc)
    if stored is not None and stored <= current:
        # Overdue: the beat runs it on its next check and then computes the
        # following slot from that moment (claim_due_schedules), not from the
        # stored slot. The preview says the same.
        try:
            resolve_timezone(tz or "UTC")
            if cron:
                validate_cron(cron)
            elif rolling_minutes(interval) is None and interval not in INTERVALS:
                return {"kind": "invalid", "message": f"Unknown cadence: {interval}", "runs": []}
            runs = [current]
            deadline = time.monotonic() + PREVIEW_TIME_BUDGET_SECONDS
            while len(runs) < count and time.monotonic() <= deadline:
                runs.append(_parse_ts(compute_next_run(interval, runs[-1], cron=cron, tz=tz or "UTC")))
        except CronError as exc:
            return {"kind": "invalid", "message": str(exc), "runs": []}
        out: dict[str, Any] = {"kind": "clock" if cron else "rolling", "due_now": True,
                               "runs": [r.isoformat() for r in runs]}
        if len(runs) < count:
            out["truncated"] = True  # the budget ran out: fewer runs than asked, said so
        if cron:
            out["timezone"] = tz or "UTC"
        else:
            out["every_minutes"] = int(interval_delta(interval).total_seconds() // 60)
            out["from_stored"] = True
        return out
    try:
        resolve_timezone(tz or "UTC")
        if cron:
            validate_cron(cron)
            runs: list[datetime] = []
            cursor = current
            deadline = time.monotonic() + PREVIEW_TIME_BUDGET_SECONDS
            for _ in range(count):
                cursor = _cron_next_run(cron, cursor, tz or "UTC")
                runs.append(cursor)
                if time.monotonic() > deadline:
                    break  # a hard budget: list what was found in time
            clock: dict[str, Any] = {"kind": "clock", "timezone": tz or "UTC", "runs": [r.isoformat() for r in runs]}
            if len(runs) < count:
                clock["truncated"] = True  # the budget ran out: fewer runs than asked, said so
            return clock
    except CronError as exc:
        return {"kind": "invalid", "message": str(exc), "runs": []}
    if rolling_minutes(interval) is None and interval not in INTERVALS:
        return {"kind": "invalid", "message": f"Unknown cadence: {interval}", "runs": []}
    delta = interval_delta(interval)
    first = stored if stored is not None else current + delta
    return {
        "kind": "rolling",
        "every_minutes": int(delta.total_seconds() // 60),
        "from_stored": stored is not None,
        "runs": [(first + i * delta).isoformat() for i in range(count)],
    }


def next_run_for(sched: PipelineSchedule, from_time: datetime | None = None) -> str:
    return compute_next_run(sched.interval, from_time, cron=sched.cron, tz=sched.timezone)


def _mongo_backend():
    """Return a real MongoDB service when connected, otherwise None."""
    try:
        svc = get_mongodb_service()
    except Exception:
        return None
    if type(svc).__name__ == "MemoryMongoDBService":
        return None
    return svc if getattr(svc, "client", None) is not None else None


def _load_mongo(svc) -> list[PipelineSchedule]:
    db = svc.get_database()
    # Prefer per-schedule documents (CAS-safe). Fall back to legacy blob.
    docs = list(db["pipeline_schedules"].find({}))
    if docs:
        loaded = [_schedule_from_doc(d) for d in docs]
        for s in loaded:
            _remember_base(s)
        return loaded
    doc = db["schedule_store"].find_one({"_id": "primary"})
    if not doc:
        return []
    # Once the per-schedule store has written, an empty per-schedule store means
    # "no schedules", not "read the blob" — otherwise deleting the last schedule
    # resurrects every schedule the blob still holds.
    if doc.get("superseded_by"):
        return []
    return [
        PipelineSchedule.from_dict(python_document_from_bson(s))
        for s in doc.get("schedules", [])
    ]


def _schedule_from_doc(doc: Mapping[str, Any]) -> PipelineSchedule:
    """A schedule in plain Python values, whatever BSON carrier stored it.

    MongoDB hands back ``Int64`` for any integer above 2**31 and ``Decimal128``
    for an exact decimal. Leaving them on the schedule reached every surface
    that renders it; the GitOps YAML export failed with a 500 (QA SC11).
    """
    plain = python_document_from_bson(dict(doc))
    return PipelineSchedule.from_dict({**plain, "id": plain.get("id") or str(doc.get("_id"))})


# Three-way merge base. Every caller does load → mutate one schedule → save the
# whole snapshot. Without the revision the copy was read at, a save cannot tell
# "this caller changed the field" from "this caller holds a stale value", so the
# snapshot used to overwrite concurrent changes wholesale: a beat's claim, a
# finished run's release, and — through ``upsert`` — a schedule another request
# had just deleted (QA MX3-24 stuck ``running``; the delete that "succeeded" but
# left the schedule live).
_BASE_CAP = 4096
_BASE_LOCK = threading.Lock()
_BASE_DOCS: dict[tuple[str, int], dict[str, str]] = {}


def _canon(value: Any) -> str:
    try:
        return json.dumps(value, sort_keys=True, default=json_default)
    except (TypeError, ValueError):
        return repr(value)


def _field_fingerprint(payload: Mapping[str, Any]) -> dict[str, str]:
    return {
        str(k): _canon(v)
        for k, v in payload.items()
        if k not in ("_id", "version")
    }


def _remember_base(sched: PipelineSchedule) -> None:
    key = (sched.id, int(sched.version or 0))
    snap = _field_fingerprint(sched.to_dict())
    with _BASE_LOCK:
        _BASE_DOCS.pop(key, None)
        _BASE_DOCS[key] = snap
        while len(_BASE_DOCS) > _BASE_CAP:
            _BASE_DOCS.pop(next(iter(_BASE_DOCS)))


def _base_for(schedule_id: str, version: int) -> dict[str, str] | None:
    with _BASE_LOCK:
        return _BASE_DOCS.get((schedule_id, int(version or 0)))


def _changed_fields(
    payload: Mapping[str, Any], reference: Mapping[str, str]
) -> dict[str, Any]:
    return {
        k: v
        for k, v in payload.items()
        if k not in ("_id", "version") and reference.get(k) != _canon(v)
    }


def _same_schedule_doc(existing: Mapping[str, Any], payload: Mapping[str, Any]) -> bool:
    """True when ``payload`` carries exactly what the stored doc already holds."""
    stored = {k: v for k, v in existing.items() if k not in ("_id", "version")}
    try:
        return json.dumps(stored, sort_keys=True, default=json_default) == json.dumps(
            {k: v for k, v in dict(payload).items() if k != "version"},
            sort_keys=True,
            default=json_default,
        )
    except (TypeError, ValueError):
        return False


_SAVE_CAS_ATTEMPTS = 8


class _WriteSuperseded(Exception):
    """Another writer already stored what this conditional write was for."""


class _ScheduleGone(Exception):
    """The schedule was deleted between this caller's read and its write."""


class _OutcomeStale(Exception):
    """The schedule moved after the run's outcome was decided on it: decide again."""


class ScheduleWriteContended(RuntimeError):
    """A run's write kept losing to other writers; nothing was written blind.

    The run's claim is still held, so the beat that notices the finished job
    finalizes it again.
    """


@dataclass(frozen=True)
class _RunWrite:
    """The conditions a finalizer puts on the write of its own schedule.

    ``superseded(stored)`` holds when another replica's finalizer already
    recorded this run: nothing is written (:class:`_WriteSuperseded`).
    ``reload_if_moved`` is set when the write carries a run outcome decided on
    the loaded copy: if the stored revision moved, the outcome is decided again
    on it (:class:`_OutcomeStale`) instead of being merged over a newer write —
    an operator's rejection, or the plan the finding has to bind to. A guarded
    schedule that is gone raises :class:`_ScheduleGone`: the run was not
    recorded, so nothing about it may be announced.
    """

    schedule_id: str
    superseded: Callable[[PipelineSchedule], bool] | None = None
    reload_if_moved: bool = False


def _save_one_mongo(
    coll: Any,
    sched: PipelineSchedule,
    *,
    guard: _RunWrite | None = None,
    touched: bool = False,
) -> None:
    """Write only what this caller changed, conditional on the stored revision.

    The changed fields are this copy versus the revision it was read at. They
    are applied with ``$set`` under a version CAS, so fields another writer
    changed meanwhile survive. A copy that was read from the store and whose
    document is now gone was deleted concurrently: it is dropped, never
    re-inserted.

    ``guard`` (:class:`_RunWrite`) adds conditions on what is stored once the
    document moved since this copy was read: a run another replica's finalizer
    has recorded is not recorded a second time, and a run outcome decided on
    the old revision is decided again rather than three-way merged.
    """
    from pymongo.errors import DuplicateKeyError

    payload = sched.to_dict()
    payload.pop("_id", None)
    payload.pop("version", None)
    payload["id"] = sched.id
    payload["name_key"] = schedule_name_key(sched.name)
    loaded_version = int(sched.version or 0)
    base = _base_for(sched.id, loaded_version)
    delta: dict[str, Any] = {}
    for _attempt in range(_SAVE_CAS_ATTEMPTS):
        existing = coll.find_one({"_id": sched.id})
        if existing is None:
            if guard is not None:
                raise _ScheduleGone(sched.id)
            if base is not None:
                logging.getLogger(__name__).info(
                    "Schedule %s was deleted concurrently; stale copy not re-inserted",
                    sched.id,
                )
                return
            try:
                result = coll.find_one_and_update(
                    {"_id": sched.id},
                    {"$set": {**bson_safe_document(payload), "version": 1}},
                    upsert=True,
                    return_document=True,
                )
            except DuplicateKeyError as exc:
                if _name_key_conflict(exc):
                    _assert_unique_schedule_name_locked(str(payload.get("name") or ""))
                    raise ValueError(
                        f"A pipeline named “{str(payload.get('name') or '').strip()}” "
                        "already exists. Choose a different name or pass that "
                        "schedule id — duplicate names make run, pause, and delete ambiguous."
                    ) from exc
                continue
            if result is not None:
                _remember_base(_schedule_from_doc(result))
                return
            continue
        current_version = _as_version(existing.get("version"))
        if guard is not None and current_version != loaded_version:
            stored = _schedule_from_doc(existing)
            if guard.superseded is not None and guard.superseded(stored):
                raise _WriteSuperseded(sched.id)
            if guard.reload_if_moved:
                raise _OutcomeStale(sched.id)
        if current_version == loaded_version:
            # The stored doc *is* this copy's base: the diff against it is
            # exactly this caller's change.
            reference = _field_fingerprint(_schedule_from_doc(existing).to_dict())
        elif base is not None:
            reference = base
        else:
            # Base revision unknown (evicted, or a copy never read from this
            # store): fall back to the stored values. Logged — this is the one
            # path that can still apply a stale value.
            logging.getLogger(__name__).warning(
                "Schedule %s saved without its base revision v%s (stored v%s)",
                sched.id,
                loaded_version,
                current_version,
            )
            reference = _field_fingerprint(_schedule_from_doc(existing).to_dict())
        # name_key is a store constraint, not a field on the schedule. The
        # dataclass fingerprint cannot carry it, so without this it looks like
        # a change on every save and a partial $set rewrites the document.
        # The reference stores canonical JSON, the same form _changed_fields
        # compares against — a raw string never compares equal.
        if existing.get("name_key") == payload.get("name_key"):
            reference["name_key"] = _canon(payload["name_key"])
        delta = _changed_fields(payload, reference)
        if not delta:
            if touched:
                # An explicit write that changed no field (a pause of a paused
                # schedule) still moves the revision, so a conditional undo
                # never mistakes it for "nothing happened".
                coll.update_one({"_id": sched.id}, {"$inc": {"version": 1}})
            return
        filt: dict[str, Any] = {"_id": sched.id}
        filt["version"] = (
            current_version if "version" in existing else {"$exists": False}
        )
        result = coll.find_one_and_update(
            filt,
            # A Decimal read back from Decimal128 goes back as Decimal128.
            {"$set": {**bson_safe_document(delta), "version": current_version + 1}},
            return_document=True,
        )
        if result is not None:
            _remember_base(_schedule_from_doc(result))
            return
    if guard is not None:
        # A guarded write is never applied blind: the condition it carries is
        # checked once more on what is stored now, and otherwise it fails.
        latest = coll.find_one({"_id": sched.id})
        if latest is None:
            raise _ScheduleGone(sched.id)
        if guard.superseded is not None and guard.superseded(_schedule_from_doc(latest)):
            raise _WriteSuperseded(sched.id)
        raise ScheduleWriteContended(
            f"Schedule {sched.id} changed under every one of {_SAVE_CAS_ATTEMPTS} "
            "conditional writes; this run's write was not applied."
        )
    # Contended past every retry: apply only this caller's fields, never the
    # whole stale snapshot, and never resurrect a deleted document.
    if delta:
        coll.update_one(
            {"_id": sched.id}, {"$set": bson_safe_document(delta), "$inc": {"version": 1}}
        )


def _save_mongo(
    svc,
    schedules: list[PipelineSchedule],
    *,
    removed_ids: Sequence[str] = (),
    guard: _RunWrite | None = None,
    touched: Sequence[str] = (),
) -> None:
    """Persist schedules as individual docs with three-way-merged version CAS.

    ``removed_ids`` names the schedules this write deletes; nothing else is
    ever removed. Each schedule writes only the fields this caller changed
    since it read the doc (:func:`_save_one_mongo`), so a whole-snapshot save
    cannot clobber another instance's concurrent claim, release or watermark,
    and cannot resurrect a schedule deleted in between.
    """
    db = svc.get_database()
    coll = db["pipeline_schedules"]
    try:
        _ensure_schedule_name_index(coll)
    except Exception:
        logger.exception("Schedule name unique index was not created")
    seen = set()
    for s in schedules:
        seen.add(s.id)
        _save_one_mongo(
            coll, s, guard=guard if guard is not None and guard.schedule_id == s.id else None,
            touched=s.id in touched,
        )
    # Only the ids a caller explicitly deleted are removed. Sweeping every doc
    # absent from this snapshot deleted schedules another instance created
    # between our load and this save.
    gone = [sid for sid in removed_ids if sid and sid not in seen]
    if gone:
        coll.delete_many({"_id": {"$in": gone}})
    # The per-schedule store is authoritative from the first write on, so a legacy
    # blob must never answer a later read (see ``_load_mongo``).
    if seen or gone:
        db["schedule_store"].update_one(
            {"_id": "primary"},
            {"$set": {"superseded_by": "pipeline_schedules"}},
        )


def _load_raw() -> list[PipelineSchedule]:
    svc = _mongo_backend()
    if svc:
        return _load_mongo(svc)
    return _load_schedules_from_file(STORE_PATH)


def _load_all() -> list[PipelineSchedule]:
    """Every schedule; one created before R6 gets its origin (R6).

    A schedule that ran as an upsert (keyed incremental_append, no policy) is
    grandfathered and that stamp is written once, audited. Every other one gets
    ``mode_default`` in memory only: a read never rewrites the store for it,
    and the origin is saved with the schedule's next write (an edit included,
    so an edit to keyed incremental_append is never mistaken for pre-R6).
    """
    from services.schedule_policy_upgrade import (
        audit,
        is_legacy,
        mongo_conditional_stamp,
        needs_stamp,
        stamp,
    )

    rows = _load_raw()
    if not any(needs_stamp(s) for s in rows):
        for sched in rows:
            if is_legacy(sched):
                stamp(sched)  # mode_default, in memory
        return rows
    with _CLAIM_LOCK:
        rows = _load_raw()
        judged = {s.id: {"sync_mode": s.sync_mode, "primary_key": s.primary_key}
                  for s in rows if needs_stamp(s)}
        entries = [(s, stamp(s)) for s in rows if is_legacy(s)]
        due = [s for s, entry in entries if entry is not None]
        if not due:
            return rows
        svc = _mongo_backend()
        try:
            if svc:
                # Conditional per document: a concurrent edit wins, and only the
                # write that landed is audited.
                coll = svc.get_database()["pipeline_schedules"]
                landed = {s.id for s in due if mongo_conditional_stamp(coll, s, judged[s.id])}
            else:
                _save_all(rows, touched=[s.id for s in due])
                landed = {s.id for s in due}
        except Exception:  # noqa: BLE001 - the in-memory stamp still governs this read
            logger.warning("R6 duplicate_policy stamp not saved; retried on the next read",
                           exc_info=True)
            return rows
        for sched, entry in entries:
            if entry is not None and sched.id in landed:
                audit(sched, entry)
        fresh = _load_raw()
        for sched in fresh:
            if is_legacy(sched):
                stamp(sched)
        return fresh


def _save_all(
    schedules: list[PipelineSchedule],
    *,
    removed_ids: Sequence[str] = (),
    guard: _RunWrite | None = None,
    touched: Sequence[str] = (),
) -> None:
    """Persist ``schedules``. ``touched`` names schedules an explicit write was
    for: their revision moves even when no field changed."""
    svc = _mongo_backend()
    if svc:
        _save_mongo(svc, schedules, removed_ids=removed_ids, guard=guard, touched=touched)
        return
    _bump_file_versions(schedules, touched)
    # One process owns the file: every writer loads and saves under the store
    # lock (``_CLAIM_LOCK``), so nothing lands between a caller's read and its
    # write and ``guard`` has nothing left to check. Two processes sharing one
    # file are not supported: they can both record one run and both notify.
    # Atomic replace: ``write_text`` truncated the file first, and a reader in
    # that window parsed nothing and saw no schedules at all (get_schedule ->
    # None; a run's result recorded against "no such schedule" was dropped).
    write_json_atomic(STORE_PATH, {"schedules": [s.to_dict() for s in schedules]})


def _bump_file_versions(schedules: list[PipelineSchedule], touched: Sequence[str]) -> None:
    """The file store keeps a revision like the Mongo one: +1 per write that
    changes a schedule (or is explicitly for it). It stayed 0, so a conditional
    write could not tell "unchanged" from "changed and changed back"."""
    stored = {s.id: s for s in _load_schedules_from_file(STORE_PATH)} if STORE_PATH.exists() else {}
    wanted = set(touched)
    for sched in schedules:
        old = stored.get(sched.id)
        if old is None:
            continue
        base = int(old.version or 0)
        if sched.id in wanted or _state_of(sched) != _state_of(old):
            sched.version = base + 1
        else:
            sched.version = base


def _state_of(sched: PipelineSchedule) -> str:
    return _canon({k: v for k, v in sched.to_dict().items() if k != "version"})


def schedule_overdue_seconds(
    sched: PipelineSchedule, now: datetime | None = None
) -> int:
    """Seconds an enabled, idle schedule is past its due time (0 when not).

    Read-only. QA D11 saw ``next_run_at`` frozen in the past; the cause was a
    claim that never released (MX3-24), not the timestamp. Rewriting the
    timestamp on read hid the stuck claim *and* dropped the one catch-up run
    the beat owes for that slot without counting it as missed. The list now
    reports how late the run is and — via :func:`claim_holder` — what holds it.
    """
    if not sched.enabled or sched.running:
        return 0
    due = _parse_ts(sched.next_run_at)
    if due is None:
        return 0
    if due.tzinfo is None:
        due = due.replace(tzinfo=timezone.utc)
    current = now or schedule_clock.utc_now()
    return max(0, int((current - due).total_seconds()))


def schedule_store_unreadable() -> str:
    """Why the configured schedule store cannot be read right now, or "".

    Read-side only: the engine and the scheduler keep their file fallback. A
    caller that reports on the workspace (Pilot) must not state the fallback's
    rows - or an empty list - as the workspace's pipelines when Mongo is the
    configured store and does not answer, or when the file does not parse.
    """
    try:
        svc = get_mongodb_service()
    except Exception:  # noqa: BLE001 - an unopenable store is the answer itself
        return "the pipeline store did not answer"
    if type(svc).__name__ != "MemoryMongoDBService" and getattr(svc, "client", None) is None:
        return "the pipeline store did not answer"
    if _mongo_backend() is None and STORE_PATH.exists():
        try:
            raw = json.loads(STORE_PATH.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return "the pipeline file could not be read"
        if not isinstance(raw, dict) or not isinstance(raw.get("schedules", []), list):
            return "the pipeline file could not be read"
    return ""


def list_schedules(workspace_filter: WorkspaceFilter | None = None) -> list[PipelineSchedule]:
    """Newest first. ``workspace_filter`` is the caller's tenant scope; ``None``
    is system scope (the scheduler, CDC workers)."""
    rows = _load_all()
    if workspace_filter is not None:
        rows = [s for s in rows if workspace_filter.matches(s.workspace_id)]
    return sorted(rows, key=lambda s: s.created_at, reverse=True)


def get_schedule(schedule_id: str) -> PipelineSchedule | None:
    for s in _load_all():
        if s.id == schedule_id:
            return s
    return None


def schedule_for_job(job_id: str) -> PipelineSchedule | None:
    """The schedule that dispatched ``job_id`` (its claim, last job or history)."""
    jid = str(job_id or "").strip()
    if not jid:
        return None
    for s in _load_all():
        if jid in (str(s.running_job_id or ""), str(s.last_job_id or "")):
            return s
        if any(str(r.get("job_id") or "") == jid for r in (s.run_history or []) if isinstance(r, dict)):
            return s
    return None


def accepted_schedule_sync_mode(sync_mode: str) -> str:
    """Schedule spelling, or the canonical mode an alias resolves to.

    Tokens already stored (``incremental``) keep that spelling. ``incremental_upsert``
    is the Pilot / transfer-tool name for an incremental deduped write; rejecting
    it made upsert schedules impossible to create.
    """
    token = (sync_mode or "").strip().lower().replace("-", "_").replace(" ", "_")
    if token in SYNC_MODES:
        return token
    from services.transfer_policy_values import canonical_sync_mode

    resolved = canonical_sync_mode(token)
    if resolved in SYNC_MODES:
        return resolved
    raise ValueError(f"Invalid sync_mode: {sync_mode}")


def _validate_cadence(
    interval: str, cron: str, tz: str, sync_mode: str, *, check_zone: bool = True
) -> str:
    """Refuse an unusable cadence. ``check_zone=False`` is an update that sets
    neither the zone nor the cadence: a legacy row whose stored zone predates
    validation stays writable (pause, back-off, baseline), and its cron horizon
    is checked in UTC — the zone the scheduler normalises it to
    (``normalize_invalid_timezones``)."""
    cron = (cron or "").strip()
    if interval == "cron":
        # The cadence *is* the expression — a stored preset would contradict
        # it (QA D11/S07: interval=daily beside ``*/3 * * * *``).
        if not cron:
            raise ValueError("interval 'cron' requires a cron expression")
    elif interval not in INTERVALS and rolling_minutes(interval) is None:
        raise ValueError(f"Invalid interval: {interval}")
    sync_mode = accepted_schedule_sync_mode(sync_mode)
    # The zone is checked for every cadence, not only cron: a preset schedule
    # stored ``Mars/Olympus`` (Security 15). One IANA validator for settings
    # and schedules (``workspace_store.validate_timezone``).
    from services.workspace_store import InvalidTimezone, validate_timezone

    if check_zone:
        validate_timezone(tz or "UTC")
    else:
        try:
            validate_timezone(tz or "UTC")
        except InvalidTimezone:
            tz = "UTC"
    if cron:
        try:
            validate_cron(cron)
            # Also validates the timezone against the cron horizon computation.
            _cron_next_run(cron, schedule_clock.utc_now(), tz or "UTC")
        except CronError as exc:
            raise ValueError(str(exc)) from exc
    return sync_mode


def assert_signed_contract(contract_id: str, *, require_signed: bool) -> None:
    """Fail closed when a schedule requires a signed data contract."""
    contract_id = (contract_id or "").strip()
    if not contract_id:
        if require_signed:
            raise ValueError("require_signed_contract is set but no contract_id was provided")
        return
    try:
        from services.contract_store import get_contract_store
        from services.data_contract import ContractStatus
    except ImportError:  # pragma: no cover
        from src.services.contract_store import get_contract_store
        from src.services.data_contract import ContractStatus

    # The run gate reads the same store row as the list, drawer and briefing.
    try:
        from services.contract_read_model import load_contract
    except ImportError:  # pragma: no cover
        load_contract = lambda cid: get_contract_store().get_contract(cid)  # noqa: E731
    contract = load_contract(contract_id)
    if contract is None:
        raise ValueError(f"Contract {contract_id} not found")
    if require_signed and contract.status != ContractStatus.SIGNED:
        raise ValueError(
            f"Contract {contract_id} must be SIGNED before this run "
            f"(current status: {contract.status.value})"
        )


def schedule_bind_summary(sched: Any) -> dict[str, Any]:
    """Read-only bind preview for Pilot list/get. Never invents. Never raises.

    OPEN / unsigned binds still appear so the operator can see why Run is
    refused. Cron and Confirm use ``assert_schedule_run_allowed`` instead.
    """
    try:
        from services.contract_store import bound_contract_preview
    except ImportError:  # pragma: no cover
        from src.services.contract_store import bound_contract_preview

    return bound_contract_preview(
        getattr(sched, "contract_id", None) or "",
        require_signed=bool(getattr(sched, "require_signed_contract", False)),
    )


def _mapping_binding(mappings: list[dict[str, Any]] | None) -> frozenset[tuple[str, str]]:
    """Source/target pairs. Column identity, not confidence or transform spelling."""
    pairs: list[tuple[str, str]] = []
    for mapping in mappings or []:
        if not isinstance(mapping, dict):
            continue
        source = str(
            mapping.get("source") or mapping.get("source_column") or ""
        ).strip().lower()
        target = str(
            mapping.get("target") or mapping.get("target_column") or ""
        ).strip().lower() or source
        if source:
            pairs.append((source, target))
    return frozenset(pairs)


def mappings_bound_to_signed_contract(
    contract_id: str,
    planned: list[dict[str, Any]] | None,
) -> list[dict[str, Any]]:
    """Mappings a schedule stores so a later run matches the signed contract.

    The signed rows are the contract when they name the same source and target
    columns as the plan. A freshly planned confidence or a ``none`` versus
    empty transform is not a different mapping, and storing the plan's copy
    made ``run_schedule_now`` refuse a schedule the operator just bound.
    A different column binding raises the same error the runner raises, so
    Confirm never stages a schedule that cannot run. A contract with no
    stored mappings leaves the plan unchanged.
    """
    planned_rows = [m for m in (planned or []) if isinstance(m, dict)]
    cid = (contract_id or "").strip()
    if not cid:
        return planned_rows
    try:
        from services.contract_store import get_contract_store
        from services.schema_fingerprint import fingerprint_mappings
    except ImportError:  # pragma: no cover
        from src.services.contract_store import get_contract_store
        from src.services.schema_fingerprint import fingerprint_mappings

    contract = get_contract_store().get_contract(cid)
    if contract is None:
        return planned_rows
    contracted = [
        m for m in (getattr(contract, "mappings", None) or []) if isinstance(m, dict)
    ]
    if not contracted:
        return planned_rows
    if _mapping_binding(planned_rows) != _mapping_binding(contracted):
        expected = fingerprint_mappings(contracted)
        actual = fingerprint_mappings(planned_rows)
        raise ValueError(
            f"Schedule mappings do not match signed contract {cid} "
            f"(contract {expected[:12]} vs schedule {actual[:12]}). "
            "Open Validate and persist the approved mapping, or re-sign the contract."
        )
    return contracted


def assert_schedule_mapping_matches_contract(sched: Any) -> None:
    """Refuse a beat when the schedule mapping hash drifted from the signed contract.

    Contracts with no stored mappings skip this bind — we do not invent a
    fingerprint. Empty-mapping park stays a separate plan-change gate.
    """
    cid = (getattr(sched, "contract_id", None) or "").strip()
    if not cid:
        return
    try:
        from services.contract_store import get_contract_store
        from services.schema_fingerprint import fingerprint_mappings
    except ImportError:  # pragma: no cover
        from src.services.contract_store import get_contract_store
        from src.services.schema_fingerprint import fingerprint_mappings

    contract = get_contract_store().get_contract(cid)
    if contract is None:
        return
    contracted = [m for m in (getattr(contract, "mappings", None) or []) if isinstance(m, dict)]
    if not contracted:
        return
    expected = fingerprint_mappings(contracted)
    actual = fingerprint_mappings(
        [m for m in (getattr(sched, "mappings", None) or []) if isinstance(m, dict)]
    )
    if expected != actual:
        raise ValueError(
            f"Schedule mappings do not match signed contract {cid} "
            f"(contract {expected[:12]} vs schedule {actual[:12]}). "
            "Open Validate and persist the approved mapping, or re-sign the contract."
        )


def assert_schedule_run_allowed(sched: Any) -> dict[str, Any]:
    """Fail-closed SIGNED + breaker for a scheduled run. Returns bind preview.

    Cron, Pilot staging, and Pilot Confirm share this check. An unbound
    schedule returns ``{}`` so enforce stays unset (same as Studio).
    """
    cid = (getattr(sched, "contract_id", None) or "").strip()
    require = bool(getattr(sched, "require_signed_contract", False))
    if cid or require:
        assert_signed_contract(cid, require_signed=require)
    if cid:
        try:
            from services.contract_store import assert_contract_breaker_allows
        except ImportError:  # pragma: no cover
            from src.services.contract_store import assert_contract_breaker_allows

        assert_contract_breaker_allows(cid)
        assert_schedule_mapping_matches_contract(sched)
    return schedule_bind_summary(sched)


_CALLABLE_PLAN_KEYS = frozenset({
    "sync_mode", "source_read_mode", "source_query", "procedure_call", "procedure_params",
    "stream_contracts", "enabled", "source_table", "source_connector_id",
})


def _assert_callable_schedule_sync(data: Mapping[str, Any] | None, sync_mode: str) -> None:
    """Refuse an unhonourable CALL/SELECT, and CDC/SCD2/mirror on a callable extract.

    QA C3: the save goes through the same intake as a fire
    (``services.callable_intake``). One stream contract's CALL/SELECT is the
    schedule's source. An unknown mode word, or a callable word with no
    statement, raises ``CallablePlacementError``, which routes answer with 422.
    The stored payload is not rewritten.
    """
    from services.callable_intake import apply_callable_intake
    from services.procedure_source import callable_sync_refusal, source_read_mode_of

    view = {k: (data or {}).get(k) for k in
            ("source_read_mode", "source_query", "procedure_call", "procedure_params")}
    apply_callable_intake(view, [dict(c) if isinstance(c, Mapping) else c
                                 for c in ((data or {}).get("stream_contracts") or [])])
    reason = callable_sync_refusal(sync_mode, source_read_mode=source_read_mode_of(view))
    if reason:
        raise ValueError(reason)


def _assert_cursor_semantics(data: Mapping[str, Any] | None) -> None:
    """Refuse a cursor meaning the product does not define.

    Whether the declaration is *sufficient* for the sync mode is the g9 gate's
    call at run time (it depends on validation mode and the live schema); an
    unknown word is refused here so it never reaches a run.
    """
    from services.cursor_semantics import CURSOR_SEMANTICS

    value = str((data or {}).get("cursor_semantics") or "").strip().lower()
    if value and value not in CURSOR_SEMANTICS:
        raise ValueError(
            f"Unknown cursor semantics '{value}' — declare one of: "
            + ", ".join(sorted(CURSOR_SEMANTICS))
        )


def find_studio_replay_target(
    schedule_id: str | None,
    source_connector_id: str,
    dest_connector_id: str,
    source_table: str,
    dest_table: str,
    *,
    workspace_id: str = "",
) -> PipelineSchedule | None:
    """The parked draft Studio must persist mappings onto — not a new pipeline.

    An explicit schedule id (inbox → Studio) wins. Otherwise only a unique
    empty-mapping draft on the *same route* (same connectors, same source and
    destination tables, same workspace) is the same pipeline.

    A "same connector pair, any tables" fallback used to stand in as well, so
    a plain API create could silently rewrite an unrelated draft on the same
    connectors and answer 201 with that draft's id (QA round 11, SC5 side
    bug). Ambiguous matches return None so a sibling draft is never hijacked.
    """
    from services.schedule_mapping_contract import persisted_mapping_rows

    sid = str(schedule_id or "").strip()
    if sid:
        existing = get_schedule(sid)
        if existing:
            return existing
    src = str(source_connector_id or "").strip()
    dst = str(dest_connector_id or "").strip()
    if not src or not dst:
        return None
    ws = str(workspace_id or "")
    same_route = [
        s
        for s in list_schedules()
        if str(s.source_connector_id or "") == src
        and str(s.dest_connector_id or "") == dst
        and str(s.source_table or "") == str(source_table or "")
        and str(s.dest_table or "") == str(dest_table or "")
        and str(s.workspace_id or "") == ws
        and not persisted_mapping_rows(s.mappings)
    ]
    return same_route[0] if len(same_route) == 1 else None


def schedule_name_key(name: str) -> str:
    """Case-folded identity used by the unique name constraint."""
    return (name or "").strip().lower()


def assert_unique_schedule_name(name: str, *, exclude_id: str = "") -> None:
    """Refuse a second pipeline with the same name.

    Name lookup is exact. Two rows named ``Nightly`` used to let pause, run,
    and delete pick one of them with no question. Comparison is
    case-insensitive; the stored spelling is unchanged. Blank names are
    drafts and are not part of this contract.

    Callers that insert or rename hold :data:`_NAME_LOCK` across this check
    and the following write. Mongo also has a unique index on ``name_key``,
    so two processes cannot both commit the same name.
    """
    with _NAME_LOCK:
        _assert_unique_schedule_name_locked(name, exclude_id=exclude_id)


def _assert_unique_schedule_name_locked(name: str, *, exclude_id: str = "") -> None:
    needle = schedule_name_key(name)
    if not needle:
        return
    exclude = (exclude_id or "").strip()
    clashes = [
        s
        for s in _load_all()
        if schedule_name_key(s.name) == needle and s.id != exclude
    ]
    if not clashes:
        return
    shown = ", ".join(f"{s.name} ({s.id})" for s in clashes[:5])
    raise ValueError(
        f"A pipeline named “{name.strip()}” already exists ({shown}). "
        "Choose a different name or pass that schedule id — "
        "duplicate names make run, pause, and delete ambiguous."
    )


def _name_key_conflict(exc: BaseException) -> bool:
    details = getattr(exc, "details", None) or {}
    pattern = details.get("keyPattern") if isinstance(details, dict) else None
    if isinstance(pattern, dict) and "name_key" in pattern:
        return True
    return "name_key" in str(exc)


def _ensure_schedule_name_index(coll: Any) -> None:
    """Unique ``name_key`` so two confirms cannot both insert the same name.

    File and in-memory fakes have no index API. The process lock still covers
    them; only a real collection can enforce the constraint across processes.
    """
    global _NAME_INDEX_READY
    if _NAME_INDEX_READY:
        return
    create = getattr(coll, "create_index", None)
    if not callable(create):
        return
    create(
        "name_key",
        unique=True,
        name="pipeline_schedules_name_key",
        partialFilterExpression={"name_key": {"$gt": ""}},
    )
    _NAME_INDEX_READY = True


def _assert_dest_pipeline_ownership(
    payload: dict[str, Any], *, exclude_id: str | None = None
) -> None:
    """D104: refuse a second enabled pipeline on a destination table another
    enabled pipeline already writes — unless the operator explicitly
    acknowledges the shared destination.

    Silent acceptance surfaced only at run time as a key collision (pipeline
    A's unique index rejects pipeline B's append) with misleading guidance.
    Store-level enforcement delegates to ``conflicting_dest_writers`` — the
    canonical conflict lookup the plan layer already runs — so paths that do
    not plan (direct store writes, update_schedule retargets) get the same
    one-table-one-writer contract.
    """
    if bool(payload.get("shared_destination_acknowledged")):
        return
    dst = str(payload.get("dest_connector_id") or "").strip()
    table = str(payload.get("dest_table") or "").strip()
    if not dst or not table or not bool(payload.get("enabled", True)):
        return
    owners = conflicting_dest_writers(
        dst,
        table,
        exclude_schedule_id=str(exclude_id or ""),
        dest_schema=str(payload.get("dest_schema") or ""),
        dest_database=str(payload.get("dest_database") or ""),
    )
    if not owners:
        return
    names = describe_dest_conflicts(owners, limit=len(owners))
    raise ValueError(
        f"Destination table '{table}' is already written by enabled "
        f"pipeline(s) {names}: a second pipeline on one destination "
        "collides at run time (key conflicts, order-dependent overwrites). "
        "Disable or retarget the other pipeline, or pass "
        "shared_destination_acknowledged=true to accept the shared "
        "destination explicitly."
    )


def _guard_schedule_destination(connector_id: str, table: str) -> None:
    """Refuse a destination name the writer would silently rename (R4-D10).

    A missing connector has no type yet, so the check waits until the route
    is known. File and document destinations keep their own name rules.
    """
    kind = ""
    try:
        from services.connector_store import get_connector

        doc = get_connector(connector_id) or {}
        if isinstance(doc, dict):
            kind = str(doc.get("type") or doc.get("format") or "")
    except Exception:
        kind = ""
    if not kind:
        return
    from connectors.sql_identifiers import unsafe_destination_identifier_reason

    reason = unsafe_destination_identifier_reason(kind, table)
    if reason:
        raise ValueError(reason)


def _refuse_unavailable_destination(data: Mapping[str, Any]) -> None:
    """D276: a schedule into a destination this host refuses (on the hosted cloud:
    SQLite, a local DuckDB file, a local Iceberg warehouse/catalog).

    Every run would be refused at its preflight, so the save is refused now.
    """
    from services.local_file_policy import endpoint_local_destination_refusal

    refusal = endpoint_local_destination_refusal(
        {"connector_id": data.get("dest_connector_id"), "database": data.get("dest_database")},
        workspace_id=str(data.get("workspace_id") or "") or None,
    )
    if refusal:
        raise ValueError(refusal)


def _assert_schedule_connectors_allowed(data: Mapping[str, Any], *, require_taps: bool) -> None:
    """Refuse a schedule over an admin-only connector for a non-admin request principal.

    ``require_taps`` also refuses a Singer endpoint while taps are disabled
    (``singer_taps_dir_unset``), so a schedule that could never fire is not saved.
    """
    from services.request_principal import assert_bound_principal_may_use_endpoints

    assert_bound_principal_may_use_endpoints(
        data.get("workspace_id") or None,
        {"connector_id": data.get("source_connector_id")},
        {"connector_id": data.get("dest_connector_id")},
        require_taps=require_taps,
    )


def _stamp_request_workspace(data: dict[str, Any]) -> dict[str, Any]:
    """Give a schedule created inside a request the workspace that request writes to.

    The MCP ``create_schedule`` → ``confirm_action`` path handed the store a
    payload with no ``workspace_id``. The row was saved unscoped: the scheduler
    (system scope) ran it and the destination-conflict check (every row) saw
    it, while GET, list and DELETE — scoped to the caller's workspace — all
    answered 404 (QA Snowflake D12). A request-bound write now lands in the
    workspace the request resolved; system writers (no bound scope) keep
    whatever the payload says.
    """
    if str(data.get("workspace_id") or "").strip():
        return data
    from services.workspace_filter import current_workspace_stamp

    stamp = str(current_workspace_stamp() or "").strip()
    return {**data, "workspace_id": stamp} if stamp else data


def create_schedule(
    data: dict[str, Any],
    *,
    refuse_empty_enable: bool = False,
    refuse_unrunnable_mappings: bool = False,
    warnings: list[str] | None = None,
) -> PipelineSchedule:
    """Create one schedule.

    ``refuse_unrunnable_mappings`` — a user-facing save (REST, GitOps/import,
    chat Confirm): mapping rows every run would refuse (G4 floor, Execute
    review gate) are a 422 naming them, not a schedule that fails on its first
    beat (QA C10).

    ``refuse_empty_enable`` — the caller asked for ``enabled: true`` in so many
    words (REST create). A schedule without mappings cannot be armed, so that
    request is refused with ``EMPTY_MAPPING_CONTRACT`` instead of being stored
    disabled behind the caller's back (QA SC7). Without it, an empty-mapping
    schedule is saved as a disabled draft and says so in ``warnings``.

    ``warnings`` collects what the caller must be told but that does not refuse
    the save (draft saved disabled; source table unverifiable).
    """
    from services.connector_request_limits import refuse_control_characters
    from services.transfer_policy_values import canonicalize_policy_fields

    refuse_control_characters("Pipeline name", data.get("name"))
    # QA r12 bugs 6/7: refuse an unknown validation_mode / schema_policy at the
    # store every route shares (REST, MCP create_schedule, GitOps apply).
    data = canonicalize_policy_fields(data)
    data = _stamp_request_workspace(data)
    _assert_schedule_connectors_allowed(data, require_taps=bool(data.get("enabled", True)))
    _refuse_unavailable_destination(data)
    payload = dict(data)
    from services.duplicate_policy import validate_schedule_file_policy

    policy, dedupe = validate_schedule_file_policy(
        str(payload.get("duplicate_policy") or ""),
        str(payload.get("in_file_dedupe") or "block"),
        primary_key=str(payload.get("primary_key") or ""),
    )
    payload["duplicate_policy"] = policy
    payload["in_file_dedupe"] = dedupe
    _refuse_keep_last_that_cannot_run(payload)
    _refuse_dedupe_skip_that_cannot_run(payload)
    replay_id = str(payload.pop("replay_schedule_id", "") or "").strip()
    interval, cron = canonicalize_cadence(
        str(payload.get("interval") or "daily"),
        str(payload.get("cron") or ""),
    )
    tz = (payload.get("timezone") or "UTC").strip() or "UTC"
    sync_mode = payload.get("sync_mode") or "full_refresh_overwrite"
    sync_mode = _validate_cadence(interval, cron, tz, sync_mode)
    contract_id = (payload.get("contract_id") or "").strip()
    require_signed = bool(payload.get("require_signed_contract", bool(contract_id)))
    if contract_id or require_signed:
        assert_signed_contract(contract_id, require_signed=require_signed)
    _assert_callable_schedule_sync(payload, sync_mode)
    _assert_cursor_semantics(payload)
    from services.transform_binding import apply_schedule_binding

    payload = apply_schedule_binding(payload)
    _refuse_history_route_recipe(payload, sync_mode)
    from services.schedule_mapping_contract import persisted_mapping_rows

    rows = persisted_mapping_rows(payload.get("mappings"))
    if refuse_empty_enable and bool(payload.get("enabled", True)) and not rows:
        from services.api_errors import ApiError
        from services.schedule_mapping_contract import (
            EMPTY_MAPPING_CODE,
            EMPTY_MAPPING_CORRECTIVE,
            EMPTY_MAPPING_REFUSAL,
        )

        raise ApiError(
            422,
            EMPTY_MAPPING_CODE,
            f"enabled: true was requested, but {EMPTY_MAPPING_REFUSAL[0].lower()}"
            f"{EMPTY_MAPPING_REFUSAL[1:]} Send enabled: false to save a draft. "
            f"{EMPTY_MAPPING_CORRECTIVE}",
        )
    if refuse_unrunnable_mappings:
        # A mapping every run would refuse is refused now, by the same G4 floor
        # and Execute review gate (QA C10) — on every create path, including
        # the one that persists onto an existing draft below.
        from services.schedule_mapping_contract import assert_schedule_mappings_executable

        assert_schedule_mappings_executable(rows, str(payload.get("validation_mode") or "strict"))
    if rows:
        target = find_studio_replay_target(
            replay_id,
            str(payload.get("source_connector_id") or ""),
            str(payload.get("dest_connector_id") or ""),
            str(payload.get("source_table") or ""),
            str(payload.get("dest_table") or ""),
            workspace_id=str(payload.get("workspace_id") or ""),
        )
        if target and (target.workspace_id or "") != str(payload.get("workspace_id") or ""):
            raise PermissionError(
                "replay_schedule_id names a schedule in another workspace"
            )
        if target:
            patch = {k: v for k, v in payload.items() if k != "id"}
            patch["interval"] = interval
            patch["cron"] = cron
            patch["timezone"] = tz
            patch["sync_mode"] = sync_mode
            patch["contract_id"] = contract_id
            patch["require_signed_contract"] = require_signed
            if "enabled" not in patch and (
                schedule_is_enabled(target)
                or str(target.enabled_note or "").startswith("Created disabled")
            ):
                # Create defaults to enabled. A draft parked only because it
                # had no mappings goes live once they arrive; a schedule the
                # operator paused stays paused (D379).
                patch["enabled"] = True
            updated = update_schedule(
                target.id, patch, refuse_unrunnable_mappings=refuse_unrunnable_mappings
            )
            if updated:
                return updated
    enabled = coerce_enabled(payload.get("enabled", True))
    enabled_note = str(payload.get("enabled_note") or "")
    if enabled and not rows:
        # Draft is allowed. Enabling an empty-mapping schedule invents _auto_map.
        enabled = False
        from services.schedule_mapping_contract import EMPTY_MAPPING_CORRECTIVE

        enabled_note = (
            "Created disabled: enabling now would need column mappings that "
            "are not on this schedule. " + EMPTY_MAPPING_CORRECTIVE
        )
    elif rows:
        enabled_note = ""
    if enabled_note and warnings is not None:
        warnings.append(enabled_note)
    from services.schedule_cdc_log_guard import assert_schedule_cdc_log_capture
    from services.schedule_source_probe import assert_schedule_source

    # Outside the name lock: a catalog round trip must not serialise saves.
    # A replayed save returned above, after its own (single) probe.
    assert_schedule_cdc_log_capture({**payload, "sync_mode": sync_mode})
    assert_schedule_source(payload, armed=enabled, warnings=warnings)
    with _NAME_LOCK:
        _assert_unique_schedule_name_locked(str(payload.get("name") or ""))
        schedules = _load_all()
        from services.schedule_policy_upgrade import ORIGIN_MODE_DEFAULT

        created_payload = {
            **payload,
            # R6: an empty duplicate_policy follows the sync mode from now on.
            "duplicate_policy_origin": str(payload.get("duplicate_policy_origin") or "")
            or ORIGIN_MODE_DEFAULT,
            "id": str(uuid.uuid4()),
            "interval": interval,
            "cron": cron,
            "timezone": tz,
            "sync_mode": sync_mode,
            "contract_id": contract_id,
            "require_signed_contract": require_signed,
            "enabled": enabled,
            "enabled_note": enabled_note,
            # Stored since DW-D442: this schedule states its row filter ({} = none).
            "source_filter_recorded": True,
        }
        from services.schedule_decision_stamp import align_schedule_decision_hash

        align_schedule_decision_hash(created_payload)
        from services.stamp_key_records import record_schedule

        # Review 3 item 1: a stamp brought by a new schedule names no key set.
        record_schedule(created_payload, trusted_rows=False, strict=True)
        sched = PipelineSchedule.from_dict(created_payload)
        _guard_schedule_destination(sched.dest_connector_id, sched.dest_table)
        _assert_dest_pipeline_ownership(payload)
        sched.next_run_at = next_run_for(sched) if sched.enabled else None
        schedules.append(sched)
        _save_all(schedules)
        return sched


_VALIDATE_IDENTITY_HASH_KEYS = (
    "approved_shape_recipe_hash",
    "approved_set_hash",
    "approved_decision_artifact_hash",
    "approved_ddl_identity_hash",
)


def drop_blank_validate_identity(data: dict[str, Any]) -> dict[str, Any]:
    """Empty hash / empty recipe on PATCH is omit, not wipe.

    FastAPI ``"" is not None`` would otherwise clear Studio stamps on an
    unrelated edit. Re-Validate still overwrites with a non-empty hash.
    """
    out = dict(data)
    for key in _VALIDATE_IDENTITY_HASH_KEYS:
        if key in out and not str(out.get(key) or "").strip():
            out.pop(key)
    recipe = out.get("shape_recipe")
    if recipe is not None and not (isinstance(recipe, dict) and recipe):
        out.pop("shape_recipe")
    return out


#: Fields the Studio Validate stamp was taken against. Editing any of them
#: describes a different route than the one that was approved.
_STAMPED_ROUTE_KEYS = (
    "source_connector_id",
    "source_table",
    "dest_connector_id",
    "dest_table",
    "dest_schema",
    "dest_database",
    "mappings",
    "stream_contracts",
    "sync_mode",
)


FILTER_EDIT_STAMP_DROPPED = (
    "The row filter changed, and Validate did not approve this pipeline with the new filter, "
    "so its Validate approval was removed. Runs apply the new filter; run Validate to approve it."
)


def _drop_stamp_on_filter_edit(current: PipelineSchedule, data: Mapping[str, Any], merged: dict[str, Any]) -> str:
    """Keep a stamp across a filter edit only when Validate approved the new filter (DW-D442)."""
    if "source_filter" not in data or dict(merged.get("source_filter") or {}) == dict(current.source_filter or {}):
        return ""
    stamp = str(merged.get("approved_decision_artifact_hash") or "").strip()
    if not stamp:
        return ""
    from services.schedule_decision_stamp import drop_unrecorded_stamp

    if drop_unrecorded_stamp({"approved_decision_artifact_hash": stamp}, merged) is None:
        return ""  # a recorded Validate approved these rows under this filter
    merged["approved_decision_artifact_hash"] = ""
    merged["approved_ddl_identity_hash"] = ""
    return FILTER_EDIT_STAMP_DROPPED


def _route_stamp_is_stale(current: PipelineSchedule, merged: dict[str, Any]) -> bool:
    """True when this edit moved the route the Decision Artifact was hashed for."""
    before = current.to_dict()
    return any(merged.get(key) != before.get(key) for key in _STAMPED_ROUTE_KEYS)


def resolve_machine_interval(data: dict[str, Any], stored: str) -> str:
    """Runner token. A displayed cadence label is not a new preset.

    ``interval_preset`` wins. ``hourly`` / ``daily`` / ``weekly`` in
    ``interval`` is a preset change. A sentence such as ``Every 5 minutes
    UTC`` is the label a client echoed from GET, and it keeps the stored
    preset. Any other token is still an invalid interval.
    """
    raw_preset = data.get("interval_preset")
    if raw_preset is not None and str(raw_preset).strip():
        preset = str(raw_preset).strip().lower()
        if preset not in INTERVALS and preset != "cron" and rolling_minutes(preset) is None:
            raise ValueError(f"Invalid interval: {raw_preset}")
        return preset
    if "interval" not in data:
        return stored if _known_interval(stored) else "daily"
    spoken_raw = str(data.get("interval") or "").strip()
    spoken = spoken_raw.lower()
    if spoken in INTERVALS or spoken == "cron" or rolling_minutes(spoken) is not None:
        return spoken
    if " " in spoken_raw:
        return stored if _known_interval(stored) else "daily"
    raise ValueError(f"Invalid interval: {spoken_raw}")


def project_operator_cadence(data: dict[str, Any]) -> dict[str, Any]:
    """Outward schedule JSON. Persistence keeps the runner token.

    When a cron is stored, the field operators read (``interval``) is the
    cadence label. ``interval_preset`` stays hourly/daily/weekly.
    """
    preset = str(data.get("interval") or "")
    cron = str(data.get("cron") or "").strip()
    label = str(data.get("cadence_label") or "")
    out = dict(data)
    # A row stored before cron became its own preset still reads as cron.
    out["interval_preset"] = "cron" if cron and rolling_minutes(preset) is None else preset
    if cron and label:
        out["interval"] = label
    elif rolling_minutes(preset) is not None and label:
        out["interval"] = label
    return out


_SOURCE_KEYS = frozenset(
    {"source_connector_id", "source_table", "source_read_mode", "procedure_call", "source_query"}
)


TIMEZONE_NORMALIZED_ACTION = "schedule.timezone.normalized"


#: Below this many zones (or without a backward link resolving) the zone
#: database is incomplete: a valid alias would read as invalid, so nothing
#: is normalised (S4a, second review). ``tzdata`` in requirements.txt makes
#: the database independent of the host OS.
_HEALTHY_ZONE_COUNT = 400
TIMEZONE_NORMALIZATION_CLAIM = "schedule_timezone_normalization"
TIMEZONE_NORMALIZATION_THROTTLE = timedelta(minutes=10)


def zone_database_healthy() -> bool:
    """Whether this host can judge zone validity (IANA links included)."""
    from zoneinfo import ZoneInfo, available_timezones

    try:
        ZoneInfo("America/New_York")
        ZoneInfo("US/Eastern")  # a ``backward`` link: absent on trimmed OS zone data
    except Exception:  # noqa: BLE001 — any failure means "cannot judge"
        return False
    return len(available_timezones()) >= _HEALTHY_ZONE_COUNT


def normalize_invalid_timezones(
    *, actor: str = "system:schedule-timezone", force: bool = False
) -> list[dict[str, str]]:
    """One-time repair of stored zones that are not IANA zones, on the record.

    Rows written before zones were validated (Security 15) could hold
    ``Mars/Olympus``. Each such row's zone becomes UTC and — because a UTC
    cadence is a time nobody chose — an enabled row is **paused** (no
    ``next_run_at``; a disabled row never gets one), with a skipped entry in
    its run history naming the reason, and a ``schedule.timezone.normalized``
    audit event (from, to, paused) in its workspace. Guards:

    * nothing is rewritten unless the zone database is healthy (an incomplete
      host database would turn valid aliases like ``Asia/Calcutta`` into UTC);
    * it runs once per deployment (Mongo claim), not on every start;
    * each write is conditional on the stored value still being the invalid
      one, so a user's PATCH in between wins.
    """
    from services.audit_log import append_audit_event
    from services.maintenance_claim import claim_run
    from services.workspace_store import InvalidTimezone, validate_timezone

    if not zone_database_healthy():
        logger.warning("Schedule zone normalisation skipped: this host's zone database is incomplete")
        return []
    # A short throttle, not a once-ever claim: the per-row write is conditional
    # (idempotent), so a crash mid-run or rows that arrive later (a restore, an
    # import, a rolling deploy) are repaired by the next start (review 3).
    if not force and claim_run(TIMEZONE_NORMALIZATION_CLAIM, TIMEZONE_NORMALIZATION_THROTTLE) is False:
        return []
    repaired: list[dict[str, str]] = []
    for sched in list_schedules():
        stored = sched.timezone or ""
        zone = stored.strip()
        if not zone:
            continue
        try:
            validate_timezone(zone)
            continue
        except InvalidTimezone:
            pass
        # Matched on the RAW stored value (whitespace included).
        changed = _normalize_zone_if_unchanged(sched.id, stored)
        if changed is None:
            continue
        row = {"schedule_id": sched.id, "from": zone, "to": "UTC", "paused": changed}
        repaired.append(row)
        append_audit_event(
            action=TIMEZONE_NORMALIZED_ACTION,
            resource=f"schedule:{sched.id}",
            actor=actor,
            level="warn",
            outcome="succeeded",
            workspace_id=sched.workspace_id or None,
            details={**row, "reason": "stored zone is not an IANA time zone"},
        )
        if changed:
            _notify_zone_pause(sched, zone)
    return repaired


def _notify_zone_pause(sched: PipelineSchedule, invalid_zone: str) -> None:
    """Tell the schedule's workspace channels it was paused (S4b), never raising."""
    try:
        from services.notification_service import notify_workspace

        text = (
            f"Schedule {sched.name!r} was paused: its stored time zone {invalid_zone!r} is not "
            "an IANA zone, so it was set to UTC rather than run at times nobody chose. "
            "Set the intended zone and re-enable it."
        )
        notify_workspace(
            sched.workspace_id or "",
            {
                "event": "schedule.paused",
                "reason_code": "timezone_normalized",
                "title": f"Schedule paused: {sched.name}",
                "text": text,
                "schedule_id": sched.id,
                "schedule_name": sched.name,
                "workspace_id": sched.workspace_id or "",
                "from_timezone": invalid_zone,
                "to_timezone": "UTC",
            },
        )
    except Exception:  # noqa: BLE001 — the pause and its audit event stand
        logger.warning("Pause notification for schedule %s failed", sched.id, exc_info=True)


def _normalize_zone_if_unchanged(schedule_id: str, invalid_zone: str) -> bool | None:
    """Set the zone to UTC and pause the row, only if it still holds ``invalid_zone``.

    Returns whether the row was paused (it was enabled), or ``None`` when the
    stored zone had already changed (a PATCH won) or the row is gone.
    """
    note = {
        "status": "skipped",
        "reason_code": "timezone_normalized",
        "reason": (
            f"The stored time zone {invalid_zone!r} is not an IANA zone; it was set to UTC "
            "and the schedule was paused. Set the intended zone, then re-enable it."
        ),
        "started_at": _now(),
        "finished_at": _now(),
    }
    svc = _mongo_backend()
    if svc:
        coll = svc.get_database()["pipeline_schedules"]
        # Match the RAW stored value: the loaded row may have been normalised
        # (stripped) on read, the document still holds what was written.
        raw = (coll.find_one({"_id": schedule_id}, {"timezone": 1}) or {}).get("timezone")
        if not isinstance(raw, str) or raw.strip() != invalid_zone.strip():
            return None
        before = coll.find_one_and_update(
            {"_id": schedule_id, "timezone": raw},
            {"$set": {"timezone": "UTC", "enabled": False, "next_run_at": None},
             "$push": {"run_history": {"$each": [note], "$slice": -RUN_HISTORY_LIMIT}}},
        )
        return None if before is None else bool(before.get("enabled"))
    with _NAME_LOCK:
        schedules = _load_all()
        for s in schedules:
            if s.id != schedule_id:
                continue
            if (s.timezone or "").strip() != invalid_zone.strip():
                return None
            was_enabled = bool(s.enabled)
            s.timezone, s.enabled, s.next_run_at = "UTC", False, None
            s.run_history = (list(s.run_history or []) + [note])[-RUN_HISTORY_LIMIT:]
            _save_all(schedules)
            return was_enabled
    return None


#: What the change-log question (g9c) is judged on, besides the sync mode.
_CDC_LOG_KEYS = frozenset({*_PLAN_ROUTE_KEYS, "primary_key", "cursor_semantics"})


def _cdc_log_question_changed(
    current: PipelineSchedule, data: Mapping[str, Any], merged: Mapping[str, Any], enabling: bool
) -> bool:
    """Enabling a CDC route, editing what g9c reads, or turning a route into CDC."""
    from services.schedule_cdc_log_guard import is_cdc_schedule

    if not is_cdc_schedule(merged):
        return False
    return enabling or _cdc_log_inputs_edited(current, data) or not is_cdc_schedule(current.to_dict())


def _cdc_log_inputs_edited(current: PipelineSchedule, data: Mapping[str, Any]) -> bool:
    """The edit changes something the change-log answer is given for."""
    return any(
        key in data and data[key] != getattr(current, key, None)
        for key in (*_CDC_LOG_KEYS, "sync_mode")
    )


#: The code of a CDC edit whose route moved while its change log was asked.
CDC_ROUTE_MOVED_CODE = "SCHEDULE_CHANGED_DURING_SAVE"

#: How a moved change-log input is named to the operator.
_CDC_LOG_KEY_LABELS = {
    "mappings": "column mappings",
    "stream_contracts": "stream contracts",
    "cursor_column": "cursor column",
    "source_connector_id": "source connection",
    "source_table": "source table",
    "primary_key": "primary key",
    "cursor_semantics": "cursor semantics",
    "sync_mode": "sync mode",
}


def _cdc_log_basis(merged: Mapping[str, Any]) -> list[tuple[str, Any]]:
    """What the change-log answer was given for: the route keys and the sync mode."""
    return [(key, merged.get(key)) for key in sorted({*_CDC_LOG_KEYS, "sync_mode"})]


def _refuse_moved_cdc_route(
    current: PipelineSchedule, data: Mapping[str, Any], basis: list[tuple[str, Any]]
) -> None:
    """Under the lock: the CDC route about to be stored is the one judged outside it.

    The change-log probe runs outside the lock on the row read before it. Two
    edits in flight (one turning on CDC, one moving the source) could each be
    judged on a row the other changed, and store a CDC route nobody probed
    (D422 delta review MED-1). The probe is never repeated under the lock: the
    later edit is refused and retried, which asks the question again.
    """
    from services.schedule_cdc_log_guard import is_cdc_schedule

    merged = {**current.to_dict(), **data}
    if not is_cdc_schedule(merged):
        return
    moved = [key for (key, was), (_, now) in zip(basis, _cdc_log_basis(merged)) if was != now]
    if not moved:
        return
    from services.api_errors import ApiError

    names = [_CDC_LOG_KEY_LABELS.get(key, key) for key in moved]
    named = names[0] if len(names) == 1 else ", ".join(names[:-1]) + " and " + names[-1]
    raise ApiError(
        409,
        CDC_ROUTE_MOVED_CODE,
        f"This edit was not saved, because another edit changed this schedule's {named} "
        "while its source's change log was being checked for this edit. Reload the "
        "schedule and save your edit again.",
        extra={"changed_fields": moved},
    )


def update_schedule(
    schedule_id: str,
    data: dict[str, Any],
    *,
    warnings: list[str] | None = None,
    refuse_unrunnable_mappings: bool = False,
) -> PipelineSchedule | None:
    """Update one schedule. The name lock covers the uniqueness check and the write.

    Enabling a schedule, or pointing an enabled one at another source, asks the
    source catalog first (QA SC5) — outside the lock, so a slow source cannot
    stall every other schedule write.
    """
    from services.connector_request_limits import refuse_control_characters
    from services.transfer_policy_values import canonicalize_policy_fields

    if "name" in data:
        refuse_control_characters("Pipeline name", data.get("name"))
    data = canonicalize_policy_fields(data)
    if "source_filter" in data:
        from services.schedule_mapping_contract import SchedulePlanBlocked
        from services.schedule_request_fields import (
            SOURCE_FILTER_REFUSED_CODE,
            schedule_filter_shape_refusal,
        )

        shape = schedule_filter_shape_refusal(data.get("source_filter"))
        if shape:
            # A GitOps / store caller with a string filter: refused by name,
            # as create refuses it (DW-D442 review).
            raise SchedulePlanBlocked(422, SOURCE_FILTER_REFUSED_CODE, shape, extra={"field": "source_filter"})
        # The edit states the row filter: the schedule now records it (DW-D442).
        data = {**data, "source_filter": dict(data.get("source_filter") or {}),
                "source_filter_recorded": True}
    current = get_schedule(schedule_id)
    basis = None
    if current is not None:
        merged = {**current.to_dict(), **data}
        armed = bool(merged.get("enabled"))
        enabling = armed and not current.enabled
        source_changed = any(
            key in data and data[key] != getattr(current, key, None) for key in _SOURCE_KEYS
        )
        if enabling or source_changed:
            from services.schedule_source_probe import assert_schedule_source

            assert_schedule_source(merged, armed=armed, warnings=warnings)
        if enabling or _cdc_log_inputs_edited(current, data):
            # Only an edit that moves what the change log is judged on is held to
            # the row it read: bookkeeping, a rename or a pause racing a mapping
            # edit is not refused (D422 final review). That covers the edit that
            # was probed and the one that moved a route not yet CDC when read.
            basis = _cdc_log_basis(merged)
        if _cdc_log_question_changed(current, data, merged, enabling):
            from services.schedule_cdc_log_guard import assert_schedule_cdc_log_capture

            # The source's change log, asked outside the lock (D422 review H1).
            assert_schedule_cdc_log_capture(merged)
        plan_changed = any(
            key in data and data[key] != getattr(current, key, None)
            for key in ("mappings", "validation_mode")
        )
        if refuse_unrunnable_mappings and (enabling or plan_changed):
            from services.schedule_mapping_contract import (
                assert_schedule_mappings_executable,
            )

            assert_schedule_mappings_executable(
                merged.get("mappings"), str(merged.get("validation_mode") or "strict")
            )
    with _NAME_LOCK:
        return _update_schedule_locked(schedule_id, data, warnings=warnings, cdc_basis=basis)


def _update_schedule_locked(
    schedule_id: str, data: dict[str, Any], *, warnings: list[str] | None = None,
    cdc_basis: list[tuple[str, Any]] | None = None,
) -> PipelineSchedule | None:
    asked = data
    data = drop_blank_validate_identity(data)
    schedules = _load_all()
    for i, s in enumerate(schedules):
        if s.id != schedule_id:
            continue
        if cdc_basis is not None:
            # Judged on the edit as it was probed, before any normalising.
            _refuse_moved_cdc_route(s, asked, cdc_basis)
        interval = resolve_machine_interval(data, s.interval)
        interval, cron_norm = canonicalize_cadence(
            interval, str(data.get("cron", s.cron) or "")
        )
        data = {
            key: value
            for key, value in data.items()
            if key not in {"interval_preset", "cadence_label"}
        }
        data["interval"] = interval
        data["cron"] = cron_norm
        cron = cron_norm
        tz = (data.get("timezone", s.timezone) or "UTC").strip() or "UTC"
        sync_mode = data.get("sync_mode", s.sync_mode) or "full_refresh_overwrite"
        # The zone is checked when this write sets it or changes the cadence;
        # pausing or backing off a legacy row must not trip on its stored zone.
        cadence_changed = "timezone" in data or (interval, cron) != (s.interval, s.cron)
        sync_mode = _validate_cadence(interval, cron, tz, sync_mode, check_zone=cadence_changed)
        data = {**data, "sync_mode": sync_mode}
        from services.stamp_key_records import record_schedule

        # Review 3 item 1: before this edit, the stored rows are the rows
        # saved with the stored stamp; pin their key set for key-blind stamps.
        # No edit goes on without that record.
        record_schedule(s, trusted_rows=True, strict=True)
        merged = {**s.to_dict(), **data, "id": schedule_id}
        from services.schedule_policy_upgrade import reset_on_edit

        reset_on_edit(s, merged, data)  # R6: a mode or key edit ends a grandfathered upsert
        if "dedupe_key" in data:
            from services.dedupe_equality import refuse_dedupe_key_edit

            # The next beat must be able to write what the edit asks for (D402),
            # whether or not the same PATCH also replaces the stream contracts.
            refuse_dedupe_key_edit(s, data.get("dedupe_key"))
        if "dedupe_key" in data and "stream_contracts" not in data:
            from services.duplicate_policy import follow_dedupe_key_edit

            merged["stream_contracts"], merged["primary_key"] = follow_dedupe_key_edit(
                s.stream_contracts, s.dedupe_key, data.get("dedupe_key"),
                primary_key=merged.get("primary_key"),
            )
        # Pausing or renaming a schedule must work while taps are disabled; only
        # enabling it, or pointing it at other connectors, needs a usable tap.
        _assert_schedule_connectors_allowed(
            merged,
            require_taps=bool(merged.get("enabled", True))
            and bool({"enabled", "source_connector_id", "dest_connector_id"} & set(data)),
        )
        binding_keys = (
            "transform_recipe_id",
            "transform_recipe_version",
            "transform_recipe_version_mode",
            "transform_recipe_params",
        )
        if any(key in data for key in binding_keys):
            # The operator touched the Library binding — re-resolve so the
            # compiled shape_recipe always matches the binding it claims.
            if str(merged.get("transform_recipe_id") or "").strip():
                from services.transform_binding import apply_schedule_binding

                merged = apply_schedule_binding(
                    merged, workspace_id=merged.get("workspace_id") or None
                )
            else:
                merged["shape_recipe"] = {}
                merged["transform_recipe_version"] = 0
                merged["transform_recipe_version_mode"] = "pin"
                merged["transform_recipe_params"] = {}
        contract_id = (merged.get("contract_id") or "").strip()
        require_signed = bool(
            merged.get("require_signed_contract", bool(contract_id))
        )
        # Re-validate when enabling, attaching a contract, or tightening the gate.
        enabling = bool(merged.get("enabled", s.enabled)) and not s.enabled
        contract_changed = contract_id != (s.contract_id or "") or require_signed != bool(
            s.require_signed_contract
        )
        if (enabling or contract_changed) and (contract_id or require_signed):
            assert_signed_contract(contract_id, require_signed=require_signed)
        recipe_edited = bool({"shape_recipe", *binding_keys} & set(data))
        # D422: what the plan judged changed in value (the Studio form resends
        # source_table and cursor_column with every cadence edit).
        route_edited = any(
            key in data and data[key] != getattr(s, key, None) for key in _PLAN_ROUTE_KEYS
        )
        if enabling or recipe_edited or route_edited or sync_mode != str(s.sync_mode or ""):
            _refuse_history_route_recipe(merged, sync_mode)
        if recipe_edited and "approved_shape_recipe_hash" not in data:
            from services.multi_stream_plan import enabled_recipe_steps

            if not enabled_recipe_steps(merged.get("shape_recipe")):
                # The edit removed every step. A recipe with no enabled step has
                # no identity (ShapeRecipe.recipe_hash), so the approval of the
                # removed program goes with it; kept, every run refused "approved
                # with a transform recipe, but no recipe was supplied" (D361).
                merged["approved_shape_recipe_hash"] = ""
        # Checked when this write touches what the schedule reads, or arms it.
        # Bookkeeping (next_run_at, last_status) on a legacy row must not trip on
        # what that row stores: the fire path refuses it with a readable reason.
        if (_CALLABLE_PLAN_KEYS & (set(data) - {"sync_mode"})) or sync_mode != str(
            s.sync_mode or ""
        ):
            _assert_callable_schedule_sync(merged, sync_mode)
        _assert_cursor_semantics(merged)
        from services.schedule_mapping_contract import (
            EMPTY_MAPPING_REFUSAL,
            is_empty_mapping_finding,
            persisted_mapping_rows,
        )

        if enabling and not persisted_mapping_rows(merged.get("mappings")):
            raise ValueError(EMPTY_MAPPING_REFUSAL)
        open_request = merged.get("approval_request")
        # Persisting the mapping contract is the plan change that closes an
        # empty-mapping park. Resume-rearm must not run first: it marks the
        # finding closed, and the plan-change release then has nothing open
        # to approve, so the schedule stays "rearmed" after the operator did
        # the work the inbox asked for.
        mapping_closes_empty = (
            persisted_mapping_rows(merged.get("mappings"))
            and isinstance(open_request, dict)
            and is_empty_mapping_finding(
                str(open_request.get("code") or ""),
                str(open_request.get("finding") or ""),
            )
        )
        new_name = str(merged.get("name") or "")
        if schedule_name_key(new_name) != schedule_name_key(s.name):
            _assert_unique_schedule_name_locked(new_name, exclude_id=schedule_id)
        if (
            str(merged.get("dest_table") or "") != str(s.dest_table or "")
            or str(merged.get("dest_connector_id") or "") != str(s.dest_connector_id or "")
        ):
            _refuse_unavailable_destination(merged)
            _guard_schedule_destination(
                str(merged.get("dest_connector_id") or ""),
                str(merged.get("dest_table") or ""),
            )
        if any(
            key in data
            for key in ("dest_table", "dest_connector_id", "dest_schema", "dest_database", "enabled")
        ):
            _assert_dest_pipeline_ownership(merged, exclude_id=schedule_id)
        merged["contract_id"] = contract_id
        merged["require_signed_contract"] = require_signed
        if persisted_mapping_rows(merged.get("mappings")):
            # "Created disabled: no mappings" is history once mappings exist.
            merged["enabled_note"] = ""
        if any(key in data for key in ("duplicate_policy", "in_file_dedupe", "primary_key", "dedupe_key")):
            from services.duplicate_policy import validate_schedule_file_policy

            policy, dedupe = validate_schedule_file_policy(
                str(merged.get("duplicate_policy") or ""),
                str(merged.get("in_file_dedupe") or "block"),
                primary_key=str(merged.get("primary_key") or ""),
            )
            merged["duplicate_policy"] = policy
            merged["in_file_dedupe"] = dedupe
        if any(key in data for key in ("duplicate_policy", "dest_connector_id")):
            _refuse_dedupe_skip_that_cannot_run(merged)
        if any(
            key in data
            for key in (
                "in_file_dedupe", "sync_mode", "cursor_column", "stream_contracts",
                "source_connector_id", "dedupe_key", "primary_key",
            )
        ):
            _refuse_keep_last_that_cannot_run(merged)
        # Resume is the re-arm for a finding no signature can clear
        # (approvable is false: remap, fix the source, set a key). Pause then
        # resume used to leave needs_approval set, so the beat kept skipping
        # and next_run_at stayed in the past (QA R2-107 / R2-108 / R2-109).
        # An approvable finding stays open — resume must not grant that
        # authority. A past next_run_at is moved to the next slot on enable.
        if enabling and "approval_request" not in data and not mapping_closes_empty:
            req = merged.get("approval_request")
            if (
                isinstance(req, dict)
                and req
                and str(req.get("status") or "open").strip().lower() == "open"
                and not req.get("approvable")
            ):
                from services.schedule_approvals import close_request_record

                merged["approval_request"] = close_request_record(
                    req,
                    actor="operator:resume",
                    reason=(
                        "Pipeline resumed. This finding is closed so the next "
                        "cadence can run. A refusal that is still true will park again."
                    ),
                )
                if str(merged.get("last_status") or "") == "needs_approval":
                    merged["last_status"] = "rearmed"
        # A stamp names one route. Carrying it onto an edited destination made
        # every later run — cadence tick and Run now alike — refuse with
        # "content_hash mismatch", with no control anywhere that could clear it.
        # Dropping it puts the schedule back where an unstamped one already is:
        # the run stamps inline and the gates decide on what is there now.
        if not any(
            str(data.get(key) or "").strip() for key in _VALIDATE_IDENTITY_HASH_KEYS
        ) and _route_stamp_is_stale(s, merged):
            merged["approved_decision_artifact_hash"] = ""
            merged["approved_ddl_identity_hash"] = ""
        from services.schedule_decision_stamp import align_schedule_decision_hash

        align_schedule_decision_hash(merged)
        from services.schedule_decision_stamp import drop_key_blind_stamp_on_edit

        dropped_note = drop_key_blind_stamp_on_edit(s.to_dict(), merged)
        if dropped_note and warnings is not None:
            warnings.append(dropped_note)
        filter_note = _drop_stamp_on_filter_edit(s, data, merged)
        if filter_note and warnings is not None:
            warnings.append(filter_note)
        if "source_filter" in data and warnings is not None:
            from services.schedule_request_fields import filter_edit_warnings

            warnings.extend(filter_edit_warnings(
                s.source_filter, merged.get("source_filter"), sync_mode, merged.get("stream_contracts"),
            ))
        if str(merged.get("approved_decision_artifact_hash") or "").strip().lower() != str(
            s.approved_decision_artifact_hash or ""
        ).strip().lower():
            # A stamp this edit brings: no record shows the key it was taken over.
            record_schedule(merged, trusted_rows=False, strict=True)
        updated = PipelineSchedule.from_dict(merged)
        # Recompute the next due time when the cadence changed.
        if (interval, cron, tz) != (s.interval, s.cron, s.timezone):
            updated.next_run_at = next_run_for(updated)
            updated.next_run_reason = ""
        # Pausing clears the stored slot — a disabled schedule has no next run,
        # and a stale future stamp only pretends one is coming (M24).
        if s.enabled and not bool(merged.get("enabled", s.enabled)):
            updated.next_run_at = None
            updated.next_run_reason = ""
            # A retry still owed when the schedule is paused is cancelled with
            # the cadence: resuming used to fire it at once, outside any cron
            # window (D433). The failed run stays recorded; resume waits for
            # the next window, or the operator presses Run now.
            updated.retry_at = None
            updated.retry_attempt = 0
        # Enabling a paused schedule waits for the next cron slot. A past
        # next_run_at used to be left in place, so the beat fired immediately.
        if enabling:
            due = _parse_ts(updated.next_run_at)
            now = schedule_clock.utc_now()
            if due is None or due <= now:
                updated.next_run_at = next_run_for(updated, now)
        schedules[i] = updated
        _save_all(schedules, touched=(schedule_id,))
        if "approval_request" not in data:
            released = _release_empty_mapping_if_mapped(updated)
            if released:
                return released
            released = _release_finding_on_plan_change(updated, data)
            if released:
                return released
        return updated
    return None


#: Schedule fields an operator edits to fix what a parked run refused. Only a
#: PATCH that touches one of these can resolve a finding; run bookkeeping and
#: the source-baseline Accept (which closes its own finding) never do.
_PLAN_FIX_KEYS = frozenset({
    "mappings", "sync_mode", "primary_key", "cursor_column", "stream_contracts",
    "source_table", "dest_table", "source_connector_id", "dest_connector_id",
    "source_read_mode", "source_query", "procedure_call", "procedure_params",
    "schema_policy", "validation_mode", "delivery_guarantee", "backfill_new_fields",
    "contract_id", "require_signed_contract", "require_reversibility",
})


def _release_finding_on_plan_change(
    sched: PipelineSchedule, data: dict[str, Any]
) -> PipelineSchedule | None:
    """Re-arm a parked schedule whose plan the operator just changed.

    QA r12 Mongo D9: a PATCH that fixed the mappings left ``enabled=true`` with
    ``next_run_at=null`` until a disable/enable toggle, because only the empty-
    mapping park was released by a plan edit. A finding is raised against one
    binding (mapping + source shape + policies, hashed). Once the PATCH moves
    the binding the finding no longer describes this plan, so it is closed as a
    plan change and the refused beat runs again — a refusal that is still true
    parks again on the new binding.

    A park over committed append rows stays a human decision: re-running it
    from zero would write those rows twice whatever the mapping says.
    """
    if not (set(data) & _PLAN_FIX_KEYS) or not has_open_approval(sched):
        return None
    request = sched.approval_request if isinstance(sched.approval_request, dict) else {}
    evidence = request.get("evidence") if isinstance(request.get("evidence"), dict) else {}
    if str(evidence.get("park_reason") or "") == "committed_rows_cannot_be_replayed":
        return None
    from services.standing_authorization import binding_from_schedule

    raised_on = str((request.get("binding") or {}).get("binding_hash") or "")
    now_hash = str(binding_from_schedule(sched).get("binding_hash") or "")
    if not raised_on or raised_on == now_hash:
        return None
    from services.schedule_approvals import resolve_plan_change

    changed = sorted(set(data) & _PLAN_FIX_KEYS)
    result = resolve_plan_change(
        sched.id,
        actor="operator:plan_change",
        reason=(
            "The schedule's plan changed (" + ", ".join(changed) + ") after this "
            "finding was raised, so it no longer describes the plan. The next run "
            "re-decides on the new plan; a refusal that is still true parks again."
        ),
    )
    released = result.get("schedule") if result else None
    return released if isinstance(released, PipelineSchedule) else None


def _release_empty_mapping_if_mapped(sched: PipelineSchedule) -> PipelineSchedule | None:
    """Close EMPTY_MAPPING after Studio persists a replayable contract.

    A signature cannot invent column names. Persisting mappings is the plan
    change the inbox asked for — leave the finding open and the card still
    says Needs approval after the operator did the work.
    """
    from services.schedule_mapping_contract import (
        is_empty_mapping_finding,
        persisted_mapping_rows,
    )

    if not persisted_mapping_rows(sched.mappings):
        return None
    if not has_open_approval(sched):
        return None
    request = sched.approval_request if isinstance(sched.approval_request, dict) else {}
    if not is_empty_mapping_finding(
        str(request.get("code") or ""),
        str(request.get("finding") or ""),
    ):
        return None
    from services.schedule_approvals import resolve_plan_change

    result = resolve_plan_change(
        sched.id,
        actor="transfer_studio",
        reason=(
            "Validate-approved mapping contract persisted — empty-mapping park "
            "is a plan change, not a signature."
        ),
    )
    released = result.get("schedule") if result else None
    return released if isinstance(released, PipelineSchedule) else None


def restore_if_unchanged(
    schedule_id: str, expected_version: int, values: Mapping[str, Any]
) -> str:
    """Put ``values`` back on a schedule only if nobody wrote it since revision
    ``expected_version`` (the revision this process's own change produced).

    Used to undo a change this process made (a connector delete that failed
    after pausing or re-pointing its schedules). The write is raw: re-enabling
    through :func:`update_schedule` would re-arm the slot and drop a pending
    retry or an approved re-run. On Mongo it is one conditional update on the
    revision, so a write another replica lands between the read and the write
    makes it match nothing. Returns ``restored``, ``changed`` (written since;
    nothing changed here) or ``gone``.
    """
    svc = _mongo_backend()
    if svc is not None:
        coll = svc.get_database()["pipeline_schedules"]
        doc = coll.find_one({"_id": schedule_id})
        if doc is None:
            return "gone"
        result = coll.find_one_and_update(
            {"_id": schedule_id, "version": int(expected_version)},
            {"$set": bson_safe_document(dict(values)), "$inc": {"version": 1}},
            return_document=True,
        )
        if result is None:
            return "changed"
        _remember_base(_schedule_from_doc(result))
        return "restored"
    with _CLAIM_LOCK:
        schedules = _load_all()
        for i, s in enumerate(schedules):
            if s.id != schedule_id:
                continue
            if int(s.version or 0) != int(expected_version):
                return "changed"
            schedules[i] = PipelineSchedule.from_dict({**s.to_dict(), **dict(values)})
            _save_all(schedules, touched=(schedule_id,))
            return "restored"
    return "gone"


def delete_schedule(schedule_id: str) -> bool:
    with _CLAIM_LOCK:
        schedules = _load_all()
        filtered = [s for s in schedules if s.id != schedule_id]
        if len(filtered) == len(schedules):
            return False
        _save_all(filtered, removed_ids=(schedule_id,))
    return True


# A running job document that has not been touched for this long is a dead
# worker, not a long migration. Checkpoints rewrite ``updated_at``. Leaving
# the claim held froze ``next_run_at`` in the past with no error.
_RUNNING_SILENCE = timedelta(minutes=15)
# A worker heartbeat older than this, with no live lease, is a crashed run.
# A document that has no heartbeat yet stays on the updated_at rule: absence
# is not proof the worker died.
_HEARTBEAT_STALE = timedelta(seconds=90)


def _job_is_live(job_id: str) -> bool | None:
    """Whether the claimed job is still in flight. ``None`` when unknowable."""
    if not job_id:
        return None
    try:
        from services.job_status import is_terminal
        from services.mongodb_service import get_mongodb_service

        job = get_mongodb_service().get_job(job_id)
    except Exception:
        return None
    if not job:
        return False
    if is_terminal(job.get("status")):
        return False
    status = str(job.get("status") or "").strip().lower()
    if status == "running":
        heartbeat = job.get("heartbeat_at") or job.get("last_progress_at")
        if heartbeat:
            seen = _parse_ts(heartbeat)
            if seen is None or schedule_clock.utc_now() - seen > _HEARTBEAT_STALE:
                return _job_lease_held(job_id)
            return True
        updated = job.get("updated_at")
        seen = _parse_ts(updated) if updated else None
        if seen is not None and schedule_clock.utc_now() - seen > _RUNNING_SILENCE:
            # A silent document is not proof of a dead worker: one long batch
            # writes no checkpoint. The worker lease is the owner signal the
            # orphan sweeper uses — one authority for "is anybody running it".
            return _job_lease_held(job_id)
    return True


def _job_lease_held(job_id: str) -> bool | None:
    try:
        from services.worker_leases import get_worker_lease_store

        return bool(get_worker_lease_store().is_held(job_id))
    except Exception as exc:
        logger.warning(
            "worker lease lookup failed for job %s (%s)",
            job_id,
            type(exc).__name__,
        )
        return None


def _unbound_claim_grace() -> timedelta:
    """How long a claim may exist before its job is bound.

    Dispatch builds the request (connector resolve, drift guard) before the job
    document exists. Under load that has taken minutes, so the window is
    configurable rather than the 4h lookup-failure ceiling it used to inherit.
    """
    try:
        seconds = int(getenv_brand("DATAFLOW_SCHEDULE_UNBOUND_CLAIM_GRACE_SEC", "900"))
    except ValueError:
        seconds = 900
    return timedelta(seconds=max(60, seconds))


# Schedules whose dispatch (claim taken, job not yet bound) is executing in
# this process right now. An unbound claim with a live local dispatch is held.
_DISPATCHING: set[str] = set()
_DISPATCHING_LOCK = threading.Lock()


@contextmanager
def dispatch_in_flight(schedule_id: str):
    with _DISPATCHING_LOCK:
        _DISPATCHING.add(schedule_id)
    try:
        yield
    finally:
        with _DISPATCHING_LOCK:
            _DISPATCHING.discard(schedule_id)


def _dispatching_here(schedule_id: str) -> bool:
    with _DISPATCHING_LOCK:
        return schedule_id in _DISPATCHING


def _is_running_stale(sched: PipelineSchedule) -> bool:
    """Return True if a schedule's running flag may be reclaimed.

    A clock alone cannot answer this: a 40 GB migration legitimately runs for
    hours, and reclaiming it mid-flight starts a second writer against the same
    destination. So the claimed job's own state decides — a job still in flight
    holds the claim for as long as it runs, and a job that ended or vanished
    releases it immediately. The elapsed ceiling applies only when a bound job
    cannot be looked up at all.

    A claim with *no* bound job is not "unknown": nothing is writing yet. It is
    held while this process is still dispatching it, and otherwise released
    after :func:`_unbound_claim_grace`. Treating it as unknown wedged schedules
    for four hours whenever dispatch died between claim and bind (QA MX3-24).
    """
    if not sched.running:
        return True
    started = _parse_ts(sched.running_started_at)
    if started is None:
        return True
    age = schedule_clock.utc_now() - started
    job_id = str(sched.running_job_id or "").strip()
    if not job_id:
        if _dispatching_here(sched.id):
            return False
        return age > _unbound_claim_grace()
    live = _job_is_live(job_id)
    if live is True:
        return False
    if live is False:
        return True
    return age > CLAIM_MAX_RUNTIME


def claim_holder(
    sched: PipelineSchedule,
    *,
    snapshot: Sequence[PipelineSchedule] | None = None,
) -> dict[str, Any] | None:
    """Who blocks this schedule from claiming a run, or ``None`` when free.

    This *is* the decision :func:`mark_schedule_running` takes — one owner —
    so the operator-facing reason can never disagree with the refusal.
    """
    if sched.running and not _is_running_stale(sched):
        return _holder_entry("this_schedule", sched)
    peers = list(snapshot) if snapshot is not None else _load_all()
    dest = _dest_object_holder(
        sched.dest_connector_id, sched.dest_table, sched.id, peers
    )
    if dest is not None:
        return _holder_entry("same_destination", dest)
    # Distinct tables on the same connector pair must run together. A pair
    # lock made two */1 schedules alternate (each actually every 2 minutes)
    # even though they wrote different objects (R3-H2). The destination
    # object lock above still stops two writers on one table.
    return None


_REFUSALS: dict[str, dict[str, Any]] = {}
_REFUSALS_LOCK = threading.Lock()


def _record_refusal(schedule_id: str, holder: dict[str, Any] | None) -> None:
    with _REFUSALS_LOCK:
        if holder is None:
            _REFUSALS.pop(schedule_id, None)
        else:
            _REFUSALS[schedule_id] = {**holder, "observed_at": _now()}


def last_claim_refusal(schedule_id: str) -> dict[str, Any] | None:
    """The holder that refused this schedule's most recent claim attempt."""
    with _REFUSALS_LOCK:
        found = _REFUSALS.get(schedule_id)
        return dict(found) if found else None


def _holder_entry(kind: str, holder: PipelineSchedule) -> dict[str, Any]:
    return {
        "kind": kind,
        "schedule_id": holder.id,
        "schedule_name": holder.name,
        "job_id": str(holder.running_job_id or ""),
        "running_since": holder.running_started_at,
        "running_instance": holder.running_instance,
        "dest_table": holder.dest_table,
        "started_by": _open_run_started_by(holder),
    }


def _open_run_started_by(sched: PipelineSchedule) -> str:
    """How the run holding the claim started ("its cron window", "Run now"…)."""
    from services.schedule_fire_rule import FIRE_REASON_LABELS
    from services.schedule_run_lifecycle import is_open

    job = str(sched.running_job_id or "")
    for row in reversed(list(sched.run_history or [])):
        if not isinstance(row, dict) or not is_open(row.get("status")):
            continue
        if str(row.get("job_id") or "") != job:
            continue  # the record of the run holding the claim, not a newer attempt
        reason = str(row.get("fire_reason") or row.get("trigger") or "")
        label = FIRE_REASON_LABELS.get(reason) or {
            "cadence": "Cron window", "retry": "Retry of a failed run", "manual": "Run now",
        }.get(reason, "")
        return label
    return ""


def describe_claim_holder(holder: Mapping[str, Any] | None) -> str:
    """One operator sentence naming exactly what holds the claim."""
    if not holder:
        return "A run is already in progress for this schedule."
    job = str(holder.get("job_id") or "")
    since = str(holder.get("running_since") or "")
    tail = (f" (job {job}" if job else " (no job bound yet") + (
        f", running since {since})" if since else ")"
    )
    kind = holder.get("kind")
    started_by = str(holder.get("started_by") or "")
    if started_by:
        tail = tail[:-1] + f", started by: {started_by})"
    if kind == "this_schedule":
        return (
            "A run of this schedule is already in progress" + tail + ". Wait for it to "
            "finish, or cancel that job, then run again."
        )
    name = holder.get("schedule_name") or holder.get("schedule_id")
    what = (
        f"destination table {holder.get('dest_table')!s}"
        if kind == "same_destination"
        else "the same source→destination connector pair"
    )
    return f"Schedule “{name}” is writing {what}" + tail + " — one writer at a time."


def _job_dispatch_state(job_id: str) -> str:
    """``queued``, ``running``, ``terminal``, or ``unknown``.

    A job that is still waiting for a worker is not a writer. It is kept:
    cancelling it for a later slot drops a fire that has not read yet.
    """
    if not (job_id or "").strip():
        return "unknown"
    try:
        from services.job_status import is_terminal

        job = get_mongodb_service().get_job(job_id)
    except (OSError, RuntimeError, ValueError, TypeError, ImportError):
        return "unknown"
    if not job:
        return "terminal"
    status = str(job.get("status") or "").strip().lower()
    phase = str(job.get("phase") or "").strip().lower()
    if is_terminal(status):
        return "terminal"
    if status in {"pending", "queued"} or phase in {"pending", "queued"}:
        return "queued"
    if status == "running":
        return "running"
    return "unknown"


def release_superseded_queued_claim(
    schedule_id: str, now: datetime | None = None
) -> PipelineSchedule | None:
    """Keep a queued schedule job. Do not cancel it for a later slot.

    The job has not read the source yet, so it is not a stale snapshot.
    Cancelling it while a large transfer still holds the workers drops the
    fire: the replacement waits in the same queue and the next slot cancels
    that one too. Missed slots are counted when this job finishes, and a
    running writer is still one writer — the overrun is one catch-up.
    """
    del schedule_id, now
    return None


def release_all_superseded_queued_claims(now: datetime | None = None) -> int:
    """Fleet form of :func:`release_superseded_queued_claim`. Never cancels."""
    del now
    return 0


def _claim_running_mongo(
    schedule_id: str,
    instance: str,
    now: str,
    *,
    next_run_at: str | None = None,
    stale: PipelineSchedule | None = None,
    missed_windows: int = 0,
    job_id: str = "",
    catch_up_windows_left: int | None = None,
    claimed_catch_up: bool = False,
    expect: Mapping[str, Any] | None = None,
) -> PipelineSchedule | None:
    """CAS the running flag on the per-schedule Mongo document.

    Free claims match ``running`` false/absent. A *stale* claim is reclaimed
    only when the document still carries exactly the claim that was judged
    stale (same start stamp and job id): two beats that both judged it stale
    cannot both win, and a claim re-taken meanwhile is not stolen.

    ``expect``: fields that must still hold the values the claim was decided
    on (an unattended claim's slot and retry), so a run recorded by another
    replica in between makes this claim lose instead of firing on a moved slot.
    """
    svc = _mongo_backend()
    if not svc:
        return None
    coll = svc.get_database()["pipeline_schedules"]
    free: list[dict[str, Any]] = [
        {"running": {"$in": [False, None]}},
        {"running": {"$exists": False}},
    ]
    if stale is not None and stale.running:
        free.append(
            {
                "running": True,
                "running_started_at": stale.running_started_at,
                "running_job_id": {"$in": [str(stale.running_job_id or ""), None]}
                if not str(stale.running_job_id or "")
                else str(stale.running_job_id),
            }
        )
    condition: dict[str, Any] = {"_id": schedule_id, "$or": free}
    for key, value in dict(expect or {}).items():
        condition[key] = value
    advancing = bool(next_run_at) and (stale is None or next_run_at != stale.next_run_at)
    result = coll.find_one_and_update(
        condition,
        {
            "$set": {
                **({"next_run_reason": ""} if advancing else {}),
                "running": True,
                "running_instance": instance,
                "running_started_at": now,
                "running_job_id": str(job_id or ""),
                "claimed_missed_windows": max(0, int(missed_windows or 0)),
                "claimed_catch_up": bool(claimed_catch_up),
                **(
                    {"catch_up_windows_left": max(0, int(catch_up_windows_left))}
                    if catch_up_windows_left is not None
                    else {}
                ),
                **({"next_run_at": next_run_at} if next_run_at else {}),
            },
            "$inc": {"version": 1},
        },
        return_document=True,
    )
    if not result:
        return None
    claimed = _schedule_from_doc(result)
    _remember_base(claimed)
    return claimed


def _workspace_claim_refusal(schedule_id: str) -> dict[str, Any] | None:
    from services.team_store import WorkspaceStateUnavailable, workspace_closing

    sched = get_schedule(schedule_id)
    if sched is None or not sched.workspace_id:
        return None
    base = {"schedule_id": schedule_id, "schedule_name": sched.name, "job_id": "", "running_since": None}
    try:
        if workspace_closing(sched.workspace_id, fail_closed=True):
            return {**base, "kind": "workspace_closing"}
    except WorkspaceStateUnavailable:
        return {**base, "kind": "store_unavailable"}
    return None


def mark_schedule_running(
    schedule_id: str, instance: str, job_id: str = "", *, unattended: bool = False
) -> PipelineSchedule | None:
    """Mark a schedule as running on this instance.

    Acts as a concurrency guard: returns ``None`` if this schedule or another
    schedule writing the same destination object already has a live, non-stale run.

    ``unattended`` (a beat, not Run now): the claim is refused unless a cron
    window, a catch-up or a retry is owed on the document as loaded here
    (:func:`services.schedule_fire_rule.fire_reason`), and on Mongo only while
    the slot the decision read is still the stored one. The beat judged the
    schedule due on an earlier snapshot; a run that finished since moved the
    slot, and the stale decision used to start an unrequested run (D433).
    """
    # The workspace check reads only the schedule's own workspace, outside
    # the claim lock (review 6): a closing workspace — or one whose state the
    # store cannot tell — starts nothing.
    refusal = _workspace_claim_refusal(schedule_id)
    if refusal is not None:
        _record_refusal(schedule_id, refusal)
        return None
    with _CLAIM_LOCK:
        schedules = _load_all()
        now = _now()
        for i, s in enumerate(schedules):
            if s.id != schedule_id:
                continue
            holder = claim_holder(s, snapshot=schedules)
            _record_refusal(schedule_id, holder)
            if holder is not None:
                return None
            current = _parse_ts(now) or schedule_clock.utc_now()
            if unattended:
                from services.schedule_fire_rule import fire_reason

                if not fire_reason(s, current):
                    _record_refusal(schedule_id, {"kind": "not_due", "schedule_id": schedule_id,
                                                  "schedule_name": s.name})
                    return None
            # One catch-up for a slot already in the past, then the next
            # cadence boundary. Leaving next_run_at behind made every beat
            # fire again (a resumed schedule ran three times in one window)
            # and a crashed finalize left the schedule due forever.
            nxt = _parse_ts(s.next_run_at)
            advanced = s.next_run_at
            missed = 0
            catching_up = False
            catch_up_left = 0
            if nxt is None or nxt <= current:
                if int(getattr(s, "catch_up_windows_left", 0) or 0) > 0 and nxt is not None:
                    # Operator-approved replay: this run covers exactly ONE
                    # overdue window. next_run_at advances a single boundary
                    # (still <= now while windows remain), the counter drains
                    # at claim so a crash cannot replay the same window twice.
                    advanced = compute_next_run(
                        s.interval, nxt, cron=s.cron, tz=s.timezone
                    )
                    catch_up_left = int(s.catch_up_windows_left) - 1
                    catching_up = True
                else:
                    if nxt is not None:
                        missed = count_missed_windows(
                            cron=s.cron,
                            interval=s.interval,
                            tz=s.timezone,
                            next_run_at=s.next_run_at,
                            now=current,
                        )
                    advanced = compute_next_run(
                        s.interval, current, cron=s.cron, tz=s.timezone
                    )
            elif int(getattr(s, "catch_up_windows_left", 0) or 0) > 0:
                # The queued windows were consumed — next_run_at already sits
                # on a future boundary, so no catch-up is owed for this claim.
                # A leftover counter here would tag a normal run as a replay
                # and freeze next_run_at at completion.
                catch_up_left = 0
            if _mongo_backend() is not None:
                # The CAS is the only claim on a shared store. Falling back to a
                # snapshot write when it lost let two beats both "win" a stale
                # reclaim and start two writers against one destination.
                claimed = _claim_running_mongo(
                    schedule_id,
                    instance,
                    now,
                    next_run_at=advanced,
                    stale=s,
                    missed_windows=missed,
                    job_id=job_id,
                    catch_up_windows_left=catch_up_left,
                    claimed_catch_up=catching_up,
                    expect=(
                        {"next_run_at": s.next_run_at, "retry_at": s.retry_at}
                        if unattended else None
                    ),
                )
                if claimed is None:
                    live = get_schedule(schedule_id)
                    _record_refusal(
                        schedule_id,
                        {
                            "kind": "this_schedule" if live and live.running else "claim_lost",
                            "schedule_id": schedule_id,
                            "schedule_name": s.name,
                            "job_id": str((live.running_job_id if live else "") or ""),
                            "running_since": live.running_started_at if live else None,
                        },
                    )
                elif missed:
                    emit_event(
                        logger,
                        "schedule.run.skip",
                        outcome="skipped",
                        reason_code="misfire",
                        schedule_id=schedule_id,
                        missed_count=missed,
                    )
                return claimed
            updated = PipelineSchedule.from_dict({
                **s.to_dict(),
                "running": True,
                "running_instance": instance,
                "running_started_at": now,
                "running_job_id": str(job_id or ""),
                "next_run_at": advanced,
                "next_run_reason": "" if advanced != s.next_run_at else s.next_run_reason,
                "claimed_missed_windows": missed,
                "catch_up_windows_left": catch_up_left,
                "claimed_catch_up": catching_up,
            })
            schedules[i] = updated
            _save_all(schedules)
            if missed:
                emit_event(
                    logger,
                    "schedule.run.skip",
                    outcome="skipped",
                    reason_code="misfire",
                    schedule_id=schedule_id,
                    missed_count=missed,
                )
            return updated
        return None


def clear_schedule_running(schedule_id: str) -> PipelineSchedule | None:
    """Clear the running flag after the transfer finishes or fails."""
    with _CLAIM_LOCK:
        return _clear_schedule_running_locked(schedule_id)


def _clear_schedule_running_locked(schedule_id: str) -> PipelineSchedule | None:
    schedules = _load_all()
    for i, s in enumerate(schedules):
        if s.id != schedule_id:
            continue
        updated = PipelineSchedule.from_dict({
            **s.to_dict(),
            "running": False,
            "running_instance": "",
            "running_started_at": None,
            "running_job_id": "",
        })
        schedules[i] = updated
        _save_all(schedules)
        return updated


def set_running_job(schedule_id: str, job_id: str) -> PipelineSchedule | None:
    """Record which job the running claim is held for.

    Reloads under the claim lock. A snapshot taken before this bind used to
    be saved later and wipe the job id, so a second Run now still said the
    claim had no job (R14-001).
    """
    bound = str(job_id or "")
    with _CLAIM_LOCK:
        schedules = _load_all()
        for i, s in enumerate(schedules):
            if s.id != schedule_id:
                continue
            updated = PipelineSchedule.from_dict({**s.to_dict(), "running_job_id": bound})
            schedules[i] = updated
            _save_all(schedules)
            svc = _mongo_backend()
            if svc is not None and bound:
                try:
                    svc.get_database()["pipeline_schedules"].update_one(
                        {"_id": schedule_id},
                        {"$set": {"running_job_id": bound}},
                    )
                except Exception:
                    logger.debug("schedule job bind update skipped", exc_info=True)
            return updated
    return None


@dataclass
class RunOutcome:
    """What a finished run leaves on its schedule, stored with its claim release.

    A reader that sees the claim released must also see how the run ended: the
    finding it parked on, its back-off, the finding its success closed. Those
    used to be a second store update after ``mark_schedule_run``, and a reader
    in between saw a refused run as a plain failure with a next run coming.

    ``decide(after)`` gets the schedule as the recording write leaves it and
    returns the fields the outcome adds. It runs under the store lock: no I/O.
    ``recorded`` is set when this caller's write recorded the run — two
    finalizers can arrive for one job, and only the one that recorded it
    announces it. ``patch`` is what ``decide`` returned, less any field a late
    finalizer may not store (:func:`_late_outcome_fields`): what the caller
    announces is what was stored. ``late`` is set when a later run had claimed
    the schedule: the caller's side effects of this outcome (closing parks
    after a success) belong to that run.
    """

    decide: Callable[[PipelineSchedule], dict[str, Any] | None] | None = None
    recorded: bool = False
    patch: dict[str, Any] = field(default_factory=dict)
    late: bool = False

    def fields_for(self, after: PipelineSchedule) -> dict[str, Any]:
        self.patch = dict((self.decide(after) if self.decide else None) or {})
        return self.patch


def _run_already_recorded(s: PipelineSchedule, job_id: str, status: str | None) -> bool:
    """True when ``job_id``'s run is on the schedule with this verdict already.

    The job's own terminal write and the beat that notices the job ended both
    finalize it, and both can pass the unlocked "already recorded" check before
    either writes. The second one finds the first one's record here — also when
    a later run has taken the claim since, which the second write would release.
    With a changed verdict, :func:`_late_outcome_fields` limits what it stores.
    """
    from services.job_status import is_completed
    from services.schedule_run_lifecycle import run_finished

    ok = is_completed(status)
    if run_finished(s, job_id, success=ok):
        return True
    return s.last_job_id == job_id and not s.running and ok == is_completed(s.last_status)


def _run_after(s: PipelineSchedule, job_id: str) -> bool:
    """True when the history holds a run that started after ``job_id``'s run.

    Evidence of a later run once the claim is free again. A retry that
    ``schedule_retry`` parked finishes this job's record without a newer one:
    that is not a later run, and the job's changed verdict is recorded in full
    (a success disarms the retry, which would land the rows a second time).
    Only a finished record that is not a skip counts. While the retry is still
    parked, it must also have dispatched a job: a pending record, a Run now that
    crashed before dispatch or a retry the orphan sweep failed with no job left
    the retry armed. Every recorded run clears ``retry_at``, so once the retry
    was consumed a failure with no job is a later run too.
    """
    from services.schedule_run_lifecycle import SKIPPED, is_open

    history = list(s.run_history or [])
    mine = [i for i, row in enumerate(history) if str(row.get("job_id") or "") == job_id]
    if not mine:
        return False
    later = [
        row for row in history[mine[-1] + 1:]
        if str(row.get("status") or "") != SKIPPED and not is_open(row.get("status"))
    ]
    if s.retry_at:
        later = [row for row in later if str(row.get("job_id") or "")]
    return bool(later)


def _late_outcome_fields(s: PipelineSchedule, extra: dict[str, Any]) -> dict[str, Any]:
    """What a late finalizer may store once a later run has claimed the schedule.

    While the later run is in flight: this job's finding and the status of the
    last recorded run, which is still this job's. Once the later run finished,
    nothing: its own outcome stands (closing its finding re-armed the schedule
    into the same refusal; parking on the older run's finding stopped a
    schedule whose newest run succeeded). The claim, the cadence
    (``next_run_at``, a back-off), the retry state, the run count and the
    history always belong to the later run.
    """
    if not s.running:
        return {}
    return {k: v for k, v in extra.items() if k in ("approval_request", "last_status")}


def mark_schedule_run(
    schedule_id: str,
    job_id: str,
    *,
    status: str | None = None,
    run_entry: dict[str, Any] | None = None,
    cursor_value: str | None = None,
    outcome: RunOutcome | None = None,
) -> PipelineSchedule | None:
    """Record a completed/failed run and compute the next due time.

    ``run_entry`` (status, row counts, rejected/coerced counts, duration) is
    appended to the capped ``run_history``. ``cursor_value`` advances the
    incremental watermark so the next run only reads new rows. ``outcome``
    (:class:`RunOutcome`) lands in the same store write as the claim release.

    None when the schedule does not exist, also when it was deleted between
    this read and this write (nothing was recorded; ``outcome.recorded`` stays
    False).
    """
    with _CLAIM_LOCK:
        return _mark_schedule_run_locked(
            schedule_id, job_id, status=status, run_entry=run_entry,
            cursor_value=cursor_value, outcome=outcome,
        )


#: Times a finalizer loads its schedule again because the stored revision moved
#: after the run's outcome was decided on it. Each pass is one read and one
#: conditional write; losing every one means the schedule is being rewritten
#: continuously, and the finalize fails rather than write a stale decision.
_RUN_WRITE_ATTEMPTS = 4


def _mark_schedule_run_locked(
    schedule_id: str,
    job_id: str,
    *,
    status: str | None,
    run_entry: dict[str, Any] | None,
    cursor_value: str | None,
    outcome: RunOutcome | None = None,
) -> PipelineSchedule | None:
    for _attempt in range(_RUN_WRITE_ATTEMPTS):
        try:
            return _mark_schedule_run_once(
                schedule_id, job_id, status=status, run_entry=run_entry,
                cursor_value=cursor_value, outcome=outcome,
            )
        except _OutcomeStale:
            # Another replica wrote this schedule after the outcome was decided
            # on the loaded copy (an operator's decision, a mapping edit). The
            # outcome is decided again on what is stored now; merged over the
            # newer write, it undid a rejection or bound a finding to the plan
            # that was just replaced.
            continue
    raise ScheduleWriteContended(
        f"Schedule {schedule_id}: the run of job {job_id or '(none)'} was not recorded; "
        f"the schedule changed under it {_RUN_WRITE_ATTEMPTS} times in a row."
    )


def _mark_schedule_run_once(
    schedule_id: str,
    job_id: str,
    *,
    status: str | None,
    run_entry: dict[str, Any] | None,
    cursor_value: str | None,
    outcome: RunOutcome | None,
) -> PipelineSchedule | None:
    from services.schedule_run_lifecycle import merge_run_entry, run_finished, trim_history

    schedules = _load_all()
    now = _now()
    for i, s in enumerate(schedules):
        if s.id != schedule_id:
            continue
        # A lost callback and the beat that notices the job ended can both
        # arrive. Recording the same job twice advanced run_count and skipped
        # a cron slot.
        recorded_before = bool(job_id) and s.last_job_id == job_id and not s.running
        # This job's run is finished on the schedule and a later run has claimed
        # it since (or finished too). Only this job's outcome may still be
        # decided; recording the run again released the later run's claim.
        later_run = (
            bool(job_id)
            and not recorded_before
            and not (s.running and str(s.running_job_id or "") == job_id)
            and run_finished(s, job_id)
            and (s.running or _run_after(s, job_id))
        )
        if (recorded_before or later_run) and outcome is None:
            return s
        guard = _RunWrite(schedule_id)
        if outcome is not None:
            guard = _RunWrite(
                schedule_id,
                superseded=(
                    partial(_run_already_recorded, job_id=job_id, status=status)
                    if job_id
                    else None
                ),
                reload_if_moved=True,
            )
        if job_id and outcome is not None and _run_already_recorded(s, job_id, status):
            return s
        if (recorded_before or later_run) and outcome is not None:
            # The job's verdict changed after its run was recorded (a success
            # now reported failed): the record stays, the outcome is decided
            # again.
            extra = outcome.fields_for(s)
            if later_run:
                outcome.late = True
                extra = outcome.patch = _late_outcome_fields(s, extra)
            if not extra:
                outcome.recorded = True
                return s
            schedules[i] = PipelineSchedule.from_dict({**s.to_dict(), **extra})
            try:
                _save_all(schedules, guard=guard)
            except _WriteSuperseded:
                return next((x for x in _load_all() if x.id == schedule_id), None)
            except _ScheduleGone:
                return None
            outcome.recorded = True
            return schedules[i]
        missed = count_missed_windows(
            cron=s.cron, interval=s.interval, tz=s.timezone, next_run_at=s.next_run_at
        ) + max(0, int(getattr(s, "claimed_missed_windows", 0) or 0))
        # Windows that elapsed while this run was busy are counted, not
        # replayed. Pinning next_run to the completion instant left the
        # schedule due at a time that is not a cadence boundary, and the
        # following ticks never advanced (DEF-A-010). The run that just
        # finished is the catch-up for the overdue slot.
        if int(getattr(s, "catch_up_windows_left", 0) or 0) > 0 and _parse_ts(s.next_run_at):
            # Mid catch-up replay: the claim already placed next_run_at on the
            # NEXT overdue boundary — keep it. Advancing it again here would
            # skip a slot, so the queued windows drain exactly one per run.
            next_at = s.next_run_at
        else:
            next_at = compute_next_run(s.interval, _parse_ts(now), cron=s.cron, tz=s.timezone)
        history = list(s.run_history)
        if run_entry:
            entry = dict(run_entry)
            if missed:
                entry["missed_windows"] = missed
                entry["scheduled_for"] = s.next_run_at
            # The run's own record moves to its terminal state (one record per run).
            history = trim_history(merge_run_entry(history, entry), RUN_HISTORY_LIMIT)
        payload = {
            **s.to_dict(),
            "last_run_at": now,
            "next_run_at": next_at,
            "next_run_reason": "",
            "last_job_id": job_id,
            "last_status": status or s.last_status,
            "run_count": s.run_count + 1,
            "missed_window_count": s.missed_window_count + missed,
            "last_missed_windows": missed,
            "claimed_missed_windows": 0,
            "claimed_catch_up": False,
            "retry_at": None,
            "retry_attempt": 0,
            "running": False,
            "running_instance": "",
            "running_started_at": None,
            "running_job_id": "",
            "run_history": history,
        }
        if cursor_value is not None:
            payload["cursor_value"] = str(cursor_value)
        updated = PipelineSchedule.from_dict(payload)
        if outcome is not None:
            extra = outcome.fields_for(updated)
            if extra:
                updated = PipelineSchedule.from_dict({**payload, **extra})
        schedules[i] = updated
        try:
            _save_all(schedules, guard=guard)
        except _WriteSuperseded:
            # Another replica's finalizer recorded this run between this read
            # and this write: its record and its outcome stand.
            return next((x for x in _load_all() if x.id == schedule_id), None)
        except _ScheduleGone:
            # Deleted between this read and this write: nothing was recorded,
            # so the caller announces nothing (no finding for a schedule that
            # no longer exists), and the schedule is never re-created.
            return None
        if outcome is not None:
            outcome.recorded = True
        if missed:
            emit_event(
                logger,
                "schedule.run.skip",
                outcome="skipped",
                reason_code="misfire",
                schedule_id=schedule_id,
                missed_count=missed,
            )
        return updated
    return None


def _pinned_to_completion(sched: PipelineSchedule, *, now: datetime | None = None) -> bool:
    """True when next_run was written as the completion instant and is now due.

    A real cadence boundary is not equal to last_run. Interval schedules can
    legally carry seconds, so the signal is next_run ≈ last_run, not "has seconds".
    """
    if sched.running:
        return False
    nxt = _parse_ts(sched.next_run_at)
    last = _parse_ts(sched.last_run_at)
    if nxt is None or last is None:
        return False
    if nxt.tzinfo is None:
        nxt = nxt.replace(tzinfo=timezone.utc)
    if last.tzinfo is None:
        last = last.replace(tzinfo=timezone.utc)
    if abs((nxt - last).total_seconds()) > 2:
        return False
    current = now or schedule_clock.utc_now()
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    return nxt <= current


#: Most missed windows one catch-up request may queue. A cron outage of months
#: can have thousands of overdue slots; replaying them all as individual runs
#: is a flood, not a backfill — the operator asks for a bounded count and the
#: remaining windows stay counted on the schedule.
CATCH_UP_WINDOW_CAP = 24


def request_schedule_catch_up(
    schedule_id: str,
    windows: int = 0,
) -> tuple[PipelineSchedule | None, int]:
    """Queue an operator-approved replay of missed cadence windows.

    ``windows`` is how many overdue slots to replay (0 = all outstanding, still
    capped at CATCH_UP_WINDOW_CAP). While the counter is positive, every claim
    advances next_run_at by exactly one cadence boundary and fires one run per
    missed window — each visible in run history tagged ``catch_up``. Returns
    (updated schedule, windows queued); windows > 0 also means the schedule is
    due, so the next claim fires immediately.
    """
    sched = get_schedule(schedule_id)
    if sched is None:
        return None, 0
    current = schedule_clock.utc_now()
    nxt = _parse_ts(sched.next_run_at)
    outstanding = 0
    if nxt is not None and nxt <= current:
        outstanding = count_missed_windows(
            cron=sched.cron,
            interval=sched.interval,
            tz=sched.timezone,
            next_run_at=sched.next_run_at,
            now=current,
        ) or 1
    requested = outstanding if windows <= 0 else min(windows, outstanding)
    queued = min(requested, CATCH_UP_WINDOW_CAP)
    queued = max(int(sched.catch_up_windows_left or 0), queued)
    updated = update_schedule(schedule_id, {"catch_up_windows_left": queued})
    if updated is not None and queued:
        emit_event(
            logger,
            "schedule.catch_up.request",
            outcome="queued",
            schedule_id=schedule_id,
            missed_count=outstanding,
            windows_queued=queued,
        )
    return updated, queued


def unstick_completion_pinned_schedules(now: datetime | None = None) -> int:
    """Advance schedules whose next run is stuck on a previous completion.

    Does not start a load and does not replay the missed ticks. The next due
    time becomes the next real cadence boundary from now, and the skipped
    windows are added to the existing miss count.
    """
    current = now or schedule_clock.utc_now()
    with _CLAIM_LOCK:
        changed, missed_schedules = _unstick_pinned_locked(current)
    for schedule_id, missed in missed_schedules:
        emit_event(
            logger,
            "schedule.run.skip",
            outcome="skipped",
            reason_code="misfire",
            schedule_id=schedule_id,
            missed_count=missed,
        )
    return changed


def _unstick_pinned_locked(current: datetime) -> tuple[int, list[tuple[str, int]]]:
    schedules = _load_all()
    changed = 0
    missed_schedules: list[tuple[str, int]] = []
    for i, sched in enumerate(schedules):
        if not _pinned_to_completion(sched, now=current):
            continue
        missed = count_missed_windows(
            cron=sched.cron,
            interval=sched.interval,
            tz=sched.timezone,
            next_run_at=sched.next_run_at,
            now=current,
        )
        if missed:
            missed_schedules.append((sched.id, missed))
        next_at = compute_next_run(
            sched.interval, current, cron=sched.cron, tz=sched.timezone
        )
        schedules[i] = PipelineSchedule.from_dict({
            **sched.to_dict(),
            "next_run_at": next_at,
            "missed_window_count": sched.missed_window_count + missed,
            "last_missed_windows": missed,
        })
        changed += 1
    if changed:
        _save_all(schedules)
    return changed, missed_schedules


def schedule_retry(
    schedule_id: str,
    *,
    retry_at: datetime,
    attempt: int,
    run_entry: dict[str, Any] | None = None,
) -> PipelineSchedule | None:
    """Park a failed attempt for another try without ending the schedule's run.

    The retry is written to the store and the running claim released, so the
    next beat picks it up through the same concurrency guard as any other run.
    Holding the attempt in an in-process timer instead loses it whenever the
    service restarts — routine on a rolling deploy — and leaves the schedule
    flagged running until the staleness window expires hours later.

    Returns the schedule only when this call parked the retry. ``None`` when it
    parked nothing: the attempt was parked already (another finalizer for the
    same job, also one whose write landed inside this one's), or the schedule
    is gone. Only the caller that parked it reports the retry.
    """
    from services.schedule_run_lifecycle import merge_run_entry, run_finished, trim_history

    with _CLAIM_LOCK:
        schedules = _load_all()
        for i, s in enumerate(schedules):
            if s.id != schedule_id:
                continue
            job_id = str((run_entry or {}).get("job_id") or "")
            if job_id and run_finished(s, job_id):
                # A second finalizer for this attempt: the retry is parked and
                # the claim released already — the retry may even hold it now.
                return None
            # The same check against what is stored when this write lands: on
            # the Mongo store another replica's finalizer can park this retry
            # meanwhile, and with no back-off the retry can already hold the
            # claim this write would release. (The file store: one process,
            # under this lock — see ``_save_all``.)
            guard = _RunWrite(
                schedule_id,
                superseded=partial(_attempt_finished, job_id=job_id) if job_id else None,
            )
            history = list(s.run_history)
            if run_entry:
                history = trim_history(merge_run_entry(history, run_entry), RUN_HISTORY_LIMIT)
            updated = PipelineSchedule.from_dict({
                **s.to_dict(),
                "retry_at": retry_at.astimezone(timezone.utc).isoformat(),
                "retry_attempt": max(0, int(attempt)),
                "running": False,
                "running_instance": "",
                "running_started_at": None,
                "running_job_id": "",
                "run_history": history,
            })
            schedules[i] = updated
            try:
                _save_all(schedules, guard=guard)
            except (_WriteSuperseded, _ScheduleGone):
                return None
            return updated
    return None


def _attempt_finished(stored: PipelineSchedule, job_id: str) -> bool:
    from services.schedule_run_lifecycle import run_finished

    return run_finished(stored, job_id)


def record_run_history(schedule_id: str, run_entry: dict[str, Any]) -> PipelineSchedule | None:
    """Append a run-history entry without altering cadence/running state.

    Used to log intermediate retry attempts before the terminal ``mark_schedule_run``.
    """
    from services.schedule_run_lifecycle import merge_run_entry, trim_history

    with _CLAIM_LOCK:
        schedules = _load_all()
        for i, s in enumerate(schedules):
            if s.id != schedule_id:
                continue
            history = trim_history(merge_run_entry(list(s.run_history), run_entry), RUN_HISTORY_LIMIT)
            updated = PipelineSchedule.from_dict({**s.to_dict(), "run_history": history})
            schedules[i] = updated
            _save_all(schedules)
            return updated
    return None


def _norm_dest_object(dest_connector_id: str, dest_table: str) -> tuple[str, str] | None:
    dest_c = (dest_connector_id or "").strip()
    dest_t = (dest_table or "").strip().lower()
    if not dest_c or not dest_t:
        return None
    return dest_c, dest_t


def dest_object_busy(
    dest_connector_id: str, dest_table: str, exclude_id: str = ""
) -> bool:
    """True if another non-stale schedule is writing the same dest object.

    Connector-pair lock is not enough: two sources can share a destination
    table and both append. The destination object (dest connector + table)
    is the write lock — one writer at a time, dest COUNT cannot double.
    """
    return _dest_object_holder(dest_connector_id, dest_table, exclude_id) is not None


def _dest_object_holder(
    dest_connector_id: str,
    dest_table: str,
    exclude_id: str = "",
    snapshot: Sequence[PipelineSchedule] | None = None,
) -> PipelineSchedule | None:
    needle = _norm_dest_object(dest_connector_id, dest_table)
    if needle is None:
        return None
    for s in snapshot if snapshot is not None else _load_all():
        if s.id == exclude_id:
            continue
        if _norm_dest_object(s.dest_connector_id, s.dest_table) != needle:
            continue
        if s.running and not _is_running_stale(s):
            return s
    return None


def connector_pair_busy(source_connector_id: str, dest_connector_id: str, exclude_id: str = "") -> bool:
    """Return True if another non-stale schedule for the same connector pair is running."""
    return (
        _connector_pair_holder(source_connector_id, dest_connector_id, exclude_id)
        is not None
    )


def _connector_pair_holder(
    source_connector_id: str,
    dest_connector_id: str,
    exclude_id: str = "",
    snapshot: Sequence[PipelineSchedule] | None = None,
) -> PipelineSchedule | None:
    for s in snapshot if snapshot is not None else _load_all():
        if s.id == exclude_id:
            continue
        if s.source_connector_id != source_connector_id or s.dest_connector_id != dest_connector_id:
            continue
        if s.running and not _is_running_stale(s):
            return s
    return None


def has_open_approval(sched: Any) -> bool:
    """True while a finding on this schedule is waiting on a human.

    Only an unresolved request holds the cadence: a request that was approved or
    rejected keeps its record for the audit trail but no longer blocks.
    """
    req = getattr(sched, "approval_request", None) or {}
    if not isinstance(req, dict) or not req:
        return False
    return str(req.get("status") or "open").strip().lower() == "open"


def visible_next_run_at(sched: Any) -> str | None:
    """The next fire time an operator should see.

    A paused schedule does not fire, and a parked one (open approval) is held
    out of the cadence — showing a future ``next_run_at`` on either claims a
    run that will not happen. M24 / D96.
    """
    if not getattr(sched, "enabled", True):
        return None
    if has_open_approval(sched):
        return None
    return getattr(sched, "next_run_at", None) or None


def schedule_run_state(sched: Any) -> tuple[str, str]:
    """``(state, stalled_reason)`` for the schedule API (QA r12 Mongo D9).

    ``stalled`` is an enabled schedule that will not fire on its own: an open
    finding holds the cadence, or the mapping contract is empty. (A stored
    ``next_run_at`` of None is due now, not stalled.) The reason names the
    finding and the action that clears it.
    """
    from services.schedule_mapping_contract import persisted_mapping_rows

    if not getattr(sched, "enabled", True):
        return "paused", ""
    if getattr(sched, "running", False) and not _is_running_stale(sched):
        return "running", ""
    if has_open_approval(sched):
        req = sched.approval_request if isinstance(sched.approval_request, dict) else {}
        code = str(req.get("code") or "").strip()
        finding = str(req.get("finding") or "").strip()
        corrective = str(req.get("corrective_action") or "").strip()
        clears = (
            "Approve the finding, or change the plan (a PATCH that changes it re-arms the schedule)"
            if req.get("approvable")
            else "Fix the plan (a PATCH that changes it re-arms the schedule), or resume it"
        )
        parts = [f"Parked on a finding{f' ({code})' if code else ''}"]
        if finding:
            parts.append(finding)
        if corrective:
            parts.append(corrective)
        parts.append(clears + ".")
        return "stalled", ": ".join(parts[:2]) + (" " + " ".join(parts[2:]) if parts[2:] else "")
    if not persisted_mapping_rows(getattr(sched, "mappings", None)):
        return "stalled", "No mapping contract is stored; save mappings to arm the schedule."
    return "scheduled", ""


def _slot_due(sched: PipelineSchedule, current: datetime) -> bool:
    retry_at = _parse_ts(sched.retry_at)
    if retry_at is not None:
        return retry_at <= current
    nxt = _parse_ts(sched.next_run_at)
    return nxt is not None and nxt <= current


def _record_overlap_skip(sched: PipelineSchedule) -> None:
    """A due beat while this schedule's previous run is still live."""
    from services.schedule_run_lifecycle import record_skip

    holder = {
        "kind": "this_schedule",
        "schedule_id": sched.id,
        "job_id": str(sched.running_job_id or ""),
        "running_since": sched.running_started_at,
    }
    record_skip(sched.id, "already_running", describe_claim_holder(holder), sched=sched,
                blocked_job_id=holder["job_id"])


def _record_approval_skip(sched: PipelineSchedule) -> None:
    """A due beat held by an open finding is a recorded skip, with the finding."""
    from services.schedule_run_lifecycle import record_skip

    req = sched.approval_request if isinstance(sched.approval_request, dict) else {}
    finding = str(req.get("finding") or req.get("corrective_action") or "").strip()
    record_skip(
        sched.id,
        "approval_pending",
        "Waiting on an approval"
        + (f" ({req.get('code')})" if req.get("code") else "")
        + (f": {finding}" if finding else "."),
        sched=sched,
        approval_id=str(req.get("id") or ""),
    )


def due_schedules(now: datetime | None = None) -> list[PipelineSchedule]:
    from services.schedule_mapping_contract import persisted_mapping_rows

    current = now or schedule_clock.utc_now()
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    due: list[PipelineSchedule] = []
    unslotted: list[str] = []
    for s in _load_all():
        try:
            if not s.enabled:
                continue
            if not persisted_mapping_rows(s.mappings):
                continue
            if s.running and not _is_running_stale(s):
                if _slot_due(s, current):
                    _record_overlap_skip(s)
                continue
            if has_open_approval(s):
                # A deterministic refusal waiting on a decision is not a cadence
                # event: the same inputs would produce the same refusal, so running
                # it again only buries the finding under identical failures.
                if _slot_due(s, current):
                    emit_event(
                        logger,
                        "schedule.run.skip",
                        outcome="skipped",
                        reason_code="gate_blocked",
                        schedule_id=s.id,
                    )
                    _record_approval_skip(s)
                continue
            from services.schedule_fire_rule import fire_reason, needs_slot

            if needs_slot(s):
                # No stored slot is not "due now" (D433): an unslotted enabled
                # schedule fired on the next beat, outside any cron window. It
                # is armed to its next window instead.
                unslotted.append(s.id)
                continue
            if fire_reason(s, current):
                due.append(s)
        except Exception:  # noqa: BLE001 — one document must not zero the beat
            logging.getLogger(__name__).exception(
                "Schedule %s skipped this beat; its due time could not be read",
                getattr(s, "id", ""),
            )
    if unslotted:
        # Never raises: each schedule is armed, or surfaced, on its own.
        arm_unslotted_schedules(unslotted, current)
    return due


def arm_unslotted_schedules(schedule_ids: Sequence[str], now: datetime) -> int:
    """Give each enabled schedule that has no next run its next cron window.

    One schedule at a time: a legacy document whose cadence cannot be computed
    (``61 * * * *`` raises ``CronError``) or whose write fails must not stop the
    beat for every other schedule. Each outcome is on the schedule's history: an
    armed slot as a skipped beat that names the window it now waits for, a
    cadence that cannot be armed as a skipped beat that names the fix.
    """
    armed = 0
    for schedule_id in schedule_ids:
        if _arm_one_unslotted(schedule_id, now):
            armed += 1
    return armed


def _arm_one_unslotted(schedule_id: str, now: datetime) -> bool:
    from services.schedule_fire_rule import needs_slot
    from services.schedule_run_lifecycle import record_skip

    try:
        with _CLAIM_LOCK:
            schedules = _load_all()
            sched = next((s for s in schedules if s.id == schedule_id), None)
            if sched is None or not needs_slot(sched):
                return False
            slot = next_run_for(sched, now)
            updated = PipelineSchedule.from_dict(
                {**sched.to_dict(), "next_run_at": slot, "next_run_reason": ""}
            )
            if _mongo_backend() is not None:
                _save_all([updated])
            else:
                _save_all([updated if s.id == schedule_id else s for s in schedules])
    except Exception as exc:  # noqa: BLE001 - one document must not stop the beat; it is surfaced below
        logger.exception("Schedule %s has no next run and could not be armed", schedule_id)
        emit_event(logger, "schedule.run.skip", outcome="skipped", reason_code="slot_unarmable",
                   schedule_id=schedule_id, error=exc)
        record_skip(
            schedule_id, "slot_unarmable",
            "This schedule has no next run stored and its next cron window could not be "
            f"computed ({type(exc).__name__}: {str(exc)[:200]}). It will not run on its own: "
            "fix the cron expression or time zone on the schedule, or press Run now.",
        )
        return False
    emit_event(logger, "schedule.run.skip", outcome="skipped", reason_code="slot_armed",
               schedule_id=schedule_id)
    record_skip(
        schedule_id, "slot_armed",
        f"This schedule had no next run stored, so the scheduler set it to the next cron "
        f"window ({slot}) instead of running it now.",
    )
    return True


def seconds_until_next_schedule(
    now: datetime | None = None,
    *,
    cap: float = 60.0,
) -> float:
    """Seconds to sleep before the next enabled schedule is due.

    The beat used to sleep a fixed 60s after every pass, so a schedule that
    became due one second later waited almost a full minute (measured 25s,
    then 62s). Sleep until the soonest ``next_run_at``, never longer than
    ``cap``. An already-due schedule waits 1s so a document that fails to
    advance ``next_run_at`` cannot busy-loop the process.
    """
    current = now or schedule_clock.utc_now()
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    soonest: datetime | None = None
    for s in _load_all():
        try:
            if not s.enabled:
                continue
            nxt = _parse_ts(getattr(s, "next_run_at", None))
        except Exception:  # noqa: BLE001 — one document must not pin the sleep
            continue
        if nxt is None:
            continue
        if soonest is None or nxt < soonest:
            soonest = nxt
    if soonest is None:
        return float(cap)
    delta = (soonest - current).total_seconds()
    if delta <= 0:
        return 1.0
    return float(min(cap, max(1.0, delta)))


def _connector_default_location(connector_id: str) -> tuple[str, str]:
    """The (schema, database) a schedule with no explicit location writes into."""
    try:
        from services.connector_store import get_connector
        from services.workspace_filter import bound_workspace_filter

        # The writers being compared run in system scope; so does this read.
        with bound_workspace_filter(None):
            conn = get_connector(connector_id)
    except Exception:  # noqa: BLE001 — an unreadable connector has no default
        conn = None
    if conn is None:
        return "", ""
    if isinstance(conn, Mapping):
        return str(conn.get("schema") or ""), str(conn.get("database") or "")
    return str(getattr(conn, "schema", "") or ""), str(getattr(conn, "database", "") or "")


def _location_key(schema: str, database: str, default: tuple[str, str]) -> tuple[str, str]:
    return (
        (str(schema or "").strip() or default[0]).strip().casefold(),
        (str(database or "").strip() or default[1]).strip().casefold(),
    )


def conflicting_dest_writers(
    dest_connector_id: str,
    dest_table: str,
    *,
    exclude_schedule_id: str = "",
    dest_schema: str = "",
    dest_database: str = "",
) -> list[PipelineSchedule]:
    """Enabled pipelines already writing the same destination table (D104).

    Fivetran/Airbyte treat one destination table as owned by one pipeline —
    a second writer is a conflict to surface at creation, not a runtime key
    collision. The comparison folds case (Snowflake uppercases unquoted
    identifiers) so ``hq1200_shared`` and ``HQ1200_SHARED`` are one table.
    Disabled schedules hold no write claim and are not conflicts.

    The table is located by schema and database too (QA Snowflake D11): an
    empty location is the connector's default, so ``DST.T`` and ``SRC.T`` on
    one connector are two tables, while ``T`` and ``<default schema>.T`` are one.

    This reads the same store, unfiltered, as the scheduler that will run
    these writers; :func:`describe_dest_conflicts` decides what the caller may
    be shown about each one (QA Snowflake D12).
    """
    dst = str(dest_connector_id or "").strip()
    tbl = str(dest_table or "").strip()
    if not dst or not tbl:
        return []
    exclude = str(exclude_schedule_id or "").strip()
    candidates = [
        s
        for s in _load_all()
        if getattr(s, "enabled", False)
        and str(getattr(s, "id", "") or "") != exclude
        and str(getattr(s, "dest_connector_id", "") or "").strip() == dst
        and str(getattr(s, "dest_table", "") or "").strip().casefold() == tbl.casefold()
    ]
    if not candidates:
        return []
    explicit = any(
        str(getattr(s, "dest_schema", "") or "").strip()
        or str(getattr(s, "dest_database", "") or "").strip()
        for s in candidates
    ) or bool(str(dest_schema or "").strip() or str(dest_database or "").strip())
    if not explicit:
        return candidates
    default = _connector_default_location(dst)
    wanted = _location_key(dest_schema, dest_database, default)
    return [
        s
        for s in candidates
        if _location_key(
            str(getattr(s, "dest_schema", "") or ""),
            str(getattr(s, "dest_database", "") or ""),
            default,
        )
        == wanted
    ]


#: Where a platform admin lists and reconciles pipeline registrations that no
#: workspace can see (``services.schedule_orphans``).
ORPHAN_ADMIN_ROUTE = "/api/v1/schedules/admin/orphans"


#: Default scope for :func:`describe_dest_conflicts`: the calling request's.
_CALLER_SCOPE: Any = object()


def describe_dest_conflicts(
    writers: Sequence[PipelineSchedule],
    workspace_filter: WorkspaceFilter | None | Any = _CALLER_SCOPE,
    *,
    limit: int = 3,
) -> str:
    """The conflict sentence for a caller in ``workspace_filter``.

    Left out, the scope is the calling request's (``current_workspace_filter``);
    ``None`` is system scope.

    A writer the caller's schedules API can read is named, so it can be opened
    and paused or deleted. A writer outside that scope still blocks — the
    scheduler runs it regardless — but only its count is told, with the admin
    route that can reconcile it: naming another workspace's pipeline would
    leak it, and naming nothing left QA with "1 enabled pipeline" that GET,
    list and DELETE all answered 404 for (QA Snowflake D12). ``None`` is
    system scope: every writer is visible.
    """
    if workspace_filter is _CALLER_SCOPE:
        from services.workspace_filter import current_workspace_filter

        workspace_filter = current_workspace_filter()
    visible = [
        s for s in writers
        if workspace_filter is None or workspace_filter.matches(getattr(s, "workspace_id", ""))
    ]
    hidden = len(writers) - len(visible)
    parts = [describe_dest_conflict(s) for s in visible[:limit]]
    if hidden:
        parts.append(
            f"{hidden} pipeline registration(s) not visible in this workspace "
            "(orphaned, or owned by another workspace) — a platform admin can "
            f"list and reconcile them at {ORPHAN_ADMIN_ROUTE}"
        )
    return "; ".join(parts)


def describe_dest_conflict(schedule: PipelineSchedule) -> str:
    """One-line conflict description naming the pipeline and its sync mode."""
    name = str(getattr(schedule, "name", "") or "").strip() or "(unnamed)"
    sid = str(getattr(schedule, "id", "") or "")
    mode = str(getattr(schedule, "sync_mode", "") or "unknown mode")
    return f"“{name}” ({sid}) — {mode}"
