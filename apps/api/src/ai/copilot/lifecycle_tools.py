"""Lifecycle operations Pilot can stage: job cancel/retry/resume/replay, connector
test/delete, schedule pause/resume/cadence/delete.

Every mutation here follows the same contract as ``run_schedule_now``: the tool
resolves the object, writes a redacted preview, stages an ack on the server
ledger and returns ``requires_confirm``. Nothing changes until the operator
presses Confirm, and the Confirm endpoint performs the write through the same
REST handler the screen uses — so Pilot never grows a second cancel or delete
implementation with its own rules.

Resolution is deliberately conservative. A job is picked by id, or by a
status word ("the failed job", "the running transfer") only when exactly one
job carries that status in the recent window. A connector or schedule name
matches in full (case-insensitive). Delete, update, and CDC prepare also
refuse a dialect word. Two objects with the same name are an error.
"""

from __future__ import annotations

import logging

import re
from typing import TYPE_CHECKING, Any

from .schema_tools import AmbiguousConnectorError, _connector_dict, _tool_result

_logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    from .tools import ToolResult

_JOB_ID = re.compile(
    r"\b([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}|[0-9a-f]{24})\b"
    r"|\b(?:job|run|transfer)\s+(?:id\s+)?#?([A-Za-z0-9][A-Za-z0-9_-]{7,})\b",
    re.I,
)


def short_job_id(job_id: str) -> str:
    return job_id if len(job_id) <= 24 else job_id[:8]

_TERMINAL = {"completed", "completed_with_quarantine", "completed_with_warnings", "failed", "cancelled"}
_ACTIVE = {"pending", "queued", "running", "starting", "paused"}

# Status words an operator uses to point at a job without pasting its id.
_STATUS_WORDS: dict[str, set[str]] = {
    "failed": {"failed"},
    "running": {"running", "starting", "pending", "queued"},
    "paused": {"paused"},
    "cancelled": {"cancelled"},
    "quarantine": {"completed_with_quarantine"},
    "quarantined": {"completed_with_quarantine"},
}


LIFECYCLE_TOOL_DEFINITIONS: list[dict] = [
    {
        "name": "cancel_job",
        "description": (
            "Stage cancellation of a running or queued transfer job. Returns a pending "
            "action — nothing stops until the operator confirms."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "job_id": {"type": "string"},
                "selector": {
                    "type": "string",
                    "description": "'last', 'running' or 'failed' when no id was given",
                },
            },
            "required": [],
        },
    },
    {
        "name": "retry_job",
        "description": (
            "Stage a from-zero re-run of a failed or cancelled transfer as a new job. "
            "Pending action; the REST retry rules (duplicate protection) apply on Confirm. "
            "A completed or completed-with-quarantine job uses rerun_job. Pass "
            "risk_acceptance to quarantine the rows that failed to cast and load "
            "the valid ones."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "job_id": {"type": "string"},
                "selector": {"type": "string"},
                "risk_acceptance": {
                    "type": "object",
                    "description": (
                        "Load the rows that cast and quarantine the ones that do "
                        "not (the job failed on sample cast failures). "
                        "{approved_by, reason, execution_policy: CAST_AND_CONTINUE, "
                        "on_cast_failure: quarantine, columns?: [names that fail]}."
                    ),
                },
            },
            "required": [],
        },
    },
    {
        "name": "rerun_job",
        "description": (
            "Stage a new run of a completed, completed-with-quarantine, or cancelled "
            "job. The new job records rerun_of and keeps preflight (skip_preflight "
            "stays false). Append that already committed rows is refused unless "
            "force is true. A failed job uses retry_job."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "job_id": {"type": "string"},
                "selector": {"type": "string"},
                "force": {
                    "type": "boolean",
                    "description": "Accept a second copy of rows an append already committed.",
                },
                "risk_acceptance": {
                    "type": "object",
                    "description": (
                        "Load the rows that still cast and quarantine the ones that "
                        "no longer do (the source changed since the first run). "
                        "{approved_by, reason, execution_policy: CAST_AND_CONTINUE, "
                        "on_cast_failure: quarantine, columns?: [names that fail]}."
                    ),
                },
            },
            "required": [],
        },
    },
    {
        "name": "resume_job",
        "description": (
            "Stage resumption of a failed or paused transfer from its last committed "
            "checkpoint. Pending action until Confirm."
        ),
        "input_schema": {
            "type": "object",
            "properties": {"job_id": {"type": "string"}, "selector": {"type": "string"}},
            "required": [],
        },
    },
    {
        "name": "replay_quarantine",
        "description": (
            "Stage a replay of a job's open quarantine rows through the same writer "
            "the screen uses. Pass transform_overrides to replace the cast that "
            "quarantined the cell, and rows to send edited cell values. Without "
            "those, the original mapping is used. Pending action until Confirm."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "job_id": {"type": "string"},
                "selector": {"type": "string"},
                "transform_overrides": {
                    "type": "object",
                    "description": "Source column to transform, applied on Confirm.",
                },
                "rows": {
                    "type": "array",
                    "description": "Edited quarantine records. Empty replays every open row.",
                    "items": {"type": "object"},
                },
            },
            "required": [],
        },
    },
    {
        "name": "repair_cdc_drift",
        "description": (
            "Stage an operator-confirmed, fenced copy of selected CDC drifted rows. "
            "This is state convergence / reconciliation, not log replay."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "job_id": {"type": "string"},
                "selector": {
                    "type": "string",
                    "description": "'last', 'running' or 'failed' when no id was given",
                },
                "key_ids": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Key IDs from the job's drift evidence; empty selects all evidenced keys.",
                },
            },
            "required": [],
        },
    },
    {
        "name": "clear_cursor_resnapshot",
        "description": (
            "Clear an incremental/CDC watermark so the next run re-snapshots "
            "from scratch. The recovery action a fail-closed 'destination reset' "
            "refusal names. Pending action until Confirm; clearing does not "
            "rewind the destination — at-least-once upsert may re-apply rows."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "cursor_key": {"type": "string"},
                "reason": {"type": "string"},
            },
            "required": ["cursor_key"],
        },
    },
    {
        "name": "list_cdc_captures",
        "description": (
            "List the replication slots and publications on a saved PostgreSQL "
            "source: which ones Datawrap created, the CDC schedules using each, "
            "whether the captured table still exists, the WAL each retains, and "
            "a warning for every orphaned slot (no live schedule, or source table "
            "gone). Read-only."
        ),
        "input_schema": {
            "type": "object",
            "properties": {"connector_id": {"type": "string"}, "name": {"type": "string"}},
            "required": [],
        },
    },
    {
        "name": "cleanup_cdc_captures",
        "description": (
            "Stage dropping orphaned Datawrap replication slots / publications on a "
            "saved PostgreSQL source (all cleanable ones, or the slot_names given). "
            "Only slots Datawrap created, with no reader attached, that no live CDC "
            "schedule uses or whose source table is gone. Destructive; pending "
            "action until Confirm."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "connector_id": {"type": "string"},
                "name": {"type": "string"},
                "slot_names": {"type": "array", "items": {"type": "string"}},
                "include_unregistered": {"type": "boolean"},
                "reason": {"type": "string"},
            },
            "required": [],
        },
    },
    {
        "name": "list_cdc_mapping_reviews",
        "description": (
            "List the CDC mapping reviews on a saved source: tables whose schema "
            "changed while CDC was reading them. An open review holds the "
            "schedules that read that table (and only that table) until it is "
            "acknowledged. Read-only."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "connector_id": {"type": "string"},
                "name": {"type": "string", "description": "Saved source connector name"},
                "table": {"type": "string", "description": "Only reviews on this table"},
                "status": {"type": "string", "description": "open (default), acknowledged or all"},
            },
            "required": [],
        },
    },
    {
        "name": "acknowledge_cdc_mapping_review",
        "description": (
            "Stage acknowledging one CDC mapping review after the mapping for its "
            "table was checked, so the schedules on that table may run again. "
            "Does not remap columns; CDC stays at-least-once. Pending action "
            "until Confirm."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "review_id": {"type": "string"},
                "reason": {"type": "string"},
            },
            "required": ["review_id"],
        },
    },
    {
        "name": "rebaseline_transfer",
        "description": (
            "Accept the current destination as the append-continuity baseline for "
            "a saved destination connector + table (audited, requires a reason). "
            "The recovery action a continuity mismatch names. Pending action "
            "until Confirm; never touches destination data."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "connector_id": {"type": "string"},
                "name": {"type": "string"},
                "table": {"type": "string"},
                "reason": {"type": "string"},
            },
            "required": ["reason"],
        },
    },
    {
        "name": "test_connector",
        "description": (
            "Probe a saved connector's connectivity now (same as the Test button) and "
            "report the result. Read-only apart from the last-tested badge."
        ),
        "input_schema": {
            "type": "object",
            "properties": {"connector_id": {"type": "string"}, "name": {"type": "string"}},
            "required": [],
        },
    },
    {
        "name": "delete_connector",
        "description": (
            "Stage deletion of one saved connector by name or id. Destructive; pending "
            "action until Confirm. Never deletes more than one connector per ask. A "
            "connector that schedules use is refused until bound_schedules says what "
            "happens to them: pause, repoint (with repoint_to, a saved connector of the "
            "same type) or delete_schedules — the same rule as the REST delete."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "connector_id": {"type": "string"},
                "name": {"type": "string"},
                "bound_schedules": {
                    "type": "string",
                    "enum": ["", "pause", "repoint", "delete_schedules"],
                    "description": "What happens to schedules that use this connector.",
                },
                "repoint_to": {
                    "type": "string",
                    "description": "With bound_schedules=repoint: the connector id the schedules move to.",
                },
            },
            "required": [],
        },
    },
    {
        "name": "update_connector",
        "description": (
            "Stage a change to one saved connector's connection fields (host, port, "
            "database, username, password, connection_string, schema, ssl, "
            "warehouse, auth_role, auth_mode, SFTP host-key trust, SQL Server "
            "trust_server_certificate) or its name. Pending action until Confirm; "
            "the connector id, and every pipeline bound to it, stay the same. "
            "Secrets are never echoed."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "connector_id": {"type": "string"},
                "name": {"type": "string"},
                "host": {"type": "string"},
                "port": {"type": "integer"},
                "database": {"type": "string"},
                "username": {"type": "string"},
                "password": {"type": "string"},
                "connection_string": {"type": "string"},
                "schema": {"type": "string"},
                "ssl": {"type": "boolean"},
                "new_name": {"type": "string"},
                "host_key": {
                    "type": "string",
                    "description": "SFTP only: operator-approved server key fingerprint (SHA256:...) shown by a failed test; pins this connector.",
                },
                "known_hosts": {
                    "type": "string",
                    "description": "SFTP only: known_hosts entry or file contents to trust for this connector.",
                },
                "host_key_policy": {
                    "type": "string",
                    "description": "SFTP only: host-key policy (e.g. strict/pin/auto) recorded with the connector.",
                },
                "trust_server_certificate": {
                    "type": "boolean",
                    "description": "SQL Server only: operator-declared skip of TLS chain verification for self-signed / private-CA servers.",
                },
                "warehouse": {
                    "type": "string",
                    "description": "Engine warehouse (Snowflake warehouse, e.g. COMPUTE_WH).",
                },
                "auth_role": {
                    "type": "string",
                    "description": (
                        "Engine login role (Snowflake account role, e.g. ACCOUNTADMIN) — "
                        "distinct from the topology role (source/destination/both)."
                    ),
                },
                "auth_mode": {
                    "type": "string",
                    "description": (
                        "Declared authentication mode: user_pass, pat (Snowflake "
                        "programmatic access token), key_pair, connection_string, "
                        "service_account, api_key. Determines which credential the "
                        "driver uses — a PAT/password record never routes to key-pair."
                    ),
                },
                "private_key": {
                    "type": "string",
                    "description": (
                        "PKCS#8 private key for key_pair auth (never echoed). "
                        "Omit to leave unchanged; pass \"\" to explicitly clear "
                        "a stored key (stray-key repair)."
                    ),
                },
                "private_key_passphrase": {
                    "type": "string",
                    "description": (
                        "Passphrase for the private key (never echoed; stored in "
                        "the password field). Omit to leave unchanged; pass \"\" "
                        "to clear it."
                    ),
                },
                "secret_sha256": {
                    "type": "string",
                    "description": (
                        "Optional SHA-256 hex of the secret being staged — the "
                        "server fails loudly when the received secret's hash "
                        "differs, so a truncated credential is never stored."
                    ),
                },
                "secret_field": {
                    "type": "string",
                    "description": "When the call carries several secret fields, name the field secret_length/secret_sha256 cover (e.g. password, private_key).",
                },
                "secret_length": {
                    "type": "integer",
                    "description": (
                        "Optional byte length of the secret being staged — the "
                        "server fails loudly when the received secret's length "
                        "differs, so a truncated credential is never stored."
                    ),
                },
            },
            "required": [],
        },
    },
    {
        "name": "set_schedule_enabled",
        "description": (
            "Stage pausing (enabled=false) or resuming (enabled=true) a pipeline "
            "schedule. Pending action until Confirm."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "schedule_id": {"type": "string"},
                "name": {"type": "string"},
                "enabled": {"type": "boolean"},
            },
            "required": ["enabled"],
        },
    },
    {
        "name": "delete_schedule",
        "description": (
            "Stage deletion of one pipeline schedule by name or id. Destructive; "
            "pending action until Confirm."
        ),
        "input_schema": {
            "type": "object",
            "properties": {"schedule_id": {"type": "string"}, "name": {"type": "string"}},
            "required": [],
        },
    },
    {
        "name": "update_schedule",
        "description": (
            "Stage a cadence or name change on one existing pipeline. The route, "
            "the mapping, and the sync mode stay as they are — this does not "
            "re-plan the transfer. An interval with no clock (hourly) clears a "
            "previous cron. Pending action until Confirm."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "schedule_id": {"type": "string"},
                "name": {"type": "string", "description": "Current pipeline name"},
                "cadence": {
                    "type": "string",
                    "description": "New cadence in the operator's words, e.g. daily at 03:00 UTC or hourly",
                },
                "new_name": {"type": "string", "description": "Rename the pipeline. Omit to keep the name."},
            },
            "required": [],
        },
    },
    {
        "name": "prepare_cdc_source",
        "description": (
            "Stage the server settings continuous CDC needs on one saved database. "
            "PostgreSQL: write wal_level=logical (slots and WAL senders at 10) to "
            "postgresql.auto.conf. Restart PostgreSQL from the host so the "
            "postmaster reads it. MySQL: GRANT REPLICATION SLAVE, "
            "REPLICATION CLIENT to the saved user, then persist gtid_mode=ON when "
            "that user is allowed to. Nothing changes until Confirm. A role that "
            "cannot run the statement is reported; a GTID is not invented."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "connector_id": {"type": "string"},
                "name": {"type": "string", "description": "Saved connector name"},
                "restart": {
                    "type": "boolean",
                    "description": (
                        "Record that the operator will restart PostgreSQL from the "
                        "host after ALTER SYSTEM. Confirm writes postgresql.auto.conf only."
                    ),
                    "default": True,
                },
                "enable_gtid": {
                    "type": "boolean",
                    "description": "Persist MySQL GTID after the replication grant. Default true.",
                    "default": True,
                },
            },
            "required": [],
        },
    },
]

LIFECYCLE_TOOL_NAMES: frozenset[str] = frozenset(t["name"] for t in LIFECYCLE_TOOL_DEFINITIONS)

#: tool -> ack kind. The kind is what Confirm dispatches on and what the
#: permission table re-checks at confirm time.
ACK_KIND_BY_TOOL: dict[str, str] = {
    "cancel_job": "cancel_job",
    "retry_job": "retry_job",
    "rerun_job": "rerun_job",
    "resume_job": "resume_job",
    "replay_quarantine": "replay_quarantine",
    "repair_cdc_drift": "repair_cdc_drift",
    "delete_connector": "delete_connector",
    "update_connector": "update_connector",
    "set_schedule_enabled": "set_schedule_enabled",
    "delete_schedule": "delete_schedule",
    "update_schedule": "update_schedule",
    "prepare_cdc_source": "prepare_cdc_source",
    "clear_cursor_resnapshot": "clear_cursor_resnapshot",
    "rebaseline_transfer": "rebaseline_transfer",
    "recover_schedule_destination": "recover_schedule_destination",
    "cleanup_cdc_captures": "cleanup_cdc_captures",
    "acknowledge_cdc_mapping_review": "acknowledge_cdc_mapping_review",
}


def _endpoint_label(endpoint: dict[str, Any]) -> str:
    """What to call a stored endpoint in a preview: its saved connector's name.

    The stored endpoint carries ``connector_id`` and ``format`` (never a
    ``connector_name`` or ``type``), so the preview of a rerun / retry / resume
    showed blank source and destination (D172). Falls back to the engine and
    then the file kind when the connector is gone or the endpoint is inline.
    """
    name = str(endpoint.get("connector_name") or endpoint.get("name") or "").strip()
    connector_id = str(endpoint.get("connector_id") or "").strip()
    if not name and connector_id:
        try:
            from services.connector_store import get_connector

            saved = get_connector(connector_id)
            name = str(getattr(saved, "name", "") or "").strip()
        except Exception as exc:  # noqa: BLE001 - a preview label must not fail the tool
            _logger.debug("connector name lookup failed for %s: %s", connector_id, exc)
    return (
        name
        or str(endpoint.get("format") or endpoint.get("type") or "").strip()
        or str(endpoint.get("kind") or "").strip()
    )


def _job_brief(job: dict[str, Any]) -> dict[str, Any]:
    req = job.get("transfer_request") or {}
    src = req.get("source") or {}
    dst = req.get("destination") or {}
    return {
        "job_id": str(job.get("id") or job.get("job_id") or job.get("_id") or ""),
        "status": str(job.get("status") or ""),
        "source": _endpoint_label(src),
        "destination": _endpoint_label(dst),
        "table": str(src.get("table") or src.get("collection") or req.get("source_table") or ""),
        "destination_table": str(dst.get("table") or dst.get("collection") or ""),
        "rows_written": job.get("rows_written"),
        "rejected_rows": _open_quarantine_count(job),
        "progress_pct": job.get("progress_pct"),
    }


def _open_quarantine_count(job: dict[str, Any]) -> int:
    """Open findings, not the historical rejected_rows counter (R4-D05).

    A replay that closes some rows used to keep advertising the original
    count, so the next preview said 6 rejected when 3 were still open.
    """
    from services.quarantine_dlq import open_quarantine_details

    stored = [
        d
        for d in (
            job.get("rejected_details")
            or (job.get("destination_summary") or {}).get("rejected_details")
            or []
        )
        if isinstance(d, dict)
    ]
    if stored:
        return len(open_quarantine_details(stored))
    try:
        return int(job.get("rejected_rows") or 0)
    except (TypeError, ValueError):
        return 0


def resolve_job(job_id: str = "", selector: str = "") -> tuple[dict[str, Any] | None, str]:
    """Return ``(job, clarification)``. A clarification is a question, never a guess."""
    from .job_reads import list_transfer_jobs, read_transfer_job

    jid = (job_id or "").strip()
    if jid:
        job = read_transfer_job(jid)
        if job:
            return job, ""
        return None, f"Job '{jid}' was not found. Copy the id from Jobs / Job Theater."
    sel = (selector or "").strip().lower()
    jobs, _counts, _store = list_transfer_jobs(limit=25)
    if not jobs:
        return None, "There are no transfer jobs in this workspace yet."
    if sel in {"", "last", "latest", "recent", "most recent", "newest"}:
        newest = jobs[0]
        full = read_transfer_job(str(newest.get("id") or newest.get("job_id") or ""))
        return (full or newest), ""
    wanted = _STATUS_WORDS.get(sel)
    if not wanted:
        return None, f"I don't know which job “{sel}” means — give the job id, or say “the last job” or “the failed job”."
    matches = [j for j in jobs if str(j.get("status") or "").lower() in wanted]
    if not matches:
        return None, f"No {sel} job in the last {len(jobs)} jobs."
    if len(matches) > 1:
        ids = ", ".join(f"**{short_job_id(str(j.get('id') or j.get('job_id') or ''))}**" for j in matches[:5])
        return None, f"More than one job is {sel}. Which one? {ids}"
    full = read_transfer_job(str(matches[0].get("id") or matches[0].get("job_id") or ""))
    return (full or matches[0]), ""


def _stage(tool: str, *, payload: dict[str, Any], preview: dict[str, Any], label: str, destructive: bool) -> ToolResult:
    from .ack_ledger import get_ack_ledger

    from .ack_ledger import stamp_caller_workspace

    kind = ACK_KIND_BY_TOOL[tool]
    payload = stamp_caller_workspace(payload)
    ack_id = get_ack_ledger().put(kind=kind, payload=payload, preview=preview)
    return _tool_result(tool,
        success=True,
        output={
            "action": kind,
            "label": label,
            "risk": "mutate",
            "destructive": destructive,
            "requires_confirm": True,
            "ack_id": ack_id,
            "preview": preview,
            **{k: v for k, v in payload.items() if k not in preview},
        },
    )


def normalize_quarantine_replay_edits(
    transform_overrides: Any = None,
    rows: Any = None,
) -> tuple[dict[str, str], list[dict[str, Any]], str]:
    """The edits Confirm will hand to the screen's quarantine replay.

    An empty result means replay the open rows with the original mapping.
    A non-empty error string refuses the stage — a bad edit must not become
    an ack that Confirm then applies as the original integer cast.
    """
    raw_overrides = transform_overrides or {}
    if not isinstance(raw_overrides, dict):
        return {}, [], "transform_overrides must name each source column and its transform."
    overrides: dict[str, str] = {}
    for key, value in raw_overrides.items():
        column = str(key or "").strip()
        transform = str(value or "").strip()
        if not column or not transform:
            return {}, [], "Each transform override needs a source column and a transform."
        overrides[column] = transform
    raw_rows = rows or []
    if not isinstance(raw_rows, list):
        return {}, [], "rows must be a list of quarantine records."
    edited: list[dict[str, Any]] = []
    for item in raw_rows:
        if not isinstance(item, dict):
            return {}, [], "Each edited quarantine row must be an object."
        edited.append(dict(item))
    return overrides, edited, ""


def _job_mapped_sources(job: dict[str, Any]) -> list[str]:
    """Source columns the job's saved mapping reads (empty when unknown)."""
    req = job.get("transfer_request") or {}
    return [
        str(m.get("source") or m.get("source_column") or "")
        for m in (req.get("mappings") or [] if isinstance(req, dict) else [])
        if isinstance(m, dict)
    ]


def _job_tool(
    tool: str,
    job_id: str,
    selector: str,
    transform_overrides: Any = None,
    rows: Any = None,
    key_ids: Any = None,
    force: bool = False,
    risk_acceptance: Any = None,
) -> ToolResult:
    if not (job_id or "").strip() and not (selector or "").strip():
        # A mutating call with no target must not fall through to the
        # implicit "latest job" — replay_quarantine {} silently aimed at
        # whatever job happened to be newest (QA Q06). Naming a selector
        # ("the last job", "the failed job") stays allowed; an empty call
        # names nothing.
        return _tool_result(
            tool,
            success=False,
            output=None,
            error=(
                "Which job? Give the job_id, or name a selector like "
                "“the last job” — a mutating call with no target is refused."
            ),
        )
    job, clarify = resolve_job(job_id, selector)
    if not job:
        return _tool_result(tool, success=False, output=None, error=clarify)
    brief = _job_brief(job)
    status = brief["status"].lower()
    jid = brief["job_id"]
    short = short_job_id(jid)
    if tool == "repair_cdc_drift":
        extras = job.get("extras") if isinstance(job.get("extras"), dict) else {}
        evidence = extras.get("cdc_drift_repair")
        request = job.get("transfer_request") or {}
        source = request.get("source") or {}
        destination = request.get("destination") or {}
        if not isinstance(evidence, dict) or evidence.get("action") != "operator_fenced_repair_required":
            return _tool_result(
                tool,
                success=False,
                output=None,
                error="This job has no operator-fenced CDC drift evidence to repair.",
            )
        from services.cdc_drift_repair import drift_repair_refusal
        from src.transfer.connector_capabilities import resolve_driver_type

        # D437: refuse at preview, with the reason, before any confirm card.
        dest_format = str(destination.get("format") or evidence.get("dest_type") or "")
        refusal = drift_repair_refusal(resolve_driver_type(dest_format)) if dest_format else ""
        if refusal:
            return _tool_result(tool, success=False, output=None, error=refusal)
        if (
            str(evidence.get("source_table") or "") != str(source.get("table") or source.get("collection") or "")
            or str(evidence.get("dest_table") or "") != str(destination.get("table") or destination.get("collection") or "")
            or not str(job.get("cdc_lease_cursor_key") or "").strip()
            or str(job.get("cdc_lease_cursor_key")) != str(evidence.get("cursor_key") or "")
        ):
            return _tool_result(
                tool,
                success=False,
                output=None,
                error="CDC drift evidence does not match this job's table or cursor.",
            )
        evidence_keys = evidence.get("keys")
        if not isinstance(evidence_keys, list):
            return _tool_result(
                tool,
                success=False,
                output=None,
                error="CDC drift evidence has no selectable key IDs.",
            )
        available = {
            str(item.get("key_id") or "")
            for item in evidence_keys
            if isinstance(item, dict) and item.get("key_id")
        }
        if not isinstance(key_ids, list):
            return _tool_result(
                tool,
                success=False,
                output=None,
                error="key_ids must be a list of evidenced key IDs.",
            )
        selected = [str(item) for item in key_ids] if key_ids else sorted(available)
        if not selected or not set(selected).issubset(available):
            return _tool_result(
                tool,
                success=False,
                output=None,
                error="Select only key IDs present in this job's CDC drift evidence.",
            )
        table = str(evidence.get("dest_table") or "")
        position = evidence.get("committed_position")
        preview = {
            "table": table,
            "key_count": len(selected),
            "committed_position": position,
        }
        return _stage(
            tool,
            payload={"job_id": jid, "key_ids": selected},
            preview=preview,
            label=(
                f"Re-copy {len(selected)} drifted row(s) from source "
                "(state reconciliation, not log replay)"
            ),
            destructive=True,
        )
    if tool == "cancel_job":
        if status in _TERMINAL:
            return _tool_result(tool, success=False, output=None,
                error=f"Job {short} is already {status} — there is nothing to cancel.",
            )
        return _stage(tool, payload={"job_id": jid}, preview=brief,
                      label=f"Cancel job {short} ({status})", destructive=False)
    if tool == "retry_job":
        if status in {"completed", "completed_with_quarantine", "success", "succeeded"}:
            return _tool_result(tool, success=False, output=None,
                error=(
                    f"Job {short} is {status}. A finished run is re-run with "
                    "rerun_job, which keeps preflight. retry_job is only for a "
                    "failed or cancelled job."
                ),
            )
        if status not in {"failed", "cancelled"}:
            return _tool_result(tool, success=False, output=None,
                error=f"Job {short} is {status}; only a failed or cancelled job can be retried from zero. Use resume for a paused job.",
            )
        if risk_acceptance is not None and not isinstance(risk_acceptance, dict):
            return _tool_result(tool, success=False, output=None,
                error="risk_acceptance must be an object {approved_by, reason, execution_policy, ...}.",
            )
        retry_payload: dict[str, Any] = {"job_id": jid}
        retry_label = f"Retry job {short} from the beginning"
        if risk_acceptance:
            retry_payload["risk_acceptance"] = dict(risk_acceptance)
            retry_label += " — quarantine rows that do not cast"
        return _stage(tool, payload=retry_payload, preview=brief,
                      label=retry_label, destructive=True)
    if tool == "rerun_job":
        if status not in {"completed", "completed_with_quarantine", "cancelled", "success", "succeeded"}:
            return _tool_result(tool, success=False, output=None,
                error=(
                    f"Job {short} is {status or 'unknown'}. rerun_job is for a "
                    "completed, completed-with-quarantine, or cancelled job. "
                    "A failed job uses retry_job."
                ),
            )
        if risk_acceptance is not None and not isinstance(risk_acceptance, dict):
            return _tool_result(tool, success=False, output=None,
                error="risk_acceptance must be an object {approved_by, reason, execution_policy, ...}.",
            )
        payload: dict[str, Any] = {"job_id": jid, "force": bool(force)}
        label = f"Re-run job {short} (preflight kept)"
        if risk_acceptance:
            payload["risk_acceptance"] = dict(risk_acceptance)
            label += " — quarantine rows that no longer cast"
        return _stage(
            tool,
            payload=payload,
            preview=brief,
            label=label,
            destructive=True,
        )
    if tool == "resume_job":
        if status not in {"failed", "paused", "cancelled"}:
            return _tool_result(tool, success=False, output=None,
                error=f"Job {short} is {status}; only a failed, cancelled or paused job can be resumed from its checkpoint.",
            )
        from services.checkpoint_service import Checkpoint, evaluate_resume_safety

        cp_raw = job.get("checkpoint")
        safety = evaluate_resume_safety(
            Checkpoint.from_dict(cp_raw) if isinstance(cp_raw, dict) else cp_raw,
            job=job,
        )
        if not safety.get("ok"):
            reasons = [str(r) for r in (safety.get("reasons") or []) if str(r).strip()]
            detail = "; ".join(reasons) if reasons else "checkpoint not safe"
            return _tool_result(
                tool,
                success=False,
                output={"reasons": reasons, "honesty": safety.get("honesty")},
                error=f"Resume refused — checkpoint not safe: {detail}",
            )
        return _stage(tool, payload={"job_id": jid}, preview=brief,
                      label=f"Resume job {short} from its last checkpoint", destructive=False)
    if tool == "replay_quarantine":
        from services.quarantine_dlq import replay_parent_not_committed

        parent_refusal = replay_parent_not_committed(job)
        if parent_refusal:
            return _tool_result(tool, success=False, output=None, error=parent_refusal)
        if not (job.get("rejected_rows") or status == "completed_with_quarantine" or job.get("rejected_details")):
            return _tool_result(tool, success=False, output=None,
                error=f"Job {short} has no quarantined rows to replay.",
            )
        from services.quarantine_dlq import replay_quarantine_details

        stored = [
            d for d in (
                job.get("rejected_details")
                or (job.get("destination_summary") or {}).get("rejected_details")
                or []
            )
            if isinstance(d, dict)
        ]
        from services.reversibility_schedule import schedule_reversibility_block

        stored_request = job.get("transfer_request") if isinstance(job.get("transfer_request"), dict) else {}
        reversible = schedule_reversibility_block(stored_request)
        if reversible:
            return _tool_result(tool, success=False, output=None, error=reversible)
        if stored and not replay_quarantine_details(stored):
            return _tool_result(tool, success=False, output=None,
                error=(
                    f"Job {short} has only SKIP_ROW (contract skip) rows — they were "
                    "dropped by the signed Risk Contract and are kept for audit, not "
                    "quarantined for replay. Re-run the transfer without the SKIP_ROW "
                    "contract to load them."
                ),
            )
        overrides, edited, edit_error = normalize_quarantine_replay_edits(
            transform_overrides, rows
        )
        if not edit_error and overrides:
            from services.transform_engine import transform_override_refusal

            edit_error = transform_override_refusal(
                overrides, _job_mapped_sources(job)
            )
            if edit_error:
                _logger.warning("replay_quarantine %s: override refused: %s", short, edit_error)
        if edit_error:
            return _tool_result(tool, success=False, output=None, error=edit_error)
        payload = {"job_id": jid}
        if overrides:
            brief["transform_overrides"] = overrides
            payload["transform_overrides"] = overrides
        if edited:
            brief["edited_rows"] = len(edited)
            payload["rows"] = edited
        label = f"Replay quarantine rows of job {short}"
        if overrides or edited:
            label += " with the staged cell edits"
        return _stage(tool, payload=payload, preview=brief, label=label, destructive=False)
    return _tool_result(tool, success=False, output=None, error=f"Unknown job tool {tool}")


def _resolved_connector_id(conn: dict[str, Any]) -> str:
    """Public connector id, whichever field stores it.

    Canonical docs carry ``id``; docs written through paths that generated
    their own ``_id`` keep the public id in ``_id`` only (the same two-field
    resolution ``connector_store._connector_id_query`` uses for lookups).
    Resolving only ``id``/``connector_id`` produced briefs with
    ``connector_id: ""`` — probe/mark_tested/update/delete then acted on an
    empty id (X-23).
    """
    for field in ("id", "connector_id", "_id"):
        value = str(conn.get(field) or "").strip()
        if value:
            return value
    return ""


def connector_dial_endpoint(conn: dict[str, Any]) -> tuple[str, int, str]:
    """``(host, port, source)`` a saved connector really dials.

    One owner for every surface that shows a connector's endpoint (the
    create/test brief and list_connectors). A URL-form host is dialed on its
    own authority and a connection string overrides the host field; showing
    the stored driver default (443 / 8086) or ``None`` for those misreported
    the endpoint (D239). ``source`` is ``"connection_string"`` when the
    endpoint came from it, else ``""``.
    """
    host = str(conn.get("host") or "")
    port = int(conn.get("port") or 0)
    effective_host, effective_port, source = host, port, ""
    if "://" in host:
        # A URL-form host is dialed on its own authority (D239).
        try:
            from connectors.url_authority import parse_url_authority

            url = parse_url_authority(host)
            if url.host:
                effective_host = url.host
                effective_port = url.port or effective_port
        except Exception:
            pass
    # A connection string overrides the stored host field — the probe dials
    # the URL's authority, so reporting the form's 'localhost' misreports the
    # real endpoint on failures (QA C04).
    conn_str = str(conn.get("connection_string") or "")
    if conn_str:
        try:
            from connectors.url_authority import connection_string_endpoint

            endpoint = connection_string_endpoint(conn_str)
            if endpoint:
                effective_host, effective_port = (
                    endpoint[0],
                    endpoint[1] or effective_port,
                )
                source = "connection_string"
        except Exception:
            pass
    return effective_host, effective_port, source


def _connector_brief(conn: dict[str, Any]) -> dict[str, Any]:
    ctype = str(conn.get("type") or conn.get("format") or "")
    # Role is the driver's declared topology, not a stale stored string —
    # connectors saved before role normalization (pgvector with role=both)
    # would keep reporting the wrong side forever (QA C09).
    from services.connector_store import normalize_connector_role

    host = str(conn.get("host") or "")
    port = int(conn.get("port") or 0)
    effective_host, effective_port, source = connector_dial_endpoint(conn)
    brief = {
        "connector_id": _resolved_connector_id(conn),
        "name": str(conn.get("name") or ""),
        "type": ctype,
        "host": host,
        "database": str(conn.get("database") or ""),
        "role": normalize_connector_role(ctype, str(conn.get("role") or "")),
        "effective_host": effective_host,
        "effective_port": effective_port,
    }
    if source == "connection_string" and (effective_host, effective_port) != (host, port):
        brief["host_note"] = (
            f"Probe targets {effective_host}:{effective_port} from the "
            "connection string — the stored host field is not what is dialed."
        )
    return brief


def _unresolved_id_error(tool: str, conn: dict[str, Any]) -> ToolResult:
    """Refuse to probe or stage a write against a doc with no resolvable id.

    A connector doc that carries neither ``id`` nor ``_id`` cannot be
    addressed: probing or staging with ``connector_id=""`` would no-op or,
    worse, silently hit a different record. Fail closed instead (X-23).
    """
    name = str(conn.get("name") or "")
    _logger.warning(
        "%s refused: connector %r carries no resolvable id field",
        tool,
        name,
    )
    return _tool_result(
        tool,
        success=False,
        output={"name": name},
        error=(
            f"Connector “{name or '?'}” has no resolvable id — it cannot be "
            "tested, updated, or deleted through the assistant. Re-save it "
            "from the Connectors UI so it gets a canonical id."
        ),
    )


# Delete, in-place edit, and CDC prepare write or destroy an instance.
# A dialect word or a shared token is not enough to choose which one.
_EXACT_NAME_TOOLS = frozenset({
    "delete_connector",
    "update_connector",
    "prepare_cdc_source",
    # Accepting a baseline switches off the continuity guard for that table:
    # a near-miss name must not pick another connector (D204).
    "rebaseline_transfer",
})


def _connector(
    tool: str,
    connector_id: str,
    name: str,
    *,
    exact_name: bool | None = None,
) -> tuple[dict[str, Any] | None, ToolResult | None]:
    if not (connector_id or "").strip() and not (name or "").strip():
        return None, _tool_result(tool, success=False, output=None,
                                error="Which connector? Name a saved connector from Connectors.")
    strict = tool in _EXACT_NAME_TOOLS if exact_name is None else exact_name
    try:
        conn = _connector_dict(connector_id, name, exact_name=strict)
    except AmbiguousConnectorError as exc:
        return None, _tool_result(tool, success=False, output=None, error=exc.message)
    if not conn:
        return None, _tool_result(tool, success=False, output=None,
            error=f"No connector matched “{name or connector_id}”. Name a saved connector from Connectors.",
        )
    # A deadline then names this connector's host, not "a system" (D169).
    from .tool_deadline import note_step

    note_step(f"{tool}: reaching connector {conn.get('name') or ''}".strip(), conn, role="connector", if_unset=True)
    return conn, None


def describe_cdc_prepare(engine: str) -> dict[str, Any]:
    """Operator text for CDC setup. Only Postgres and MySQL-family engines are staged.

    SQL Server, Oracle, and TimescaleDB used to receive the MySQL grant
    preview, marked destructive, even though Confirm cannot run that SQL
    on those engines.
    """
    key = (engine or "").strip().lower()
    if key in {"postgresql", "postgres"}:
        return {
            "stage": True,
            "change": (
                "ALTER SYSTEM wal_level=logical, max_replication_slots=10, "
                "max_wal_senders=10. Restart PostgreSQL from the host afterward"
            ),
        }
    if key == "mysql":
        return {
            "stage": True,
            "change": (
                "GRANT REPLICATION SLAVE, REPLICATION CLIENT, then persist "
                "gtid_mode when allowed"
            ),
        }
    if key == "mariadb":
        return {
            "stage": True,
            "change": (
                "GRANT REPLICATION SLAVE, REPLICATION CLIENT on MariaDB. "
                "gtid_mode is MySQL-only and is not applied."
            ),
        }
    if key in {
        "sqlserver",
        "mssql",
        "microsoft_sql_server",
        "sql_server",
        "azure_sql",
        "azure_sql_database",
        "amazon_rds_sql_server",
    }:
        return {
            "stage": False,
            "change": (
                "SQL Server CDC is enabled with sys.sp_cdc_enable_db and "
                "sys.sp_cdc_enable_table. No MySQL replication grant was staged."
            ),
        }
    if key == "oracle":
        return {
            "stage": False,
            "change": (
                "Oracle CDC needs supplemental logging and LogMiner privileges. "
                "No MySQL replication grant was staged."
            ),
        }
    if key in {"timescaledb", "timescale"}:
        return {
            "stage": False,
            "change": (
                "CDC is not supported for source type 'timescaledb'. "
                "No server change was staged."
            ),
        }
    label = key or "this engine"
    return {
        "stage": False,
        "change": (
            f"CDC server prerequisites are not defined for {label}. "
            "No grant was staged."
        ),
    }


def prepare_cdc_source(
    connector_id: str = "",
    name: str = "",
    restart: bool = True,
    enable_gtid: bool = True,
) -> ToolResult:
    """Stage logical decoding or the MySQL replication grant. Confirm applies it."""
    conn, err = _connector("prepare_cdc_source", connector_id, name)
    if err:
        return err
    assert conn is not None
    brief = _connector_brief(conn)
    if not brief["connector_id"]:
        return _unresolved_id_error("prepare_cdc_source", conn)
    engine = str(brief.get("type") or conn.get("type") or "")
    described = describe_cdc_prepare(engine)
    if not described.get("stage"):
        return _tool_result(
            "prepare_cdc_source",
            success=False,
            output={**brief, "change": described.get("change"), "staged": False},
            error=str(described.get("change") or "CDC setup was not staged."),
        )
    preview = {
        **brief,
        "restart": bool(restart),
        "enable_gtid": bool(enable_gtid) and engine.strip().lower() == "mysql",
        "change": described["change"],
    }
    return _stage(
        "prepare_cdc_source",
        payload={
            "connector_id": brief["connector_id"],
            "name": brief["name"],
            "restart": bool(restart),
            "enable_gtid": bool(preview["enable_gtid"]),
        },
        preview=preview,
        label=f"Prepare CDC on {brief['name']}",
        destructive=True,
    )


def _host_executable_refusal(conn: dict[str, Any]) -> str | None:
    """The REST test route's ``require_admin_connector_access``, for tools (RB6).

    A ``singer_tap`` probe runs an executable on the API host every workspace
    shares, so only the platform admin may trigger it — through Pilot and MCP
    exactly as through ``POST /connectors/saved/{id}/test``. The principal is
    the one RBACMiddleware bound for this request.
    """
    from services.api_errors import ApiError
    from services.rbac import require_admin_connector_access

    from .tool_permissions import DENIAL_PREFIX, current_caller_role

    try:
        require_admin_connector_access(None, conn.get("type"))
    except ApiError as exc:
        if exc.code != "singer_admin_required":
            return exc.message  # taps disabled on this deployment: not a role refusal
        role = current_caller_role() or "member"
        return f"{DENIAL_PREFIX} ({role}) cannot test this connector: {exc.message}."
    return None


def test_connector(connector_id: str = "", name: str = "") -> ToolResult:
    conn, err = _connector("test_connector", connector_id, name)
    if err:
        return err
    assert conn is not None
    brief = _connector_brief(conn)
    if not brief["connector_id"]:
        return _unresolved_id_error("test_connector", conn)
    refusal = _host_executable_refusal(conn)
    if refusal:
        return _tool_result("test_connector", success=False, output=None, error=refusal)
    from src.transfer.connector_capabilities import unproven_wire_brand_refusal

    if brand := unproven_wire_brand_refusal(str(conn.get("type") or "")):
        return _tool_result("test_connector", success=False, output=None, error=brand)
    from services.connector_probe import probe_saved_connector
    from services.connector_store import mark_tested

    ok, message, _cfg = probe_saved_connector(brief["connector_id"], workspace_id=conn.get("workspace_id") or None)
    mark_tested(brief["connector_id"], ok)
    return _tool_result(
        "test_connector",
        success=True,
        output={**brief, "ok": bool(ok), "message": str(message or ""), "risk": "safe"},
    )


def delete_connector(
    connector_id: str = "", name: str = "", bound_schedules: str = "", repoint_to: str = "",
) -> ToolResult:
    conn, err = _connector("delete_connector", connector_id, name)
    if err:
        return err
    assert conn is not None
    brief = _connector_brief(conn)
    if not brief["connector_id"]:
        return _unresolved_id_error("delete_connector", conn)
    from types import SimpleNamespace

    from services.connector_delete_guard import ConnectorInUse, plan_connector_delete, schedules_bound_to

    workspace = str(conn.get("workspace_id") or "")
    bound = schedules_bound_to(brief["connector_id"], workspace)
    # D432: the REST delete's rule, decided up front so the stage never offers
    # a Confirm the delete would refuse. Confirm re-checks it: a schedule bound
    # in between is not acknowledged and the delete is refused again.
    target = SimpleNamespace(id=brief["connector_id"], name=brief["name"],
                             type=str(conn.get("type") or ""), workspace_id=workspace)
    try:
        plan = plan_connector_delete(
            target, workspace_id=workspace, action=bound_schedules,
            acknowledged=[r["id"] for r in bound] if bound_schedules else [],
            repoint_to=repoint_to,
        )
    except ConnectorInUse as exc:
        return _tool_result("delete_connector", success=False,
                            output={**brief, **exc.payload}, error=str(exc))
    except ValueError as exc:
        return _tool_result("delete_connector", success=False, output=brief, error=str(exc))
    preview = {**brief, "bound_schedules": [r["name"] for r in bound]}
    payload: dict[str, Any] = {"connector_id": brief["connector_id"], "name": brief["name"]}
    if bound:
        preview["bound_schedules_action"] = plan.action
        payload.update(
            bound_schedules_action=plan.action,
            acknowledge_schedules=[r["id"] for r in bound],
            repoint_to=plan.repoint_to,
        )
        if plan.repoint_to:
            preview["repoint_to"] = plan.repoint_to
    return _stage(
        "delete_connector",
        payload=payload,
        preview=preview,
        label=f"Delete connector “{brief['name']}”",
        destructive=True,
    )


_CONNECTOR_SECRET_FIELDS = frozenset({
    "password",
    "connection_string",
    "private_key",
    "private_key_passphrase",
    "service_account",
    "api_key",
})


def secret_integrity_error(
    *,
    secret_sha256: str = "",
    secret_length: int = 0,
    secret_field: str = "",
    **secrets: str,
) -> str | None:
    """Server-side integrity check for a staged credential.

    The caller declares the byte length and/or SHA-256 of the secret it
    intended to send. When the check parameters are present and no secret
    field was supplied, or the received secret's length/hash disagrees, the
    stage fails loudly — a truncated credential is never stored. The secret
    itself is never logged. When several secret fields arrive in one call,
    ``secret_field`` must name the field the declared length/hash covers —
    an ambiguous check is refused rather than guessed at.
    """
    want_len = int(secret_length or 0)
    want_hash = (secret_sha256 or "").strip().lower()
    if not want_len and not want_hash:
        return None
    provided = {k: v for k, v in secrets.items() if (v or "").strip()}
    if not provided:
        return (
            "A secret integrity check was declared (length/hash) but no secret "
            "field was supplied in this call. Nothing was staged."
        )
    named = (secret_field or "").strip()
    if len(provided) > 1 and not named:
        return (
            "A secret integrity check was declared but several secret fields "
            f"arrived ({', '.join(sorted(provided))}). Pass secret_field naming "
            "which field the length/hash covers. Nothing was staged."
        )
    if named:
        if named not in provided:
            return (
                f"secret_field {named!r} names no secret in this call "
                f"(supplied: {', '.join(sorted(provided))}). Nothing was staged."
            )
        field, value = named, provided[named]
    else:
        field, value = next(iter(provided.items()))
    import hashlib

    raw = value.encode("utf-8")
    if want_len and len(raw) != want_len:
        return (
            f"Secret integrity check failed for {field}: expected {want_len} "
            f"bytes but {len(raw)} arrived — the credential was truncated in "
            "transit. Nothing was stored."
        )
    if want_hash and hashlib.sha256(raw).hexdigest() != want_hash:
        return (
            f"Secret integrity check failed for {field}: SHA-256 of the "
            "received secret does not match the declared hash — the credential "
            "was mangled in transit. Nothing was stored."
        )
    return None


def update_connector(  # nosec B107
    connector_id: str = "",
    name: str = "",
    *,
    host: str = "",
    port: int = 0,
    database: str = "",
    username: str = "",
    password: str = "",
    connection_string: str = "",
    schema: str = "",
    ssl: bool | None = None,
    new_name: str = "",
    host_key: str = "",
    known_hosts: str = "",
    host_key_policy: str = "",
    trust_server_certificate: bool | None = None,
    warehouse: str = "",
    auth_role: str = "",
    auth_mode: str = "",
    private_key: str | None = None,
    private_key_passphrase: str | None = None,
    secret_sha256: str = "",
    secret_length: int = 0,
    secret_field: str = "",
) -> ToolResult:
    """Stage an in-place connector edit; Confirm applies it via ``PUT /saved-connectors``.

    Empty values mean "unchanged". The payload keeps the new secrets on the
    server-side ack ledger; the preview only says that a secret changed.
    SFTP host-key trust (``host_key``/``known_hosts``/``host_key_policy``) and
    SQL Server ``trust_server_certificate`` ride the same allow-listed
    ``ConnectorSaveDTO`` fields the UI writes — Confirm persists them under
    ``extra`` via the store's lift.
    """
    if (host_key or "").strip():
        from connectors.sftp_common import normalize_host_key_pin

        try:
            host_key = normalize_host_key_pin(host_key)
        except ValueError as exc:
            _logger.warning("update_connector refused a malformed SFTP host_key pin for %r", connector_id or name)
            return _tool_result("update_connector", success=False, output=None, error=str(exc))
    conn, err = _connector("update_connector", connector_id, name)
    if err:
        return err
    assert conn is not None
    brief = _connector_brief(conn)
    if not brief["connector_id"]:
        return _unresolved_id_error("update_connector", conn)
    integrity = secret_integrity_error(
        secret_sha256=secret_sha256,
        secret_length=secret_length,
        secret_field=secret_field,
        password=password,
        private_key=private_key,
        connection_string=connection_string,
    )
    if integrity:
        return _tool_result("update_connector", success=False, output=None, error=integrity)
    stored_extra = conn.get("extra") if isinstance(conn.get("extra"), dict) else {}
    requested: dict[str, Any] = {
        "host": (host or "").strip(),
        "port": int(port or 0),
        "database": (database or "").strip(),
        "username": (username or "").strip(),
        "password": password or "",
        "connection_string": (connection_string or "").strip(),
        "schema": (schema or "").strip(),
        "warehouse": (warehouse or "").strip(),
        # ``auth_role`` is the engine login role (Snowflake ACCOUNTADMIN & co.)
        # — distinct from the topology ``role`` (source/destination/both).
        "auth_role": (auth_role or "").strip(),
        "auth_mode": (auth_mode or "").strip().lower(),
        "name": (new_name or "").strip(),
    }
    # private_key: omitted = unchanged; "" = explicit clear (stray key removal);
    # value = replace. The clear rides a sentinel so the store can tell it from
    # the masked "" placeholder.
    clears: dict[str, str] = {}
    if private_key is not None:
        if private_key == "":
            clears["private_key"] = ""
        else:
            requested["private_key"] = private_key
    if private_key_passphrase is not None and private_key_passphrase != "":
        requested["password"] = private_key_passphrase
    # passphrase "" clears it too — the passphrase rides the ``password``
    # field on key-pair records, so clearing it clears that field.
    if private_key_passphrase is not None and private_key_passphrase == "":
        clears["password"] = ""
    # Trust extras live under ``extra`` on the stored record — compare against
    # that, not the record root.
    trust_requested = {
        "host_key": (host_key or "").strip(),
        "known_hosts": (known_hosts or "").strip(),
        "host_key_policy": (host_key_policy or "").strip(),
    }
    trust_changes = {
        k: v for k, v in trust_requested.items() if v and v != stored_extra.get(k)
    }
    # Snowflake key-pair records carry the key passphrase in the ``password``
    # field (the driver passes ``private_key_passphrase=password``) — the
    # save DTO has no separate passphrase column.
    changes = {k: v for k, v in requested.items() if v and v != conn.get(k)}
    # Explicit clears stage as the store's erase sentinel — masked "" would
    # otherwise preserve the stored secret (X-PAT stray-key repair).
    from services.connector_store import SECRET_CLEAR_SENTINEL

    already_empty = [f for f in clears if not conn.get(f)]
    for field, _ in clears.items():
        changes[field] = SECRET_CLEAR_SENTINEL
    shown = {
        k: (
            "(already empty)"
            if v == SECRET_CLEAR_SENTINEL and k in already_empty
            else "(cleared)"
            if v == SECRET_CLEAR_SENTINEL
            else "(changed — hidden)"
            if k in _CONNECTOR_SECRET_FIELDS
            else v
        )
        for k, v in changes.items()
    }
    changes.update(trust_changes)
    for _tk in trust_changes:
        shown.setdefault(_tk, trust_changes[_tk])
    if ssl is not None and bool(ssl) != bool(conn.get("ssl")):
        changes["ssl"] = bool(ssl)
    if trust_server_certificate is not None and bool(trust_server_certificate) != bool(
        stored_extra.get("trust_server_certificate")
    ):
        changes["trust_server_certificate"] = bool(trust_server_certificate)
    if not changes:
        return _tool_result(
            "update_connector",
            success=False,
            output=None,
            error=(
                f"What should change on “{brief['name']}”? Give a host, port, database, "
                "username, password, connection string, schema, warehouse, "
                "account role (auth_role), auth mode, private key, ssl, SFTP "
                "host-key trust, SQL Server trust_server_certificate, or a new name."
            ),
        )
    if "name" in changes:
        # Exact casefold only. A free name that is a prefix of another
        # connector is not a clash, and a name that matches nothing is free.
        # ``_connector_dict`` raises when nothing matches; that is not a clash.
        from services.connector_store import list_connectors

        target = str(changes["name"]).strip().casefold()
        taken = any(
            str(getattr(existing, "name", "") or "").strip().casefold() == target
            and str(getattr(existing, "id", "") or "") != brief["connector_id"]
            for existing in list_connectors(workspace_id=conn.get("workspace_id") or None)
        )
        if taken:
            return _tool_result(
                "update_connector",
                success=False,
                output=None,
                error=f"A connector named “{changes['name']}” already exists. Pick another name.",
            )
    conn_type = str(conn.get("type") or conn.get("db_type") or "")
    if conn_type.lower() in {"sftp", "ssh"} and "host" in changes:
        # D208: the URL's port is the dial port; an explicit port that
        # disagrees is refused instead of one of them silently winning.
        from connectors.sftp_common import sftp_port_conflict

        conflict = sftp_port_conflict(changes["host"], port)
        if conflict:
            return _tool_result("update_connector", success=False, output=None, error=conflict)
    if "port" in changes:
        from services.connector_request_limits import connector_port_error

        port_err = connector_port_error(changes["port"], str(conn.get("type") or conn.get("db_type") or ""))
        if port_err:
            return _tool_result("update_connector", success=False, output=None, error=port_err)
    if "host" in changes or "connection_string" in changes:
        from services.egress_guard import metadata_endpoint_refusal

        refusal = metadata_endpoint_refusal(
            str(changes.get("host") or ""),
            str(changes.get("connection_string") or ""),
            workspace_id=str(conn.get("workspace_id") or ""),
            db_type=str(
                changes.get("type") or conn.get("type") or conn.get("db_type") or ""
            ),
        )
        if refusal:
            return _tool_result("update_connector", success=False, output=None, error=refusal)
    _logger.info(
        "update_connector staged for %s (%s): fields=%s",
        brief["connector_id"], brief["type"], sorted(changes),
    )
    return _stage(
        "update_connector",
        payload={"connector_id": brief["connector_id"], "name": brief["name"], "changes": changes},
        preview={**brief, "changes": shown, "bound_schedules": _schedules_bound_to(
            brief["connector_id"], str(conn.get("workspace_id") or ""))},
        label=f"Update connector “{brief['name']}”",
        destructive=False,
    )


def _schedules_bound_to(connector_id: str, workspace_id: str = "") -> list[str]:
    from services.connector_delete_guard import schedules_bound_to

    return [row["name"] for row in schedules_bound_to(connector_id, workspace_id)][:10]


def _schedule(tool: str, resolver: Any, schedule_id: str, name: str) -> tuple[Any, "ToolResult | None"]:
    sched, clarify = resolver(schedule_id, name)
    if clarify:
        return None, _tool_result(tool, success=False, output=None, error=clarify)
    if not sched:
        return None, _tool_result(tool, success=False, output=None,
                                error="Which pipeline? Give a schedule name or id from Pipelines.")
    return sched, None


def set_schedule_enabled(resolver: Any, schedule_id: str = "", name: str = "", enabled: bool = True) -> ToolResult:
    sched, err = _schedule("set_schedule_enabled", resolver, schedule_id, name)
    if err:
        return err
    currently = bool(getattr(sched, "enabled", True))
    verb = "Resume" if enabled else "Pause"
    if currently == bool(enabled):
        state = "enabled" if currently else "paused"
        return _tool_result("set_schedule_enabled", success=False, output=None,
            error=f"Pipeline “{sched.name}” is already {state}.",
        )
    from services.schedule_store import visible_next_run_at

    preview = {
        "schedule_id": sched.id,
        "name": sched.name,
        "enabled_now": currently,
        "enabled_after": bool(enabled),
        "next_run_at": visible_next_run_at(sched) or "",
    }
    return _stage(
        "set_schedule_enabled",
        payload={"schedule_id": sched.id, "name": sched.name, "enabled": bool(enabled)},
        preview=preview,
        label=f"{verb} pipeline “{sched.name}”",
        destructive=False,
    )


def delete_schedule(resolver: Any, schedule_id: str = "", name: str = "") -> ToolResult:
    sched, err = _schedule("delete_schedule", resolver, schedule_id, name)
    if err:
        return err
    preview = {
        "schedule_id": sched.id,
        "name": sched.name,
        "sync_mode": str(getattr(sched, "sync_mode", "") or ""),
        "enabled": bool(getattr(sched, "enabled", True)),
        "runs_recorded": len(getattr(sched, "run_history", []) or []),
    }
    return _stage(
        "delete_schedule",
        payload={"schedule_id": sched.id, "name": sched.name},
        preview=preview,
        label=f"Delete pipeline “{sched.name}”",
        destructive=True,
    )


def update_schedule(
    resolver: Any,
    schedule_id: str = "",
    name: str = "",
    cadence: str = "",
    new_name: str = "",
) -> ToolResult:
    """Stage a clock or name change. The route is not re-planned.

    Confirm applies the patch through ``patch_pipeline_schedule``. A cadence
    that has no cron sends ``cron=""`` so a previous clock is cleared — omitting
    the field would keep the old cron. Mappings, connectors, and sync mode are
    left off the payload, so a down source cannot block a clock change and a
    later re-map cannot replace the approved contract.
    """
    sched, err = _schedule("update_schedule", resolver, schedule_id, name)
    if err:
        return err
    from services.reversibility_schedule import schedule_reversibility_block

    reversible = schedule_reversibility_block(sched)
    if reversible:
        return _tool_result("update_schedule", success=False, output=None, error=reversible)
    from .schedule_cadence import parse_cadence

    cadence_text = (cadence or "").strip()
    renamed = (new_name or "").strip()
    current_name = str(getattr(sched, "name", "") or "")
    if not cadence_text and not renamed:
        return _tool_result(
            "update_schedule",
            success=False,
            output=None,
            error=(
                "What should change? Give a cadence (hourly, daily at 03:00 UTC) "
                "or a new name. The route and the mapping stay as they are."
            ),
        )

    current_interval = str(getattr(sched, "interval", "") or "")
    current_cron = str(getattr(sched, "cron", "") or "")
    current_tz = str(getattr(sched, "timezone", "") or "UTC")
    from services.schedule_store import schedule_is_enabled

    payload: dict[str, Any] = {"schedule_id": sched.id}
    preview: dict[str, Any] = {
        "schedule_id": sched.id,
        "name": current_name,
        "interval": current_interval,
        "cron": current_cron,
        "timezone": current_tz,
        "enabled": schedule_is_enabled(sched),
    }
    label_bits: list[str] = []

    if cadence_text:
        spec = parse_cadence(cadence_text)
        if not spec.resolved:
            return _tool_result("update_schedule", success=False, output=None, error=spec.question)
        # A phrase with no zone must not move the pipeline onto UTC.
        # "every 15 minutes" on an America/New_York schedule did that
        # (QA TC50 / RT5-09). Name a zone to change it.
        zone_after = current_tz if spec.timezone_assumed else spec.timezone
        from services.schedule_store import canonicalize_cadence

        # Compare the stored form: a cron is stored as interval "cron", so the
        # spoken spec's preset beside the same cron is the same cadence.
        same_clock = (*canonicalize_cadence(spec.interval, spec.cron), zone_after) == (
            *canonicalize_cadence(current_interval, current_cron),
            current_tz,
        )
        if not same_clock:
            # cron is always present, including "" — an hourly spec must clear
            # a previous "0 2 * * *" rather than leave it beside interval=hourly.
            payload["interval"] = spec.interval
            payload["cron"] = spec.cron
            payload["timezone"] = zone_after
            preview["interval_after"] = spec.interval
            preview["cron_after"] = spec.cron
            preview["timezone_after"] = zone_after
            preview["cadence"] = spec.description
            if spec.timezone_assumed:
                preview["timezone_note"] = (
                    f"No timezone was named, so {current_tz} stays. "
                    "Say e.g. “in Asia/Kolkata” to change it."
                )
            label_bits.append(spec.description)

    if renamed and renamed != current_name:
        payload["name"] = renamed
        preview["name_after"] = renamed
        label_bits.append(f"rename to “{renamed}”")

    if "interval" not in payload and "name" not in payload:
        if cadence_text and renamed:
            detail = f"Pipeline “{current_name}” already has that cadence and that name."
        elif cadence_text:
            detail = f"Pipeline “{current_name}” is already on that cadence."
        else:
            detail = f"Pipeline “{current_name}” already has that name."
        return _tool_result("update_schedule", success=False, output=None, error=detail)

    label = f"Update pipeline “{current_name}”"
    if label_bits:
        label = f"{label} — {', '.join(label_bits)}"
    return _stage(
        "update_schedule",
        payload=payload,
        preview=preview,
        label=label,
        destructive=False,
    )


# ----------------------------------------------------------------------------
# Deterministic planner: verb + object grammar, not a phrase table.
# ----------------------------------------------------------------------------

_JOB_NOUN = r"(?:job|transfer|run|migration|sync|load)"
_CONN_NOUN = r"(?:connector|connection|source|destination|database\s+connection)"
_SCHED_NOUN = r"(?:schedule|pipeline|cron\s+job|cron)"

_CANCEL = r"(?:cancel|stop|abort|kill|halt|terminate)"
_RETRY = r"(?:retry|re-?run|rerun|run\s+again|restart\s+from\s+(?:zero|scratch|the\s+beginning))"
_RESUME_JOB = r"(?:resume|continue|pick\s+up|restart)"
_REPLAY = r"(?:replay|re-?write|re-?send|re-?submit|re-?process|push)"
_TEST = r"(?:test|probe|ping|check\s+(?:the\s+)?connection\s+(?:to|of|for)|verify\s+(?:the\s+)?connection\s+(?:to|of|for)|is\s+.+\s+reachable)"
_DELETE = r"(?:delete|remove|drop|destroy|get\s+rid\s+of|erase)"
_PAUSE = r"(?:pause|disable|suspend|turn\s+off|switch\s+off|stop|halt)"
_ENABLE = r"(?:resume|enable|unpause|re-?enable|turn\s+on|switch\s+on|reactivate)"

_ART = r"(?:the\s+|my\s+|this\s+|that\s+|our\s+)?"
_SELECTOR = r"(?P<sel>last|latest|recent|most\s+recent|newest|running|failed|paused|cancelled|quarantined?)"

_HOWTO = re.compile(
    r"^\s*(?:how\s+(?:do|can|would|should)\s+(?:i|we|you)|how\s+to|what\s+(?:is|does|happens)|can\s+(?:i|you|we)|is\s+it\s+possible|"
    r"should\s+i|when\s+(?:should|do)|why)\b",
    re.I,
)
_BULK = re.compile(
    r"\b(?:all|every|each|any|everything)\s+(?:of\s+)?(?:my\s+|the\s+|our\s+)?(?:single\s+)?(?:\w+\s+)?"
    r"(?:connectors?|connections?|schedules?|pipelines?|jobs?|transfers?)\b"
    r"|\b(?:connectors|connections|schedules|pipelines|jobs|transfers)\b",
    re.I,
)


def _named(text: str, m: "re.Match[str]") -> str:
    """The object phrase with the operator's own casing (connector names are case-sensitive labels)."""
    return _strip_object(text[m.start("name"):m.end("name")])


def _strip_object(raw: str) -> str:
    s = re.sub(r"^(?:to|for|of|called|named)\s+", "", raw.strip(), flags=re.I)
    s = re.sub(r"^(?:the|my|this|that|our|a|an)\s+", "", s, flags=re.I)
    s = re.sub(r"^(?:paused|disabled|enabled|running|failed|broken|old|existing)\s*", "", s, flags=re.I)
    if s.lower() in {"the", "my", "this", "that", "our", "a", "an", "it", ""}:
        return ""
    s = re.sub(r"\s+(?:connector|connection|schedule|pipeline|job|transfer|please|now|right\s+now|immediately|for\s+me)\s*$", "", s, flags=re.I)
    s = re.sub(r"\s+(?:connector|connection|schedule|pipeline)\s*$", "", s, flags=re.I)
    return s.strip(" .,!?\"'“”")


def _verb_object(lower: str, verb: str, noun: str) -> "re.Match[str] | None":
    """``<verb> [the] <noun> [called] <name>`` first, then ``<verb> [the] <name> <noun>``.

    Noun-first is tried first so "delete pipeline Nightly Orders" names the
    pipeline, not the word "pipeline".
    """
    return re.search(
        rf"\b{verb}\s+{_ART}{noun}\s+(?:called\s+|named\s+|for\s+)?(?P<name>.+?)\s*[.!?]*\s*$", lower
    ) or re.search(rf"\b{verb}\s+{_ART}(?P<name>.+?)\s+{noun}\b", lower) or re.search(
        rf"\b{verb}\s+{_ART}{noun}\s*[.!?]*\s*$(?P<name>)", lower
    )


def plan_lifecycle_operation(message: str) -> list[tuple[str, dict[str, Any]]] | None:
    """Return a tool plan for a lifecycle operation, or ``None`` when the turn is
    not one (a how-to question, a bulk ask, or something else entirely)."""
    text = (message or "").strip()
    lower = text.lower()
    if not lower or _HOWTO.match(lower):
        return None
    if _BULK.search(lower):
        return None

    # --- jobs -----------------------------------------------------------
    jid_m = _JOB_ID.search(text)
    jid = (jid_m.group(1) or jid_m.group(2) or "") if jid_m else ""

    def _job_plan(tool: str, verb: str) -> list[tuple[str, dict[str, Any]]] | None:
        m = re.search(rf"\b{verb}\s+{_ART}(?:{_SELECTOR}\s+)?{_JOB_NOUN}s?\b", lower) or re.search(
            rf"\b{verb}\s+{_ART}{_JOB_NOUN}\b", lower
        )
        if not m and not (jid and re.search(rf"\b{verb}\b", lower)):
            return None
        sel = (m.group("sel") if m and "sel" in m.groupdict() and m.group("sel") else "")
        if not sel:
            tail = re.search(rf"{_JOB_NOUN}\s+(?:that|which|is)?\s*(failed|running|paused|cancelled|quarantined?)\b", lower)
            sel = tail.group(1) if tail else ""
        args: dict[str, Any] = {}
        if jid:
            args["job_id"] = jid
        elif sel:
            args["selector"] = sel
        else:
            args["selector"] = "last"
        return [(tool, args)]

    if re.search(rf"\b{_REPLAY}\b.{{0,40}}\bquarantin", lower) or re.search(rf"\bquarantin\w*\b.{{0,30}}\b{_REPLAY}\b", lower):
        args = {"job_id": jid} if jid else {"selector": "quarantine"}
        sel_m = re.search(rf"\b{_SELECTOR}\b", lower)
        if not jid and sel_m:
            args = {"selector": sel_m.group("sel")}
        return [("replay_quarantine", args)]
    for tool, verb in (("cancel_job", _CANCEL), ("retry_job", _RETRY), ("resume_job", _RESUME_JOB)):
        # "resume the nightly pipeline" is a schedule verb, handled below.
        if tool == "resume_job" and re.search(rf"\b{_SCHED_NOUN}\b", lower):
            continue
        if tool == "cancel_job" and re.search(rf"\b{_SCHED_NOUN}\b", lower) and not re.search(rf"\b{_JOB_NOUN}\b", lower):
            continue
        plan = _job_plan(tool, verb)
        if plan:
            return plan

    # --- connectors -----------------------------------------------------
    m = _verb_object(lower, _TEST, _CONN_NOUN) or re.search(
        rf"\bis\s+{_ART}(?P<name>.+?)\s+(?:{_CONN_NOUN}\s+)?(?:reachable|online|up|healthy|connected)\??\s*$", lower
    )
    if m:
        return [("test_connector", {"name": _named(text, m)})]
    m = _verb_object(lower, _DELETE, _CONN_NOUN)
    if m:
        name = _named(text, m)
        return [("delete_connector", {"name": name} if name else {})]

    # --- schedules ------------------------------------------------------
    # Cadence and rename are a patch of the existing pipeline. They are
    # matched before pause/delete so "change the cadence of pipeline X" is
    # not read as a new schedule or as a delete.
    rename = re.search(
        rf"\brename\s+{_ART}{_SCHED_NOUN}\s+(?P<name>.+?)\s+to\s+(?P<new>.+?)\s*$",
        lower,
    )
    if rename:
        new_label = text[rename.start("new"):rename.end("new")].strip(" .,!?\"'“”")
        args: dict[str, Any] = {"new_name": new_label}
        named = _named(text, rename)
        if named:
            args["name"] = named
        return [("update_schedule", args)]
    cadence_change = re.search(
        rf"\b(?:change|update|reschedule)\s+(?:the\s+)?cadence\s+of\s+{_ART}{_SCHED_NOUN}\s+"
        rf"(?P<name>.+?)\s+to\s+(?P<cadence>.+?)\s*$",
        lower,
    ) or re.search(
        rf"\breschedule\s+{_ART}{_SCHED_NOUN}\s+(?P<name>.+?)\s+to\s+(?P<cadence>.+?)\s*$",
        lower,
    )
    if cadence_change:
        cadence_label = text[cadence_change.start("cadence"):cadence_change.end("cadence")].strip(
            " .,!?\"'“”"
        )
        args = {"cadence": cadence_label}
        named = _named(text, cadence_change)
        if named:
            args["name"] = named
        return [("update_schedule", args)]

    for tool, verb, enabled in (
        ("set_schedule_enabled", _PAUSE, False),
        ("set_schedule_enabled", _ENABLE, True),
        ("delete_schedule", _DELETE, None),
    ):
        m = _verb_object(lower, verb, _SCHED_NOUN)
        if not m:
            continue
        name = _named(text, m)
        args = {"name": name} if name else {}
        if enabled is not None:
            args["enabled"] = enabled
        return [(tool, args)]
    return None


def stage_clear_cursor_resnapshot(cursor_key: str, reason: str = "") -> ToolResult:
    """Stage the watermark clear; Confirm runs it."""
    key = str(cursor_key or "").strip()
    if not key:
        return _tool_result(
            "clear_cursor_resnapshot",
            success=False,
            output=None,
            error="cursor_key is required — copy it from the refusal message.",
        )
    return _stage(
        "clear_cursor_resnapshot",
        payload={"cursor_key": key, "reason": str(reason or "")},
        preview={
            "cursor_key": key,
            "effect": (
                "The next incremental/CDC run re-snapshots instead of "
                "resuming from this watermark."
            ),
        },
        label=f"Clear cursor {key} and re-snapshot",
        destructive=False,
    )


def stage_rebaseline_transfer(
    connector_id: str = "",
    name: str = "",
    table: str = "",
    reason: str = "",
) -> ToolResult:
    """Stage the continuity rebaseline; Confirm runs it."""
    if not str(reason or "").strip():
        return _tool_result(
            "rebaseline_transfer",
            success=False,
            output=None,
            error="A reason is required to accept the current destination.",
        )
    if not (connector_id or name):
        return _tool_result(
            "rebaseline_transfer",
            success=False,
            output=None,
            error="Name the destination connector (id or name).",
        )
    # Id, saved name and display name are one exact resolver in the caller's
    # workspace. Confirm then carries the connector id, so "Analytics
    # Postgres" stages instead of missing at Confirm (D204).
    conn, err = _connector("rebaseline_transfer", connector_id, name)
    if err:
        return err
    assert conn is not None
    resolved_id = str(_resolved_connector_id(conn) or "").strip()
    if not resolved_id:
        return _unresolved_id_error("rebaseline_transfer", conn)
    resolved_name = str(conn.get("name") or name or resolved_id).strip()
    shown = str(conn.get("display_name") or resolved_name).strip()
    return _stage(
        "rebaseline_transfer",
        payload={
            "connector_id": resolved_id,
            "name": resolved_name,
            "table": str(table or "").strip(),
            "reason": str(reason or "").strip(),
        },
        preview={
            # The connector Confirm acts on (its id rides the payload), not
            # the words the request used.
            "connector": shown,
            "table": table or "(saved target)",
            "effect": (
                "The current destination contents become the append "
                "continuity baseline — audited, no destination data touched."
            ),
        },
        label=(
            f"Rebaseline continuity for {shown}"
            + (f".{table}" if table else "")
        ),
        destructive=False,
    )


def _pg_capture_source(tool: str, connector_id: str, name: str):
    """The saved PostgreSQL source's full config, or a ToolResult refusal."""
    conn, err = _connector(tool, connector_id, name)
    if err:
        return None, None, err
    assert conn is not None
    brief = _connector_brief(conn)
    if not brief["connector_id"]:
        return None, None, _unresolved_id_error(tool, conn)
    from services.connector_store import get_connector

    saved = get_connector(brief["connector_id"], conn.get("workspace_id") or None)
    if saved is None or (saved.type or "").lower() not in {"postgresql", "postgres"}:
        return None, None, _tool_result(
            tool, success=False, output=None,
            error="Only a saved PostgreSQL source keeps CDC replication slots.",
        )
    return brief, saved, None


def list_cdc_captures(connector_id: str = "", name: str = "") -> ToolResult:
    """C11 ops listing: the same inventory as GET /api/v1/ops/cdc-captures."""
    brief, saved, err = _pg_capture_source("list_cdc_captures", connector_id, name)
    if err:
        return err
    from services.cdc_capture_inventory import inventory_pg_captures

    try:
        inv = inventory_pg_captures(
            saved.to_dict(), connector_id=brief["connector_id"],
            workspace_id=str(saved.workspace_id or ""),
        )
    except Exception as exc:  # noqa: BLE001 - name the source failure
        return _tool_result(
            "list_cdc_captures", success=False, output=None,
            error=f"Could not read the source's replication slots: {exc}",
        )
    return _tool_result("list_cdc_captures", success=True, output={**brief, **inv})


def list_cdc_mapping_reviews(
    connector_id: str = "", name: str = "", table: str = "", status: str = "open"
) -> ToolResult:
    """The reviews GET /api/v1/cdc/mapping-reviews lists, by saved source (D346)."""
    tool = "list_cdc_mapping_reviews"
    conn, err = _connector(tool, connector_id, name)
    if err:
        return err
    assert conn is not None
    brief = _connector_brief(conn)
    if not brief["connector_id"]:
        return _unresolved_id_error(tool, conn)
    wanted = str(status or "open").strip().lower() or "open"
    if wanted not in {"open", "acknowledged", "all"}:
        return _tool_result(tool, success=False, output=None,
                            error="status must be open, acknowledged or all.")
    from services.cdc_mapping_review import (
        acknowledge_remedy,
        list_reviews,
        review_matches_table,
        review_source_keys,
    )

    cfg = dict(conn)
    reviews: dict[str, dict[str, Any]] = {}
    for key in review_source_keys(cfg, brief["connector_id"]):
        for row in list_reviews(source_key=key, status=wanted, limit=200):
            if table and not review_matches_table(
                str(row.get("table") or ""), table, str(cfg.get("schema") or "")
            ):
                continue
            reviews.setdefault(str(row.get("id") or ""), row)
    rows = list(reviews.values())
    out: dict[str, Any] = {**brief, "reviews": rows, "count": len(rows)}
    open_ids = [str(r.get("id") or "") for r in rows if r.get("status") == "open"]
    if open_ids:
        out["next"] = (
            "Check the mapping for each table, then acknowledge its review: "
            + acknowledge_remedy(open_ids[0])
        )
    return _tool_result(tool, success=True, output=out)


def stage_acknowledge_cdc_mapping_review(review_id: str = "", reason: str = "") -> ToolResult:
    """Stage the acknowledge; Confirm runs the REST route that owns it."""
    tool = "acknowledge_cdc_mapping_review"
    rid = str(review_id or "").strip()
    if not rid:
        return _tool_result(tool, success=False, output=None, error=(
            "review_id is required — copy it from the refusal or from list_cdc_mapping_reviews."
        ))
    from services.cdc_mapping_review import list_reviews

    review = next(
        (r for r in list_reviews(status="open", limit=10_000) if r.get("id") == rid), None
    )
    if review is None:
        return _tool_result(tool, success=False, output=None, error=(
            f"No open CDC mapping review “{rid}” in this workspace. "
            "List them with list_cdc_mapping_reviews."
        ))
    table = str(review.get("table") or "")
    return _stage(
        tool,
        payload={"review_id": rid, "reason": str(reason or "")},
        preview={
            "review_id": rid,
            "table": table,
            "source_key": review.get("source_key"),
            "columns": list(review.get("column_names") or []),
            "flagged_at": review.get("created_at"),
            "effect": (
                f"Schedules that read {table} on this source may run again. "
                "Acknowledging does not remap columns; CDC stays at-least-once."
            ),
        },
        label=f"Acknowledge CDC mapping review on {table}",
        destructive=False,
    )


def stage_cleanup_cdc_captures(
    connector_id: str = "",
    name: str = "",
    slot_names: list[str] | None = None,
    include_unregistered: bool = False,
    reason: str = "",
) -> ToolResult:
    """Stage the slot drop; the preview is a dry run on the source's current state."""
    brief, saved, err = _pg_capture_source("cleanup_cdc_captures", connector_id, name)
    if err:
        return err
    from services.cdc_capture_inventory import cleanup_pg_captures

    try:
        plan = cleanup_pg_captures(
            saved.to_dict(), connector_id=brief["connector_id"],
            workspace_id=str(saved.workspace_id or ""),
            slot_names=list(slot_names or []), include_unregistered=bool(include_unregistered),
            dry_run=True,
        )
    except Exception as exc:  # noqa: BLE001 - name the source failure
        return _tool_result(
            "cleanup_cdc_captures", success=False, output=None,
            error=f"Could not read the source's replication slots: {exc}",
        )
    would = [r for r in plan["results"] if r.get("action") == "would_drop"]
    if not would:
        return _tool_result(
            "cleanup_cdc_captures", success=True,
            output={**brief, **plan, "note": "Nothing on this source is safe to drop."},
        )
    return _stage(
        "cleanup_cdc_captures",
        payload={
            "connector_id": brief["connector_id"],
            "slot_names": [r["slot_name"] for r in would if r.get("slot_name")],
            "publication_names": [
                r["publication_name"] for r in would
                if not r.get("slot_name") and r.get("publication_name")
            ],
            "include_unregistered": bool(include_unregistered),
            "reason": str(reason or ""),
        },
        preview={**brief, "would_drop": would, "skipped": [
            r for r in plan["results"] if r.get("action") != "would_drop"
        ]},
        label=f"Drop {len(would)} orphaned CDC capture(s) on “{brief['name']}”",
        destructive=True,
    )
