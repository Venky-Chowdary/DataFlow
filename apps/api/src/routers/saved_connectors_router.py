"""Saved connector profiles — file-backed CRUD used by preflight and Transfer Studio.

All endpoints accept an optional ``X-Workspace-Id`` header.  When provided, the
requesting user or API key must be a member of that workspace (owner, editor, or
viewer for read; owner or editor for write).  Connectors created with a
workspace id are only visible inside that workspace (plus the global workspace
id ``""`` for shared templates).
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Header, HTTPException, Query, Request
from pydantic import BaseModel, ConfigDict, Field, model_validator

from services.rbac import require_admin_connector_access

_api_root = Path(__file__).resolve().parents[2]
if str(_api_root) not in sys.path:
    sys.path.insert(0, str(_api_root))

from services.connector_store import (
    connector_ui_status,
    create_connector,
    delete_connector,
    get_connector,
    attempt_stamp,
    list_connectors,
    mark_tested,
    mark_tested_if_newer,
    mask_connector,
    update_connector,
)
from services.workspace_access import resolve_write_workspace, tenant_scope
from services.connector_telemetry import connector_operation, driver_family

router = APIRouter(prefix="/connectors/saved", tags=["Saved Connectors"])


class ConnectorSaveDTO(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    name: str
    type: str
    role: str = "both"
    host: str = ""
    port: int = 5432
    database: str = ""
    username: str = ""
    password: str = ""
    db_schema: str = Field(default="public", alias="schema")
    connection_string: str = ""
    ssl: bool = False
    #: Explicit TLS mode: "require" | "prefer" | "disable" (MySQL family only).
    #: None leaves the boolean ``ssl`` in charge (true = require, false = prefer).
    ssl_mode: Literal["", "prefer", "require", "disable"] | None = None
    warehouse: str = ""
    auth_mode: str = ""
    auth_role: str = ""
    api_key: str = ""
    service_account: str = ""
    private_key: str = ""
    endpoint_url: str = ""
    path_style: bool = False
    auth_source: str = ""
    # SFTP trust. The probe tells the operator to save a host-key pin, and the
    # store already lifts these into ``extra``. They have to be on the DTO or
    # Pydantic drops them before create/update.
    host_key: str = ""
    known_hosts: str = ""
    host_key_policy: str = ""
    # SQL Server (generic_sql/ODBC): operator-declared skip of chain
    # verification for self-signed / private-CA servers. None = unchanged.
    trust_server_certificate: bool | None = None
    # Kafka source consumer group (D84). Empty = a group per route.
    group_id: str = ""
    # Connector-specific fields outside the canonical set — SaaS/SDK drivers
    # (site, email, api_token, dc, board_id, …). The store persists them under
    # ``extra`` and the transfer engine merges them into the driver config.
    extra: dict[str, Any] = Field(default_factory=dict)
    # Optional: persist an in-form Test result so the list matches on first save.
    last_test_ok: bool | None = None

    @model_validator(mode="after")
    def _request_bounds(self) -> "ConnectorSaveDTO":
        from services.connector_request_limits import connector_request_errors

        err = connector_request_errors(
            name=self.name,
            db_type=self.type,
            host=self.host,
            port=self.port,
            database=self.database,
            username=self.username,
            schema=self.db_schema,
            connection_string=self.connection_string,
            require_name=True,
        )
        if err:
            raise ValueError(err)
        from services.dest_writer_options import validate_dest_writer_options

        # A saved destination's writer options (formula_protection, tsv_null).
        validate_dest_writer_options({"format": self.type, "extra": self.extra})
        return self


class ConnectorPatchDTO(BaseModel):
    """Partial edit: every field optional; an absent or null field is unchanged.

    PUT replaces the whole connector, so a client sending one field reset every
    other one to its default. PATCH merges over the stored row (QA round 11,
    P4); the merged connector passes the same request bounds as a save.
    """

    model_config = ConfigDict(populate_by_name=True, extra="forbid")

    name: str | None = None
    type: str | None = None
    role: str | None = None
    host: str | None = None
    port: int | None = None
    database: str | None = None
    username: str | None = None
    password: str | None = None
    db_schema: str | None = Field(default=None, alias="schema")
    connection_string: str | None = None
    ssl: bool | None = None
    # The saved TLS choice, patchable on its own (checked against the saved
    # extra / DSN in update_connector: a "disable" next to a CA is a 422).
    ssl_mode: Literal["", "prefer", "require", "disable"] | None = None
    warehouse: str | None = None
    auth_mode: str | None = None
    auth_role: str | None = None
    api_key: str | None = None
    service_account: str | None = None
    private_key: str | None = None
    endpoint_url: str | None = None
    path_style: bool | None = None
    auth_source: str | None = None
    host_key: str | None = None
    known_hosts: str | None = None
    host_key_policy: str | None = None
    trust_server_certificate: bool | None = None
    group_id: str | None = None
    # Connector-specific fields (SaaS/SDK extras) — replaces the stored set.
    extra: dict[str, Any] | None = None

    @model_validator(mode="after")
    def _dest_writer_options(self) -> "ConnectorPatchDTO":
        from services.dest_writer_options import validate_dest_writer_options

        validate_dest_writer_options(self.extra)
        return self


def _actor_email(request: Request) -> str:
    return getattr(request.state, "user_email", None) or "anonymous"


def _writable_connector_or_404(request: Request, conn: Any) -> Any:
    """404 an invisible connector, 403 one the actor may only read."""
    if not conn or not _can_access_connector(request, conn, write=True):
        raise HTTPException(status_code=404, detail="Connector not found")
    if not tenant_scope(request).can_write(conn.workspace_id):
        raise HTTPException(status_code=403, detail="Write access to workspace denied")
    return conn


def _resolve_workspace(
    request: Request,
    x_workspace_id: str = Header(default="", alias="X-Workspace-Id"),
) -> str:
    """The header scope after the tenant resolver authorized it ("" = none).

    Platform admins may name any workspace; anyone else gets a 403 for a
    workspace they are not a member of. Which rows the caller then sees is
    ``_can_access_connector``'s job.
    """
    return tenant_scope(request, x_workspace_id).header_workspace_id


def _to_ui(c) -> dict[str, Any]:
    d = mask_connector(c)
    d["id"] = d["id"]
    d["status"] = connector_ui_status(c)
    return d


_Secret_fields = ("password", "api_key", "service_account", "private_key")


def _is_masked_value(value: Any) -> bool:
    """Detect values that the UI sends back as placeholders for unchanged secrets."""
    if value is None:
        return True
    if isinstance(value, str):
        v = value.strip()
        if not v or v == "****":
            return True
        if "****" in v or "<redacted>" in v.lower():
            return True
    return False


def _preserve_masked_secrets(data: dict[str, Any], existing: Any) -> dict[str, Any]:
    """Copy saved secrets back into an update payload that only carried placeholders.

    This is the server-side backstop for the common UI pattern: the connector list
    is masked, the form is re-submitted with the masked values, and without this
    guard the saved connection string / password / API key would be overwritten by
    ``****`` and destination introspection would fail with authentication errors.
    """
    out = dict(data)
    for field in _Secret_fields:
        if _is_masked_value(out.get(field)) and getattr(existing, field, None) is not None:
            out[field] = getattr(existing, field)
    if _is_masked_value(out.get("connection_string")) and getattr(existing, "connection_string", None):
        out["connection_string"] = existing.connection_string
    # Masked secrets inside ``extra`` (SaaS api_token, secret_key, …) are
    # placeholders too — restore the stored value or the re-save overwrites
    # the real credential with ``****``.
    extra = out.get("extra")
    existing_extra = getattr(existing, "extra", None) or {}
    if isinstance(extra, dict) and isinstance(existing_extra, dict):
        out_extra = dict(extra)
        for key, item in out_extra.items():
            if _is_masked_value(item) and existing_extra.get(key):
                out_extra[key] = existing_extra[key]
        out["extra"] = out_extra
    return out


def _can_access_connector(request: Request, conn: Any, *, write: bool = False) -> bool:
    """True if the actor may see this connector (with ``write``: may change it).

    Workspace visibility is the request's tenant scope (D154): members of the
    connector's workspace, platform admins, and — only while isolation is not
    enforced — anyone for an unscoped legacy connector. A per-resource ACL can
    restrict further; changing the connector needs an editor grant there.
    """
    actor = _actor_email(request)
    scope = tenant_scope(request)
    if not scope.allows(conn.workspace_id):
        return False
    # The RBAC permission comes from the actor's role, not from this
    # connector's workspace: a viewer there must not change what lives in it.
    if write and not scope.can_write(conn.workspace_id):
        return False
    try:
        from services.resource_acl import acl_exempt, assert_resource_acl

        assert_resource_acl(
            tenant_id=conn.workspace_id or "",
            resource_type="connector",
            resource_id=str(getattr(conn, "id", "") or ""),
            principal=actor,
            min_role="editor" if write else "viewer",
            is_admin=acl_exempt(scope, conn.workspace_id or ""),
        )
    except PermissionError:
        return False
    except Exception:
        # Fail closed: ACL infrastructure errors must not open restricted resources.
        return False
    return True


@router.get("")
def get_saved_connectors(
    role: str | None = None,
    request: Request = None,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    _resolve_workspace(request, workspace_id)
    conns = list_connectors(role)
    return {
        "connectors": [_to_ui(c) for c in conns if _can_access_connector(request, c)]
    }


@router.get("/{connector_id}")
def get_saved_connector(
    connector_id: str,
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    workspace_id = _resolve_workspace(request, workspace_id)
    conn = get_connector(connector_id, workspace_id=workspace_id)
    if not conn or not _can_access_connector(request, conn):
        raise HTTPException(status_code=404, detail="Connector not found")
    return mask_connector(conn)


def _persist_form_test_status(connector_id: str, last_test_ok: bool | None) -> None:
    """Apply in-form Test result without re-probing credentials."""
    if last_test_ok is True:
        mark_tested(connector_id, True)
    elif last_test_ok is False:
        mark_tested(connector_id, False)


def _refuse_unsafe_egress(data: dict[str, Any], existing: Any = None) -> None:
    """The egress part of the shared save check, as a 400 (kept for its callers)."""
    from services.connector_save_policy import as_http, egress_refusal

    refused = egress_refusal(data, existing)
    if refused is not None:
        raise as_http(refused)


def _refuse_unsavable(data: dict[str, Any], existing: Any = None) -> None:
    """The one save check every create and update path runs (U1): 400 egress, 422 store/SQLite."""
    from services.connector_save_policy import as_http, connector_save_refusal

    refused = connector_save_refusal(data, existing)
    if refused is not None:
        raise as_http(refused)


@router.post("")
def save_connector(
    body: ConnectorSaveDTO,
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    workspace_id = resolve_write_workspace(request, workspace_id)
    require_admin_connector_access(request, body.type)
    data = body.model_dump(by_alias=True)
    form_test = data.pop("last_test_ok", None)
    data["workspace_id"] = workspace_id
    # If the form re-submits a masked copy of an existing connector, preserve secrets
    # before create_connector deletes the old record and re-creates it.
    existing = None
    for c in list_connectors(role=data.get("role"), workspace_id=workspace_id):
        if c.name == data.get("name") and c.type == data.get("type"):
            existing = c
            break
    if existing is not None:
        data = _preserve_masked_secrets(data, existing)
    _refuse_unsavable(data, existing)
    if existing is None:
        from src.transfer.connector_capabilities import planned_driver_message

        # D345: a new connector of a Planned type whose driver is not installed
        # could never connect; refuse it instead of saving a dead connector.
        if not_installed := planned_driver_message(str(data.get("type") or "")):
            raise HTTPException(status_code=422, detail=f"{not_installed} Nothing was saved.")
    conn = create_connector(data)
    _persist_form_test_status(conn.id, form_test)
    refreshed = get_connector(conn.id, workspace_id=workspace_id) or conn
    return _to_ui(refreshed)


@router.put("/{connector_id}")
def update_saved_connector(
    connector_id: str,
    body: ConnectorSaveDTO,
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    workspace_id = _resolve_workspace(request, workspace_id)
    data = body.model_dump(by_alias=True)
    form_test = data.pop("last_test_ok", None)
    existing = get_connector(connector_id, workspace_id=workspace_id)
    _writable_connector_or_404(request, existing)
    require_admin_connector_access(request, body.type, existing.type)
    data = _preserve_masked_secrets(data, existing)
    data["workspace_id"] = existing.workspace_id or workspace_id
    _refuse_unsavable(data, existing)
    updated = update_connector(connector_id, data, workspace_id=workspace_id)
    if not updated:
        raise HTTPException(status_code=404, detail="Connector not found")
    _persist_form_test_status(connector_id, form_test)
    refreshed = get_connector(connector_id, workspace_id=workspace_id) or updated
    return _to_ui(refreshed)


@router.patch("/{connector_id}")
def patch_saved_connector(
    connector_id: str,
    body: ConnectorPatchDTO,
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    """Change only the fields named; RBAC, secrets and egress exactly as PUT."""
    workspace_id = _resolve_workspace(request, workspace_id)
    existing = get_connector(connector_id, workspace_id=workspace_id)
    _writable_connector_or_404(request, existing)
    patch = {
        k: v for k, v in body.model_dump(by_alias=True, exclude_unset=True).items() if v is not None
    }
    # A masked / empty secret is "unchanged" — never written over the saved one.
    for field in (*_Secret_fields, "connection_string"):
        if field in patch and _is_masked_value(patch[field]):
            patch.pop(field)
    stored = existing.to_dict()
    merged = {**stored, **patch}
    from services.connector_request_limits import connector_request_errors

    err = connector_request_errors(
        name=str(merged.get("name") or ""),
        db_type=str(merged.get("type") or ""),
        host=str(merged.get("host") or ""),
        port=merged.get("port"),
        database=str(merged.get("database") or ""),
        username=str(merged.get("username") or ""),
        schema=str(merged.get("schema") or ""),
        connection_string=str(merged.get("connection_string") or ""),
        require_name=True,
    )
    if err:
        raise HTTPException(status_code=422, detail=err)
    require_admin_connector_access(request, merged.get("type"), existing.type)
    if not patch:
        return _to_ui(existing)
    _refuse_unsavable(merged, existing)
    patch["workspace_id"] = existing.workspace_id or workspace_id
    updated = update_connector(connector_id, patch, workspace_id=workspace_id)
    if not updated:
        raise HTTPException(status_code=404, detail="Connector not found")
    refreshed = get_connector(connector_id, workspace_id=workspace_id) or updated
    return _to_ui(refreshed)


@router.delete("/{connector_id}")
def remove_saved_connector(
    connector_id: str,
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
    bound_schedules: Annotated[str, Query(max_length=32)] = "",
    acknowledge_schedules: Annotated[str, Query(max_length=8000)] = "",
    repoint_to: Annotated[str, Query(max_length=128)] = "",
):
    """Delete a saved connector (D432: one rule for REST, Studio and MCP).

    A connector that schedules use is refused 409 ``connector_in_use`` naming
    them and the options, unless ``bound_schedules`` (pause | repoint |
    delete_schedules) is sent with ``acknowledge_schedules`` = the ids of
    exactly the schedules bound now (comma-separated) and, to re-point,
    ``repoint_to``. A failed connector delete leaves the schedules as they
    were; what happened is audited.
    """
    from services.connector_delete_guard import delete_via_route

    workspace_id = _resolve_workspace(request, workspace_id)
    conn = get_connector(connector_id, workspace_id=workspace_id)
    _writable_connector_or_404(request, conn)
    return delete_via_route(
        request, conn,
        workspace_id=str(conn.workspace_id or workspace_id or ""),
        bound_schedules=bound_schedules,
        acknowledge_schedules=acknowledge_schedules,
        repoint_to=repoint_to,
        delete=lambda: delete_connector(connector_id, workspace_id=workspace_id),
    )


class RotateSecretsBody(BaseModel):
    """Replace one or more connector secrets and invalidate pooled engines."""

    password: str | None = None
    api_key: str | None = None
    connection_string: str | None = None
    private_key: str | None = None
    service_account: str | None = None


@router.post("/{connector_id}/rotate-secrets")
def rotate_saved_connector_secrets(
    connector_id: str,
    body: RotateSecretsBody,
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    """Rotate connector credentials with audit + pool invalidation.

    Masked placeholders are rejected — callers must send the new secret value.
    Does not claim short-lived DB token issuance (separate enterprise feature).
    """
    from datetime import datetime, timezone

    from services.audit_log import actor_from_request, append_audit_event

    workspace_id = _resolve_workspace(request, workspace_id)
    existing = get_connector(connector_id, workspace_id=workspace_id)
    _writable_connector_or_404(request, existing)

    payload = body.model_dump(exclude_none=True)
    if not payload:
        raise HTTPException(status_code=400, detail="Provide at least one new secret field")
    for key, value in payload.items():
        if _is_masked_value(value):
            raise HTTPException(
                status_code=400,
                detail=f"{key} looks masked; send the new secret value, not ****",
            )

    # The new secret is checked as the connector it makes (a rotated
    # connection string is a new dial target): the shared save check (U1).
    _refuse_unsavable({**existing.to_dict(), **payload}, existing)
    rotated_at = datetime.now(timezone.utc).isoformat()
    payload["credentials_rotated_at"] = rotated_at
    # Invalidate pooled engines keyed by the *pre-rotation* credentials first —
    # cache keys include password/connection_string, so post-update invalidate misses.
    pool_invalidated = False
    try:
        from services.engine_pool import invalidate

        pool_invalidated = bool(invalidate(existing.to_dict()))
    except Exception:
        pool_invalidated = False

    updated = update_connector(connector_id, payload, workspace_id=workspace_id)
    if not updated:
        raise HTTPException(status_code=404, detail="Connector not found")

    try:
        from services.engine_pool import invalidate

        pool_invalidated = bool(invalidate(updated.to_dict())) or pool_invalidated
    except Exception:
        pass

    try:
        append_audit_event(
            action="connector.rotate_secrets",
            resource=f"connector:{connector_id}",
            actor=actor_from_request(request),
            level="info",
            details={
                "fields": sorted(k for k in payload if k != "credentials_rotated_at"),
                "pool_invalidated": pool_invalidated,
                "rotation_timestamp": rotated_at,
            },
        )
    except Exception:
        pass

    ui = _to_ui(updated)
    ui["credentials_rotated_at"] = rotated_at
    ui["pool_invalidated"] = pool_invalidated
    ui["honesty"] = (
        "Secrets rotated and re-encrypted at rest. Pooled SQL engines for this "
        "config were invalidated when present. Not a short-lived token workflow."
    )
    return ui


class RegionVerificationBody(BaseModel):
    """The region a platform administrator vouches for; empty withdraws it."""

    region: str = Field(default="", max_length=64, pattern=r"^\s*[A-Za-z0-9][A-Za-z0-9-]*\s*$|^\s*$")


@router.post("/{connector_id}/region-verification")
def verify_saved_connector_region(
    connector_id: str,
    body: RegionVerificationBody,
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    """Platform administrators only: state where this connector's data lands.

    Data residency (``services.data_residency``) cannot read a region off an IP
    address, a custom domain or a bucket name, and a region a workspace editor
    types on the connector is not evidence. This is the operator's statement
    for such a connector. It is bound to the connector's current address and
    stops counting when that address changes (security review H1).
    """
    from services.audit_log import actor_from_request, append_audit_event
    from services.connector_store import set_region_verification
    from services.workspace_access import require_platform_admin

    scope = tenant_scope(request, workspace_id)
    require_platform_admin(
        request, scope, "connector.region.verify",
        "Only a platform administrator can verify a connector's region.",
    )
    actor = actor_from_request(request)
    region = body.region.strip().lower()
    try:
        updated = set_region_verification(
            connector_id, region, verified_by=actor, workspace_id=scope.header_workspace_id or None
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    if updated is None:
        raise HTTPException(status_code=404, detail="Connector not found")
    stamp = updated.region_verification or {}
    append_audit_event(
        action="connector.region_verified" if region else "connector.region_verification_withdrawn",
        resource=f"connector:{connector_id}",
        actor=actor,
        level="warning",
        details={
            "region": region, "workspace_id": updated.workspace_id, "connector_type": updated.type,
            # What the stamp is bound to (round 2, H4): its keyed hash and the
            # credential-free address it was verified for.
            "verified_address": stamp.get("address", ""), "resolved_address": stamp.get("resolved", {}),
        },
    )
    return _to_ui(updated)


class BoundaryDuplicatesAckBody(BaseModel):
    """Accept possible boundary duplicates for one table of this destination."""

    table: str = Field(min_length=1, max_length=512)
    schema_name: str = Field(default="", max_length=256, alias="schema")
    reason: str = Field(min_length=10, max_length=500)

    model_config = ConfigDict(populate_by_name=True)


def _boundary_ack_route(connector_id: str, request: Request, workspace_id: str) -> tuple[Any, str]:
    """The writable connector and the signed-in actor (401 when there is none)."""
    from services.audit_log import actor_from_request

    conn = _writable_connector_or_404(
        request, get_connector(connector_id, workspace_id=_resolve_workspace(request, workspace_id))
    )
    actor = actor_from_request(request)
    if actor in ("", "anonymous"):
        raise HTTPException(status_code=401, detail="Sign in to decide on boundary duplicates")
    return conn, actor


@router.post("/{connector_id}/boundary-duplicates-acknowledgement")
def acknowledge_boundary_duplicates(
    connector_id: str,
    body: BoundaryDuplicatesAckBody,
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    """Record that an incremental append into ``schema.table`` may append its watermark row again (D335).

    Only for a route whose boundary cannot be checked; ``job.manage`` (as for
    approving DDL), the actor from the session, an audit event. Runs into the
    table then complete with warnings and name the accepted duplicates.
    """
    from services.audit_log import append_audit_event
    from services.boundary_ack_store import record

    conn, actor = _boundary_ack_route(connector_id, request, workspace_id)
    schema = body.schema_name.strip() or str(getattr(conn, "schema", "") or "")
    ack = record(
        connector_id, schema, body.table, actor=actor, reason=body.reason.strip(),
        workspace_id=str(conn.workspace_id or ""),
    )
    append_audit_event(
        action="route.boundary_duplicates_accepted",
        resource=f"connector:{connector_id}",
        actor=actor,
        level="warning",
        workspace_id=str(conn.workspace_id or "") or None,
        details={"schema": schema, "table": body.table, "reason": body.reason.strip()},
    )
    return ack


@router.delete("/{connector_id}/boundary-duplicates-acknowledgement")
def revoke_boundary_duplicates(
    connector_id: str,
    table: str,
    request: Request,
    schema: str = "",
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    """Withdraw the acknowledgement: the route's boundary must be checkable again."""
    from services.audit_log import append_audit_event
    from services.boundary_ack_store import revoke

    conn, actor = _boundary_ack_route(connector_id, request, workspace_id)
    schema = schema.strip() or str(getattr(conn, "schema", "") or "")
    removed = revoke(connector_id, schema, table)
    append_audit_event(
        action="route.boundary_duplicates_acceptance_withdrawn",
        resource=f"connector:{connector_id}",
        actor=actor,
        level="warning",
        workspace_id=str(conn.workspace_id or "") or None,
        details={"schema": schema, "table": table, "removed": removed},
    )
    return {"connector_id": connector_id, "schema": schema, "table": table, "removed": removed}


@router.post("/{connector_id}/test")
async def test_saved_connector(
    connector_id: str,
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    """Probe a saved connector, on the connector lane under its own deadline.

    As a plain ``def`` route the probe held a token of the thread pool the
    middlewares and metadata routes share for as long as a silent host kept
    it, with no deadline (D321). The workspace and access checks (404/403)
    run first, off the loop: a caller who may not test the connector never
    takes a lane slot. At the deadline (``DATAFLOW_SAVED_TEST_DEADLINE_SECONDS``,
    50 s, under the web's 60 s) the answer is a failed test that names what
    was waiting, and the failure is recorded (``last_test_ok`` false), so a
    reload never shows a dead host green again (D321 round 3). A probe that
    was writing its result at the deadline is waited for, so the answer and
    the stored badge agree; a write still running after that wait is stamped
    with the attempt's start and never overwrites the deadline's later record
    (round 4). A full lane is a 503 with Retry-After.
    """
    from starlette.concurrency import run_in_threadpool

    from services.connector_lane import run_connector_route
    from src.ai.copilot.tool_deadline import saved_test_deadline_seconds

    workspace_id, conn = await run_in_threadpool(
        _authorized_test_target, connector_id, request, workspace_id
    )

    started = attempt_stamp()

    async def _timed_out(message: str) -> dict[str, Any]:
        # Off the loop: the store write may wait on MongoDB. Stamped now,
        # after the attempt began: the attempt's own late write never wins.
        stamp = attempt_stamp()
        await run_in_threadpool(lambda: mark_tested_if_newer(connector_id, False, tested_at=stamp))
        return {"success": False, "message": message, "last_test_ok": False, "auth_source": ""}

    return await run_connector_route(
        "test_saved_connector", lambda: _test_saved_connector(connector_id, conn, workspace_id, started),
        seconds=saved_test_deadline_seconds(), on_timeout=_timed_out, what="Testing this connector",
    )


def _authorized_test_target(connector_id: str, request: Request, workspace_id: str) -> tuple[str, Any]:
    """The connector this caller may test (404/403 otherwise): store reads, no dial."""
    workspace_id = _resolve_workspace(request, workspace_id)
    conn = get_connector(connector_id, workspace_id=workspace_id)
    if not conn or not _can_access_connector(request, conn):
        raise HTTPException(status_code=404, detail="Connector not found")
    require_admin_connector_access(request, conn.type)
    return workspace_id, conn


def _test_saved_connector(
    connector_id: str, conn: Any, workspace_id: str, started: str
) -> dict[str, Any]:
    """Probe and record. ``started`` stamps the result: a write that lands
    after the deadline's (later) failure record is refused by the store."""
    from services.connector_probe import probe_saved_connector
    from services.export_paths import connector_export_scope

    with connector_operation(
        "probe",
        driver_family=driver_family(conn.type or ""),
        surface="saved_test",
        connector_id=connector_id,
    ), connector_export_scope(getattr(conn, "workspace_id", "")):
        ok, message, cfg = probe_saved_connector(
            connector_id,
            workspace_id=workspace_id,
            surface="saved_test",
        )

    from src.ai.copilot.tool_deadline import committing

    with committing() as waited_for:
        if not waited_for:
            # The route already answered "failed" at the deadline and recorded
            # it: a late failure may be stored again, a late success never
            # turns the badge green behind that answer (D321 rounds 2 and 3).
            if not ok:
                mark_tested_if_newer(connector_id, False, tested_at=started)
            return {"success": ok, "message": message, "last_test_ok": ok, "auth_source": ""}
        # Persist any auto-resolved auth fields (e.g., MongoDB authSource) so the
        # saved connector works end-to-end without re-entering the connection string.
        if ok and cfg.get("auth_source") and cfg.get("auth_source") != (conn.auth_source or ""):
            update_connector(connector_id, {"auth_source": cfg.get("auth_source", "")}, workspace_id=workspace_id)
        # Compare-and-set: a write slower than the commit grace lands after
        # the route recorded the failure it answered, and must not win (r4).
        mark_tested_if_newer(connector_id, ok, tested_at=started)
    # Echo last_test_ok so the UI can patch the list immediately — never leave a
    # sticky "Test failed" badge after a green probe (Test-all vs individual drift).
    body: dict[str, Any] = {
        "success": ok,
        "message": message,
        "last_test_ok": ok,
        "auth_source": cfg.get("auth_source", ""),
    }
    if not ok:
        from services.safe_errors import failure_fields

        body.update(failure_fields(message, engine=str(conn.type or "")))
    return body
