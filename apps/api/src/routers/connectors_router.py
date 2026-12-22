"""
Datawrap — Connectors API Router
Manage connector configurations and data transfers
"""

import asyncio
import json
import logging
from datetime import date
from typing import Annotated, Any, Literal, Optional

from fastapi import (
    APIRouter,
    BackgroundTasks,
    File,
    Form,
    Header,
    HTTPException,
    Query,
    Request,
    UploadFile,
)
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, ConfigDict, Field, model_validator
from pymongo.errors import PyMongoError
from services.runtime_estimate import estimate_for_job_doc
from services.data_residency import ResidencyRefused, enforce_request_residency
from services.workspace_access import (
    assert_resource_workspace,
    resolve_write_workspace,
    tenant_scope,
)
from services.value_serializer import json_default
from services.upload_limits import PayloadTooLarge, read_upload
from services.connector_telemetry import connector_operation, driver_family
from services.rbac import require_admin_connector_access
from services import shutdown_signal
from services.threadpool_handler import off_event_loop

from ..services.file_parser import FileParser
from ..services.mongodb_service import get_mongodb_service
from ..transfer.connector_capabilities import resolve_driver_type
from ..transfer.connector_registry import run_probe

router = APIRouter(prefix="/connectors", tags=["Connectors"])
from services.ops_events import emit_event
from services.execution_engine_contract import job_contract_flags
from services.safe_errors import coded_http_exception, run_failure_http_exception, safe_http_exception

logger = logging.getLogger(__name__)


def _refresh_saved_connectors(xfer_req: Any) -> None:
    """Replay a stored request against the saved connectors' current settings (D172)."""
    from ..transfer.adapters import refresh_saved_connectors

    try:
        refresh_saved_connectors(xfer_req)
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


# The rerun/retry duplicate gate's contract flags live with the decision itself.
_job_contract_flags = job_contract_flags


def _actor_email(request: Request) -> str:
    return getattr(request.state, "user_email", None) or "anonymous"


# ═══════════════════════════════════════════════════════════════════════════════
# REQUEST/RESPONSE MODELS
# ═══════════════════════════════════════════════════════════════════════════════

class ConnectorConfig(BaseModel):
    """Connector configuration"""
    model_config = ConfigDict(populate_by_name=True)

    name: str = Field(..., description="Display name for this connector")
    type: str = Field(..., description="Connector type (mongodb, postgresql, mysql, etc.)")
    host: str = Field(..., description="Host address")
    port: int = Field(..., description="Port number")
    database: str = Field(default="", description="Database name")
    db_schema: Optional[str] = Field(default=None, alias="schema", description="Schema or dataset name")
    username: Optional[str] = Field(default=None, description="Username")
    password: Optional[str] = Field(default=None, description="Password")
    connection_string: Optional[str] = Field(default=None, description="Full connection string")
    warehouse: Optional[str] = Field(default=None, description="Snowflake warehouse")
    ssl: bool = Field(
        default=False,
        description=(
            "Require SSL/TLS. Off means TLS is not required: the MySQL driver still "
            "negotiates TLS whenever the server offers it (ssl-mode=DISABLED in the "
            "connection string asks for plaintext). The connection test states the "
            "session's actual encryption."
        ),
    )
    ssl_mode: Optional[Literal["", "prefer", "require", "disable"]] = Field(
        default=None,
        description=(
            "Explicit TLS mode: require (TLS or no connection), prefer (TLS when "
            "offered), disable (MySQL family only: plaintext where the server allows "
            "it). Unset keeps `ssl`: true = require, false = prefer."
        ),
    )
    auth_mode: Optional[str] = Field(default=None, description="Authentication mode")
    auth_role: Optional[str] = Field(default=None, description="Snowflake / database role")
    api_key: Optional[str] = Field(default=None, description="API key")
    service_account: Optional[str] = Field(default=None, description="Service account JSON")
    endpoint_url: Optional[str] = Field(default=None, description="Custom S3/S3-compatible endpoint URL")
    path_style: bool = Field(default=False, description="Force S3 path-style addressing")
    options: dict = Field(default_factory=dict, description="Additional options")
    auth_source: Optional[str] = None
    private_key: Optional[str] = Field(default=None, description="PEM private key (Snowflake key-pair / SFTP)")
    role: Optional[str] = Field(default="both", description="Connector role: source | destination | both")
    group_id: Optional[str] = Field(
        default=None,
        description="Kafka source consumer group (empty: a group per pipeline route)",
    )

    @model_validator(mode="after")
    def _request_bounds(self) -> "ConnectorConfig":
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
        return self


class ConnectorResponse(BaseModel):
    """Response for connector operations"""
    id: str
    name: str
    type: str
    host: str
    port: int
    database: str
    status: str
    created_at: str
    workspace_id: str = ""
    role: str = "both"


class TestConnectionRequest(BaseModel):
    """Request to test a connection"""
    model_config = ConfigDict(populate_by_name=True)

    type: str
    host: Optional[str] = ""
    port: Optional[int] = None
    database: str = ""
    db_schema: Optional[str] = Field(default=None, alias="schema")
    username: Optional[str] = None
    password: Optional[str] = None
    connection_string: Optional[str] = None
    warehouse: Optional[str] = ""
    ssl: Optional[bool] = False
    ssl_mode: Optional[Literal["", "prefer", "require", "disable"]] = None
    auth_mode: Optional[str] = ""
    auth_role: Optional[str] = ""
    api_key: Optional[str] = None
    service_account: Optional[str] = None
    endpoint_url: Optional[str] = None
    path_style: Optional[bool] = False
    auth_source: Optional[str] = None
    private_key: Optional[str] = None
    # SFTP host-key trust and SQL Server self-signed TLS — the saved connector
    # stores these under ``extra``; the in-form probe must see them too or the
    # Test button fails where a saved transfer would pass.
    host_key: Optional[str] = None
    known_hosts: Optional[str] = None
    host_key_policy: Optional[str] = None
    trust_server_certificate: Optional[bool] = None
    # Connector-specific fields the canonical payload cannot carry — SaaS/SDK
    # drivers (site, email, api_token, dc, board_id, …). Merged into the probe
    # cfg so Test sees exactly what a saved transfer would see.
    extra: Optional[dict] = None


class TransferRequest(BaseModel):
    """Request to transfer data"""
    source_connector_id: Optional[str] = None
    destination_connector_id: str
    destination_database: str
    destination_collection: str
    data: Optional[list[dict]] = None


# ═══════════════════════════════════════════════════════════════════════════════
# ENDPOINTS
# ═══════════════════════════════════════════════════════════════════════════════

def _refuse_unhonourable_ssl_mode(
    conn_type: str,
    ssl_mode: Optional[str],
    connection_string: Optional[str] = "",
    extra: Optional[dict] = None,
) -> None:
    """422 for a TLS mode the connector cannot honour: "disable" off MySQL, or
    "disable" against a connection string or form TLS options (``extra``:
    ssl_ca / ssl_cert / verify) that ask for REQUIRED / VERIFY_*."""
    from services.connector_store import validate_ssl_mode

    try:
        validate_ssl_mode(conn_type, {"ssl_mode": ssl_mode,
                                      "connection_string": connection_string or "",
                                      "extra": dict(extra or {})})
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


# Keys a probe takes from the request itself, never from ``extra``.
_PROBE_FIELDS_EXTRA_CANNOT_SET = frozenset(
    {"type", "db_type", "host", "port", "endpoint_url", "connection_string"}
)


@router.post("/test")
async def test_connection(request: TestConnectionRequest, http_request: Request):
    from services.connector_store import server_side_dsn_refusal

    refused = server_side_dsn_refusal(
        request.connection_string, request.host, getattr(request, "extra", None)
    )
    if refused:
        raise HTTPException(status_code=422, detail=refused)
    from src.transfer.connector_capabilities import unproven_wire_brand_refusal

    if brand := unproven_wire_brand_refusal(str(request.type or "")):
        raise HTTPException(status_code=422, detail=brand)
    from services.local_file_policy import sqlite_hosted_refusal

    hosted = sqlite_hosted_refusal(
        str(request.type or ""), str(request.connection_string or "")
    )
    if hosted:
        raise HTTPException(status_code=422, detail=hosted)
    require_admin_connector_access(http_request, request.type)
    _refuse_unhonourable_ssl_mode(
        request.type, request.ssl_mode, request.connection_string, request.extra
    )
    with connector_operation(
        "probe",
        driver_family="unknown",
        surface="connectors_test",
    ) as op:
        return await _test_connection_impl(request, op)


async def _test_connection_impl(request: TestConnectionRequest, op):
    """Test a connector configuration before saving.

    The probe dials the customer system with a blocking driver: it runs on the
    connector executor under the test_connector deadline, never on the event
    loop (D321: one silent Oracle host froze every /api/v1 route).
    """
    from services.egress_guard import egress_workspace
    from services.workspace_filter import current_workspace_stamp

    from ..ai.copilot.tool_deadline import note_step, run_off_event_loop

    # Whatever the probe writes is made for the caller's workspace (review 3, H4).
    workspace = current_workspace_stamp(for_write=False)

    def _timed_out(message: str) -> dict[str, Any]:
        op.failed(category="probe_failed")
        return {"success": False, "message": message}

    def _probe() -> dict[str, Any]:
        # A timeout names the endpoint, not "a system it reads from".
        target = {
            "host": request.host or "",
            "port": request.port or "",
            "connection_string": request.connection_string or "",
        }
        note_step("test_connector: reaching the host", target, role="connector")
        with egress_workspace(workspace):
            return _test_connection_blocking(request, op)

    return await run_off_event_loop("test_connector", _probe, _timed_out)


def _test_connection_blocking(request: TestConnectionRequest, op):
    """Test a connector configuration before saving"""
    from ..transfer.connector_capabilities import file_source_types
    from ..transfer.connector_registry import (
        humanize_connection_error,
        locate_connector_file,
        probe_file_source,
    )

    try:
        driver = resolve_driver_type(request.type)
        op.update(driver_family=driver_family(driver))
        # Resolve catalog twins (excel_workbook → excel) before the file-source
        # check. Checking the raw tile id skipped probe_file_source and claimed
        # "No connectivity probe" for Excel/CSV upload aliases.
        if (request.type or "").lower() in file_source_types() or driver in file_source_types():
            path = locate_connector_file(
                connection_string=request.connection_string or "",
                database=request.database or "",
                host=request.host or "",
                extra=request.extra if isinstance(request.extra, dict) else None,
            )
            kind = driver if driver in file_source_types() else (request.type or "")
            ok, msg = probe_file_source(kind, path)
            return {
                "success": ok,
                "message": msg,
                "details": {"format": kind, "mode": "file_source", "path": path},
            }

        from services.connector_auth import engine_login_role, infer_auth_mode, validate_probe_auth

        # SaaS/SDK connectors carry their credential fields under ``extra``
        # (zendesk api_key, jira api_token+site, mailjet secret_key, …) —
        # they must satisfy auth validation exactly like canonical fields.
        extra_flat = {
            k: v
            for k, v in (request.extra or {}).items()
            if isinstance(request.extra, dict) and v not in (None, "")
        }

        def _field(name: str) -> str:
            value = getattr(request, name, None) or ""
            return str(value) if value else str(extra_flat.get(name, "") or "")

        auth_mode = infer_auth_mode(
            auth_mode=request.auth_mode or "",
            connection_string=_field("connection_string"),
            service_account=_field("service_account"),
            api_key=_field("api_key"),
            username=_field("username"),
            password=_field("password"),
            private_key=_field("private_key"),
            driver=driver,
        )
        auth_error = validate_probe_auth(
            driver=driver,
            auth_mode=auth_mode,
            host=request.host or "",
            port=int(request.port or 0),
            database=request.database or "",
            username=_field("username"),
            password=_field("password"),
            connection_string=_field("connection_string"),
            service_account=_field("service_account"),
            api_key=_field("api_key"),
            private_key=_field("private_key"),
        )
        if auth_error:
            op.failed(category="auth_config")
            return {
                "success": False,
                "message": auth_error,
                "driver": driver,
                "auth_source": request.auth_source or "",
            }

        from services.connector_store import dial_connection_string

        cfg = {
            "host": request.host or "",
            "port": request.port or 0,
            "database": request.database or "",
            "username": request.username or "",
            "password": request.password or "",
            "schema": request.db_schema or "",
            "connection_string": dial_connection_string(
                request.type, request.ssl_mode or "", request.connection_string or "", extra_flat
            ),
            "ssl": (request.ssl_mode == "require") if request.ssl_mode
            else (bool(request.ssl) if request.ssl is not None else False),
            "warehouse": request.warehouse or "",
            "type": request.type,
            "auth_mode": auth_mode,
            "auth_role": engine_login_role(request.auth_role),
            "role": engine_login_role(request.auth_role),
            "api_key": request.api_key or "",
            "service_account": request.service_account or "",
            "private_key": getattr(request, "private_key", None) or "",
            "endpoint_url": request.endpoint_url or "",
            "path_style": bool(request.path_style),
            "auth_source": request.auth_source or "",
            "host_key": request.host_key or "",
            "known_hosts": request.known_hosts or "",
            "host_key_policy": request.host_key_policy or "",
            "trust_server_certificate": bool(request.trust_server_certificate),
        }
        # ``extra`` adds driver options; it never replaces the type the guard
        # and driver key on or a dial field the form already sent (review L-E3).
        cfg.update({k: v for k, v in extra_flat.items() if k not in _PROBE_FIELDS_EXTRA_CANNOT_SET})
        if driver in {"sqlite", "duckdb"}:
            located = locate_connector_file(
                connection_string=str(cfg.get("connection_string") or ""),
                database=str(cfg.get("database") or ""),
                host=str(cfg.get("host") or ""),
                extra=extra_flat,
            )
            if located and "://" not in located:
                # A typed path that is already on disk wins. An attached upload
                # fills a blank or missing database file.
                import os

                db = str(cfg.get("database") or "")
                cs = str(cfg.get("connection_string") or "")
                if not db or ("://" not in db and not os.path.exists(db)):
                    cfg["database"] = located
                if cs and "://" not in cs and not os.path.exists(cs):
                    cfg["connection_string"] = located
        ok, msg = run_probe(driver, cfg)
        payload: dict[str, Any] = {
            "success": ok,
            "message": msg,
            "driver": driver,
            "auth_source": cfg.get("auth_source", ""),
        }
        if not ok:
            from services.safe_errors import failure_fields

            payload.update(failure_fields(msg, engine=driver))
        if ok and driver in {"sqlserver", "oracle"}:  # ``driver`` is resolved above
            try:
                from services.source_ha_probe import probe_source_ha_safe

                ha = probe_source_ha_safe({**cfg, "type": driver})
                payload["source_ha"] = ha.to_dict()
                if ha.message:
                    payload["message"] = f"{msg} · {ha.message}"
            except Exception as exc:
                logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
        return payload

    except Exception as e:
        op.errored(e)
        from services.safe_errors import failure_fields

        message = humanize_connection_error(
            resolve_driver_type(request.type or ""), e,
            auth_mode=request.auth_mode or "",
        )
        return {
            "success": False,
            "message": message,
            **failure_fields(message, engine=resolve_driver_type(request.type or "")),
        }


def _refuse_unsafe_egress(data: dict[str, Any]) -> None:
    """The egress part of the shared save check, as a 400 (kept for its callers)."""
    from services.connector_save_policy import as_http, egress_refusal

    refused = egress_refusal(data)
    if refused is not None:
        raise as_http(refused)


@router.post("/", response_model=ConnectorResponse)
@off_event_loop
def create_connector(
    config: ConnectorConfig,
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    """Create and save a new connector configuration in the configured connector store."""
    workspace_id = resolve_write_workspace(request, workspace_id)
    require_admin_connector_access(request, config.type)
    from src.transfer.connector_capabilities import unproven_wire_brand_refusal

    if brand := unproven_wire_brand_refusal(str(config.type or "")):
        raise HTTPException(status_code=422, detail=brand)
    _refuse_unhonourable_ssl_mode(config.type, config.ssl_mode, config.connection_string)
    connector_data = {
        "name": config.name,
        "type": config.type,
        "host": config.host,
        "port": config.port,
        "database": config.database,
        "schema": config.db_schema,
        "username": config.username,
        "password": config.password,
        "connection_string": config.connection_string,
        "warehouse": config.warehouse,
        "ssl": config.ssl,
        **({"ssl_mode": config.ssl_mode} if config.ssl_mode is not None else {}),
        "auth_mode": config.auth_mode,
        "auth_role": config.auth_role,
        "auth_source": config.auth_source,
        "role": config.role or "both",
        "api_key": config.api_key,
        "service_account": config.service_account,
        "private_key": config.private_key,
        "endpoint_url": config.endpoint_url,
        "path_style": config.path_style,
        "options": config.options,
        "group_id": config.group_id,
        "workspace_id": workspace_id,
        "status": "configured",
    }
    from services.connector_save_policy import ConnectorRefused, as_http, connector_save_refusal

    # U1: the same save check as every other create and update path. It used to
    # be only the egress guard here; the store's refusal was then logged as
    # suppressed and the connector saved to MongoDB without it.
    refused = connector_save_refusal(connector_data)
    if refused is not None:
        raise as_http(refused)
    from services.connector_store import ConnectorStoreError
    from services.connector_store import create_connector as fs_create

    # One store, no fallback: the configured connector store (file or MongoDB)
    # is the system of record. A refusal is a 4xx with the store's text, a store
    # failure is the app's 503 (ConnectorStoreError); neither falls through to
    # another collection, which saved what the store had refused.
    try:
        saved = fs_create(connector_data)
    except ConnectorRefused:
        raise
    except ConnectorStoreError as exc:
        # A 503 with a plain sentence and a reference; the store's own text
        # (masked, but naming the store) goes to the log only (ERR-29).
        from services.safe_errors import safe_http_exception

        raise safe_http_exception(
            exc, event="connectors.create.store_unavailable", status_code=503, logger=logger,
            public_message="The connector store could not save this connector, so nothing was saved. "
            "Try again; if it keeps failing, ask your administrator to check the connector store.",
        ) from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except Exception as e:
        raise safe_http_exception(e, event="connectors.create_connector.failed", public_message="Couldn't save the connection.", status_code=500)
    return ConnectorResponse(
        id=saved.id,
        name=saved.name,
        type=saved.type,
        host=saved.host,
        port=saved.port,
        database=saved.database,
        status="configured",
        created_at=saved.created_at,
        workspace_id=saved.workspace_id or "",
        role=getattr(saved, "role", None) or connector_data.get("role") or "both",
    )


@router.get("/")
@off_event_loop
def list_connectors(
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    """List saved connectors the caller's tenant scope covers (D154)."""
    scope = tenant_scope(request, workspace_id)
    try:
        import sys
        from pathlib import Path
        _api_root = Path(__file__).resolve().parents[2]
        if str(_api_root) not in sys.path:
            sys.path.insert(0, str(_api_root))
        from services.connector_store import connector_ui_status, list_connectors as fs_list, normalize_connector_role
        items = [c for c in fs_list() if scope.allows(c.workspace_id)]
        if items:
            return {
                "connectors": [
                    {
                        "id": c.id,
                        "name": c.name,
                        "type": c.type,
                        "host": c.host,
                        "port": c.port,
                        "database": c.database,
                        "status": connector_ui_status(c),
                        "created_at": c.created_at,
                        "last_test_ok": c.last_test_ok,
                        "last_tested_at": c.last_tested_at,
                        "last_transfer_ok_at": c.last_transfer_ok_at,
                        "workspace_id": c.workspace_id or "",
                        "role": normalize_connector_role(
                            getattr(c, "type", "") or "", getattr(c, "role", None)
                        ),
                    }
                    for c in items
                ],
                "count": len(items),
            }
    except Exception as exc:
        logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)

    try:
        from services.connector_store import connector_ui_status, normalize_connector_role

        mongo = get_mongodb_service()
        connectors = mongo.list_connectors()

        result = []
        for c in connectors:
            if not scope.allows(c.get("workspace_id")):
                continue
            created = c.get("created_at")
            result.append({
                "id": c["_id"],
                "name": c["name"],
                "type": c["type"],
                "host": c.get("host", ""),
                "port": c.get("port", 0),
                "database": c.get("database", ""),
                "status": connector_ui_status(c),
                "created_at": created.isoformat() if created and hasattr(created, "isoformat") else created,
                "last_test_ok": c.get("last_test_ok"),
                "last_tested_at": c.get("last_tested_at"),
                "last_transfer_ok_at": c.get("last_transfer_ok_at"),
                "workspace_id": c.get("workspace_id", ""),
                "role": normalize_connector_role(
                    str(c.get("type") or ""), c.get("role")
                ),
            })

        return {"connectors": result, "count": len(result)}

    except Exception as e:
        raise safe_http_exception(e, event="connectors.list_connectors.failed", public_message="Couldn't list connections.", status_code=500)


def _can_access_job(request: Request, job: dict) -> bool:
    """True if the actor may *read* this job — the same scope ``list_jobs`` uses.

    Unscoped legacy jobs follow the tenant scope too: while isolation is
    enforced only platform admins see them (D154).
    """
    return tenant_scope(request).allows(job.get("workspace_id"))


def _can_mutate_job(request: Request, job: dict) -> bool:
    """True if the actor may resume / retry / replay / export this job."""
    return tenant_scope(request).can_write(job.get("workspace_id"))


@router.get("/jobs")
async def list_transfer_jobs(
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
    limit: int = Query(default=50, ge=1, le=100),
    offset: int = Query(default=0, ge=0, le=1_000_000),
    status: Literal["all", "running", "completed", "failed", "attention"] = Query(default="all"),
    search: str = Query(default="", max_length=120),
    date_from: date | None = Query(default=None),
    date_to: date | None = Query(default=None),
    source_type: str = Query(default="", max_length=120),
    destination_type: str = Query(default="", max_length=120),
    sync_mode: str = Query(default="", max_length=120),
    verification: Literal["", "failed", "passed", "none"] = Query(default=""),
):
    """List recent transfer jobs scoped to a workspace, with whole-history counts.

    ``jobs`` is one bounded, queryable page; ``total`` and ``status_counts`` are
    counted over the entire scoped history. ``filtered_total`` describes the active
    status/search/date query, so the Jobs page can navigate history without loading
    it all into the browser.

    Degrades gracefully when the job store is unavailable: returns an empty
    list flagged ``degraded`` (HTTP 200) so Job Theater still renders instead
    of erroring. The ``/health`` endpoint continues to report the outage, so
    the infrastructure problem is not hidden.
    """
    scope = tenant_scope(request, workspace_id).filter
    if date_from and date_to and date_from > date_to:
        raise HTTPException(status_code=422, detail="date_from must be on or before date_to")
    try:
        mongo = get_mongodb_service()
        query = {
            "status": status,
            "search": search.strip(),
            "date_from": date_from,
            "date_to": date_to,
        }
        # Engine / mode / verification facets ride along only when set, so a job
        # store that predates them keeps answering the plain query.
        facets = {
            "source_type": source_type.strip(),
            "destination_type": destination_type.strip(),
            "sync_mode": sync_mode.strip(),
            "verification": verification,
        }
        query.update({key: value for key, value in facets.items() if value})
        jobs = await asyncio.to_thread(
            mongo.list_jobs,
            limit=limit,
            offset=offset,
            workspace_filter=scope,
            **query,
        )
        counts = await asyncio.to_thread(mongo.count_jobs, workspace_filter=scope)
        unfiltered = (
            status == "all" and not search.strip() and date_from is None and date_to is None
            and not any(facets.values())
        )
        filtered_total = (
            counts["total"]
            if unfiltered
            else await asyncio.to_thread(mongo.count_job_matches, workspace_filter=scope, **query)
        )
        return {
            "jobs": jobs,
            "count": len(jobs),
            "total": int(counts.get("total") or 0),
            "filtered_total": int(filtered_total or 0),
            "limit": limit,
            "offset": offset,
            "status_counts": counts.get("by_status") or {},
            # Failed runs plus runs whose Gate-8 verification failed (whole history).
            "attention_count": int(counts.get("attention") or 0),
            "degraded": False,
        }
    except (PyMongoError, ConnectionError) as e:
        # ERR-28: the job store's host and topology stay in the log; the
        # caller gets the taxonomy's copy and a reference.
        from services.error_taxonomy import DatawrapError, classify
        from services.safe_errors import public_error

        _detail, cid = public_error(
            e, event="connectors.list_transfer_jobs.store_unavailable",
            public_message="Job history unavailable.", status_code=503,
        )
        named = classify(DatawrapError("platform.job_store_unavailable"), side="platform")
        envelope = named.envelope(cid) if named is not None else {"detail": _detail}
        return {
            "jobs": [],
            "count": 0,
            "total": 0,
            "filtered_total": 0,
            "limit": limit,
            "offset": offset,
            "status_counts": {},
            "attention_count": 0,
            "degraded": True,
            "persistence": "unavailable",
            "detail": envelope["detail"],
            "error": envelope.get("error"),
        }
    except Exception as e:
        raise safe_http_exception(e, event="connectors.list_transfer_jobs.failed", public_message="Couldn't list jobs.", status_code=500)


@router.get("/jobs/{job_id}")
@off_event_loop
def get_transfer_job(job_id: str, request: Request):
    """Get a specific transfer job"""
    try:
        from ..transfer.models import sanitize_job_for_api

        mongo = get_mongodb_service()
        job = mongo.get_job(job_id)

        if not job or not _can_access_job(request, job):
            raise HTTPException(status_code=404, detail="Job not found")

        for key in ("created_at", "updated_at", "started_at", "completed_at"):
            if job.get(key) and hasattr(job[key], "isoformat"):
                job[key] = job[key].isoformat()
        from services.quarantine_from_preflight import hydrate_job_quarantine_sample

        hydrate_job_quarantine_sample(job)
        safe = sanitize_job_for_api(job)
        safe["runtime_estimate"] = estimate_for_job_doc(job)
        from services.job_trust import present_job_trust

        present_job_trust(safe, job)
        return safe
    except HTTPException:
        raise
    except Exception as e:
        raise safe_http_exception(e, event="connectors.get_transfer_job.failed", public_message="Couldn't load the job.", status_code=500)


@router.patch("/jobs/{job_id}")
async def patch_transfer_job(job_id: str, request: Request):
    """Update job metadata (display name). Route/source/dest stay immutable."""
    try:
        body = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON body")

    raw_name = body.get("name") if isinstance(body, dict) else None
    if raw_name is None:
        raise HTTPException(status_code=400, detail="Provide name to update")
    name = str(raw_name).strip()
    if not name:
        raise HTTPException(status_code=400, detail="Job name cannot be empty")
    if len(name) > 120:
        raise HTTPException(status_code=400, detail="Job name must be 120 characters or fewer")

    try:
        from services.mongodb_service import _job_name_key

        mongo = get_mongodb_service()
        job = mongo.get_job(job_id)
        if not job or not _can_access_job(request, job):
            raise HTTPException(status_code=404, detail="Job not found")

        current = (job.get("name") or "").strip()
        if name.casefold() != current.casefold():
            workspace_id = (job.get("workspace_id") or "").strip()
            if mongo.is_job_name_taken(name, workspace_id=workspace_id, exclude_job_id=job_id):
                raise HTTPException(status_code=409, detail="This name already exists")

        if not _can_mutate_job(request, job):
            raise HTTPException(status_code=403, detail="Workspace write access required")
        if not mongo.update_job_fields(job_id, {"name": name, "name_key": _job_name_key(name)}):
            raise HTTPException(status_code=500, detail="Failed to update job")
        from ..transfer.models import sanitize_job_for_api

        updated = mongo.get_job(job_id) or {**job, "name": name}
        for key in ("created_at", "updated_at", "started_at", "completed_at"):
            if updated.get(key) and hasattr(updated[key], "isoformat"):
                updated[key] = updated[key].isoformat()
        from services.job_trust import present_job_trust

        safe = sanitize_job_for_api(updated)
        present_job_trust(safe, updated)
        return safe
    except HTTPException:
        raise
    except Exception as e:
        raise safe_http_exception(e, event="connectors.patch_transfer_job.failed", public_message="Couldn't update the job.", status_code=500)


@router.post("/jobs/{job_id}/sync")
async def sync_transfer_job(job_id: str, request: Request):
    """Stage Sync now or a full re-sync. Confirm the returned ack to start one child job."""
    from services.sync_now import SyncNowRefused, prepare_sync

    try:
        try:
            raw = await request.json()
        except Exception:
            raw = {}
        if not isinstance(raw, dict):
            raw = {}
        mongo = get_mongodb_service()
        job = mongo.get_job(job_id)
        if not job or not _can_access_job(request, job):
            raise HTTPException(status_code=404, detail="Job not found")
        if not _can_mutate_job(request, job):
            raise HTTPException(status_code=403, detail="Workspace write access required")
        payload = job.get("transfer_request")
        if not isinstance(payload, dict) or not payload:
            raise HTTPException(
                status_code=400,
                detail="This job has no saved configuration — re-run from Transfer Studio.",
            )
        mode = str(raw.get("mode") or "sync")
        try:
            staged = prepare_sync(
                mode=mode,
                parent_request=payload,
                parent_id=job_id,
                source_connected=True,
                destination_connected=True,
                connectivity_checked=False,
                drift=None,
            )
        except SyncNowRefused as exc:
            raise HTTPException(
                status_code=409,
                detail={"error": str(exc), **exc.details},
            ) from exc
        return staged
    except HTTPException:
        raise
    except Exception as e:
        raise safe_http_exception(e, event="connectors.sync_transfer_job.failed", public_message="Couldn't stage the sync.", status_code=500)


from services.resume_decision import SchemaDecision  # noqa: E402 - route body models


class RerunRequest(BaseModel):
    """Optional body of a rerun or retry: what the operator accepts for this run."""

    force: bool = False
    #: The operator's decision on a source column the job stopped on (see
    #: ``services.resume_decision``): applied to the new job, recorded, audited.
    schema_decision: SchemaDecision | None = None
    #: ``{approved_by, reason, execution_policy, on_cast_failure?, columns?}`` -
    #: the same acceptance ``plan_transfer`` takes. Signs a continue-policy Risk
    #: Contract on the replayed mappings so rows that do not cast are
    #: quarantined instead of refusing the run.
    risk_acceptance: dict[str, Any] | None = None
    #: Alias: the same object, or its JSON encoding (the form route's spelling).
    risk_acceptance_json: dict[str, Any] | str | None = None

    def acceptance(self) -> dict[str, Any] | None:
        """The acceptance this body carries, shape-checked; ``ValueError`` if bad."""
        from services.risk_acceptance import (
            parse_risk_acceptance_form,
            validate_risk_acceptance,
        )

        primary = validate_risk_acceptance(self.risk_acceptance)
        alias_raw = self.risk_acceptance_json
        alias = (
            parse_risk_acceptance_form(alias_raw)
            if isinstance(alias_raw, str)
            else validate_risk_acceptance(alias_raw)
        )
        if primary and alias and primary != alias:
            raise ValueError(
                "Send risk_acceptance or risk_acceptance_json, not two different values."
            )
        return primary or alias


#: Retry and rerun share one body model.
RetryRequest = RerunRequest


def _body_acceptance(body: RerunRequest | None) -> dict[str, Any] | None:
    if body is None:
        return None
    try:
        return body.acceptance()
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


def _sign_rerun_risk_acceptance(xfer_req: Any, acceptance: dict[str, Any]) -> list[str]:
    """Sign the operator's acceptance onto the replayed request's mappings (D170).

    Returns the columns that gained a contract. An acceptance that matches no
    column returns an empty list; the rerun is not refused for that. A job
    with no saved mappings still refuses (400).
    """
    from services.risk_acceptance import sign_request_risk_acceptance

    try:
        return sign_request_risk_acceptance(
            xfer_req,
            acceptance,
            no_mappings_hint=(
                "This job has no saved column mappings to attach a Risk Contract "
                "to — re-plan with plan_transfer (risk_acceptance) instead."
            ),
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post("/jobs/{job_id}/retry")
@off_event_loop
def retry_transfer_job(
    job_id: str,
    background_tasks: BackgroundTasks,
    request: Request,
    force: bool = False,
    body: RetryRequest | None = None,
):
    """Re-run a failed transfer from the beginning as a new job (no checkpoint).

    Use ``/resume`` to continue the *same* job from its last committed batch.
    A from-zero retry re-reads the whole source, so it is refused when the
    failed attempt already committed rows under a sync mode that has no key to
    collapse a second copy. ``force=true`` is the operator's explicit
    acknowledgement that the duplicates are acceptable and is recorded on the
    new job. An optional ``risk_acceptance`` body signs a continue-policy Risk
    Contract on the replayed mappings, so the rows that failed to cast are
    quarantined and the valid rows load (QA r12 D2) — the way out of a
    cast-failure block for a job that failed.
    """
    if body is not None and body.schema_decision is not None:
        # Retry means "the same job as before": a decision it ignored would read
        # as applied. The decision goes with /resume (or /rerun).
        raise HTTPException(
            status_code=422,
            detail=(
                "retry runs the job as it was and takes no schema_decision. Send the "
                f"decision with POST /api/v1/connectors/jobs/{job_id}/resume, which "
                "continues the job from its last committed batch."
            ),
        )
    force = bool(force or (body is not None and body.force))
    acceptance = _body_acceptance(body)
    try:
        from ..transfer.background import run_transfer_async
        from ..transfer.engine import get_transfer_engine
        from ..transfer.models import transfer_request_from_dict

        mongo = get_mongodb_service()
        job = mongo.get_job(job_id)
        if not job or not _can_access_job(request, job):
            raise HTTPException(status_code=404, detail="Job not found")
        if not _can_mutate_job(request, job):
            raise HTTPException(status_code=403, detail="Workspace write access required")
        _refuse_rehearsal_extract(job, "retried")

        payload = job.get("transfer_request")
        if not payload:
            raise HTTPException(
                status_code=400,
                detail="This job has no saved configuration — re-run from Transfer Studio.",
            )
        xfer_req = transfer_request_from_dict(payload)
        _refresh_saved_connectors(xfer_req)
        from services.transfer_file_staging import (
            file_source_bytes_available,
            hydrate_file_source,
        )

        hydrate_file_source(xfer_req)
        if xfer_req.source.kind == "file" and not file_source_bytes_available(xfer_req):
            # ERR-38: a coded refusal; the page decides on the code, not the words.
            raise coded_http_exception("object.upload_expired", status_code=400)

        from services.execution_engine_contract import (
            committed_rows_of,
            decide_retry_from_start,
        )

        status = str(job.get("status") or "").strip().lower()
        if status in {"completed", "completed_with_quarantine", "success", "succeeded"}:
            raise HTTPException(
                status_code=409,
                detail={
                    "error": (
                        f"Job is {status}. A finished run is re-run with "
                        f"POST /api/v1/connectors/jobs/{job_id}/rerun, which keeps preflight."
                    ),
                    "primary_action": "rerun",
                    "rerun_url": f"/api/v1/connectors/jobs/{job_id}/rerun",
                },
            )
        if status not in {"failed", "cancelled"}:
            raise HTTPException(
                status_code=409,
                detail={
                    "error": (
                        f"Job is {status or 'unknown'}; only a failed or cancelled "
                        "job can be retried from zero."
                    ),
                },
            )
        from services.orphan_jobs import live_writer

        if live_writer(job_id):
            # D299: a new job id is not fenced by the old run's attempt, so
            # both would write; the count the retry trusts is still moving.
            raise HTTPException(
                status_code=409,
                detail={
                    "error": (
                        f"Waiting for the {status} run's writer to stop. It is still "
                        "committing its current rows, so a retry now would write "
                        "alongside it. Try again in a few seconds."
                    ),
                    "reason": "writer_still_running",
                },
            )
        rows_committed, rows_known = committed_rows_of(job)
        _has_key, _has_cursor = _job_contract_flags(xfer_req)
        retry_decision = decide_retry_from_start(
            status=status,
            sync_mode=getattr(xfer_req, "sync_mode", ""),
            rows_committed=rows_committed,
            rows_committed_known=rows_known,
            operator_requested=True,
            has_key_contract=_has_key,
            has_cursor_contract=_has_cursor,
            destination_engine=str(
                getattr(getattr(xfer_req, "destination", None), "format", "") or ""
            ),
            source_engine=str(
                getattr(getattr(xfer_req, "source", None), "format", "") or ""
            ),
        )
        if not retry_decision["allowed"] and not force:
            emit_event(
                logger, "job.retry.refused", outcome="held", level=logging.INFO,
                job_id=job_id, workspace_id=job.get("workspace_id") or None,
                reason="duplicate_risk",
            )
            from services.execution_engine_contract import rerun_refusal_detail

            detail = rerun_refusal_detail(retry_decision["reason"])
            detail["rows_committed"] = rows_committed if rows_known else None
            detail["rows_committed_known"] = rows_known
            detail["primary_action"] = "resume"
            detail["resume_url"] = f"/api/v1/connectors/jobs/{job_id}/resume"
            raise HTTPException(status_code=409, detail=detail)
        # Retries from start also re-run preflight — never inherit skip_preflight.
        xfer_req.skip_preflight = False
        from services.full_pass_rerun import apply_full_pass, full_pass_decision

        # D208: from zero means the whole source — an incremental upsert ignores its watermark.
        read_scope = apply_full_pass(xfer_req, parent_job=job, action="retry")
        retry_decision = full_pass_decision(retry_decision, read_scope)
        # D6: the audit trail must name who started this attempt and what they
        # acknowledged — a blank triggered_by / null governance hides it.
        actor = _actor_email(request)
        xfer_req.triggered_by = actor or f"retry of {job_id}"
        risk_columns: list[str] = []
        if acceptance:
            risk_columns = _sign_rerun_risk_acceptance(xfer_req, acceptance)
        forced = bool(force and not retry_decision["allowed"])
        if forced:
            xfer_req.acknowledgment_actor = actor
            xfer_req.acknowledgment_reason = (
                f"Operator accepted duplicate-row risk on retry of {job_id}."
            )
            # success=true must never ship a refused decision (D5).
            retry_decision = {
                **retry_decision,
                "kind": "forced_override",
                "allowed": True,
                "forced": True,
                "refusal_overridden": retry_decision["reason"],
            }
        engine = get_transfer_engine()
        new_job_id = engine._create_pending_job(xfer_req)
        from datetime import datetime, timezone

        confirmation = {
            "actor": actor or "operator",
            "action": "retry",
            "of": job_id,
            "forced": forced,
            "risk_accepted_columns": risk_columns,
            "at": datetime.now(timezone.utc).isoformat(),
        }
        mongo.update_job_status(
            new_job_id,
            "pending",
            retry_of=job_id,
            message=(
                f"Retry from start of job {job_id} (no checkpoint)"
                + (
                    " — operator accepted duplicate rows: "
                    f"{retry_decision['refusal_overridden']}"
                    if forced
                    else ""
                )
            ),
            duplicate_risk_acknowledged=forced,
            retry_decision=retry_decision,
            confirmation=confirmation,
            triggered_by=xfer_req.triggered_by,
            **({"read_scope": read_scope} if read_scope else {}),
        )

        # From-zero: do not copy parent checkpoint / resume_from_job_id.
        background_tasks.add_task(run_transfer_async, new_job_id, xfer_req, resume=False)
        emit_event(
            logger, "job.retry.requested", outcome="succeeded",
            job_id=new_job_id, retry_of=job_id,
            workspace_id=job.get("workspace_id") or None,
            duplicate_risk_acknowledged=forced,
        )
        return {
            "success": True,
            "async": True,
            "job_id": new_job_id,
            "retry_of": job_id,
            "status": "running",
            "resume": False,
            "duplicate_risk_acknowledged": forced,
            "retry_decision": retry_decision,
            "source": getattr(xfer_req.source, "table", "") or getattr(xfer_req.source, "collection", "") or "",
            "destination": getattr(xfer_req.destination, "table", "") or getattr(xfer_req.destination, "collection", "") or "",
            "rows_committed": rows_committed if rows_known else None,
            "read_scope": read_scope,
            "message": (
                "Retry from start — new job, source re-read from the beginning "
                "(at-least-once)."
            ),
        }
    except (HTTPException, ResidencyRefused):
        raise
    except Exception as e:
        raise safe_http_exception(e, event="connectors.retry_transfer_job.failed", public_message="Couldn't retry the job.", status_code=500)


def _refuse_rehearsal_extract(job: dict[str, Any], verb: str) -> None:
    """409 for a job that is an exit rehearsal's extract: it is re-done by a new rehearsal, never by a job route."""
    from services.exit_job_guard import refusal

    refused = refusal(job, verb)
    if refused:
        raise HTTPException(status_code=409, detail=refused)


@router.post("/jobs/{job_id}/rerun")
@off_event_loop
def rerun_transfer_job(
    job_id: str,
    background_tasks: BackgroundTasks,
    request: Request,
    force: bool = False,
    body: RerunRequest | None = None,
):
    """Start a finished or cancelled job again as a new job.

    The new job records ``rerun_of`` and keeps preflight (``skip_preflight``
    stays false), so Execute re-validates. Allowed for completed,
    completed-with-quarantine, and cancelled. Append that already committed
    rows is refused unless ``force=true``. A failed job uses ``/retry``. An
    optional ``risk_acceptance`` body signs a continue-policy Risk Contract so
    rows that no longer cast are quarantined instead of refusing the run (D170).
    """
    force = bool(force or (body is not None and body.force))
    acceptance = _body_acceptance(body)
    try:
        from ..transfer.background import run_transfer_async
        from ..transfer.engine import get_transfer_engine
        from ..transfer.models import transfer_request_from_dict

        mongo = get_mongodb_service()
        job = mongo.get_job(job_id)
        if not job or not _can_access_job(request, job):
            raise HTTPException(status_code=404, detail="Job not found")
        if not _can_mutate_job(request, job):
            raise HTTPException(status_code=403, detail="Workspace write access required")
        _refuse_rehearsal_extract(job, "re-run")

        payload = job.get("transfer_request")
        if not payload:
            raise HTTPException(
                status_code=400,
                detail="This job has no saved configuration — re-run from Transfer Studio.",
            )
        xfer_req = transfer_request_from_dict(payload)
        _refresh_saved_connectors(xfer_req)
        from services.transfer_file_staging import (
            file_source_bytes_available,
            hydrate_file_source,
        )

        hydrate_file_source(xfer_req)
        if xfer_req.source.kind == "file" and not file_source_bytes_available(xfer_req):
            # ERR-38: a coded refusal; the page decides on the code, not the words.
            raise coded_http_exception("object.upload_expired", status_code=400)

        from services.execution_engine_contract import (
            committed_rows_of,
            decide_saved_job_rerun,
            rerun_refusal_detail,
        )

        rows_committed, rows_known = committed_rows_of(job)
        decision = decide_saved_job_rerun(job, xfer_req)
        if not decision["allowed"] and not force:
            detail = rerun_refusal_detail(decision["reason"])
            detail["rows_committed"] = rows_committed if rows_known else None
            detail["rows_committed_known"] = rows_known
            raise HTTPException(status_code=409, detail=detail)
        xfer_req.skip_preflight = False
        from services.full_pass_rerun import apply_full_pass, full_pass_decision

        # D208: "a second full pass" must be one — the watermark is not read.
        read_scope = apply_full_pass(xfer_req, parent_job=job, action="rerun")
        decision = full_pass_decision(decision, read_scope)
        # D6: record who triggered the rerun and what they acknowledged.
        actor = _actor_email(request)
        xfer_req.triggered_by = actor or f"rerun of {job_id}"
        risk_columns: list[str] = []
        if acceptance:
            risk_columns = _sign_rerun_risk_acceptance(xfer_req, acceptance)
        forced = bool(force and not decision["allowed"])
        if forced:
            xfer_req.acknowledgment_actor = actor
            xfer_req.acknowledgment_reason = (
                f"Operator accepted duplicate-row risk on rerun of {job_id}."
            )
            # success=true must never ship a refused decision (D5).
            decision = {
                **decision,
                "kind": "forced_override",
                "allowed": True,
                "forced": True,
                "refusal_overridden": decision["reason"],
            }
        rerun_decision: dict | None = None
        decision_body = body.schema_decision if body is not None else None
        if decision_body is not None and decision_body.has_decision():
            from services.resume_decision import (
                apply_schema_decision,
                decision_record,
                decision_refusal,
                omit_refusal,
            )

            refusal = decision_refusal(getattr(request.state, "user", None), decision_body)
            refusal = refusal or omit_refusal(job, decision_body)
            if refusal:
                raise HTTPException(status_code=refusal[0], detail=refusal[1])
            apply_schema_decision(xfer_req, decision_body, actor=actor or "anonymous")
            rerun_decision = decision_record(decision_body, actor=actor or "anonymous", action="rerun")
        engine = get_transfer_engine()
        new_job_id = engine._create_pending_job(xfer_req)
        if rerun_decision:
            from services.resume_decision import audit_schema_decision

            get_mongodb_service().update_job_status(
                new_job_id, "pending", resume_decision=rerun_decision
            )
            audit_schema_decision(
                rerun_decision, job_id=new_job_id, workspace_id=job.get("workspace_id") or None
            )
        from datetime import datetime, timezone

        confirmation = {
            "actor": actor or "operator",
            "action": "rerun",
            "of": job_id,
            "forced": forced,
            "risk_accepted_columns": risk_columns,
            "at": datetime.now(timezone.utc).isoformat(),
        }
        mongo.update_job_status(
            new_job_id,
            "pending",
            rerun_of=job_id,
            message=(
                f"Re-run of job {job_id} (preflight kept)"
                + (
                    " — operator accepted duplicate rows: "
                    f"{decision['refusal_overridden']}"
                    if forced
                    else ""
                )
            ),
            duplicate_risk_acknowledged=forced,
            retry_decision=decision,
            confirmation=confirmation,
            triggered_by=xfer_req.triggered_by,
            **({"read_scope": read_scope} if read_scope else {}),
        )
        background_tasks.add_task(run_transfer_async, new_job_id, xfer_req, resume=False)
        emit_event(
            logger, "job.rerun.requested", outcome="succeeded",
            job_id=new_job_id, rerun_of=job_id,
            workspace_id=job.get("workspace_id") or None,
            duplicate_risk_acknowledged=forced,
        )
        return {
            "success": True,
            "async": True,
            "job_id": new_job_id,
            "rerun_of": job_id,
            "status": "running",
            "resume": False,
            "skip_preflight": False,
            "duplicate_risk_acknowledged": forced,
            "retry_decision": decision,
            "source": getattr(xfer_req.source, "table", "") or getattr(xfer_req.source, "collection", "") or "",
            "destination": getattr(xfer_req.destination, "table", "") or getattr(xfer_req.destination, "collection", "") or "",
            "rows_committed": rows_committed if rows_known else None,
            "read_scope": read_scope,
            "message": (
                "Re-run — new job linked with rerun_of. Preflight runs again "
                "(at-least-once)."
                + (f" {read_scope['reason']}" if read_scope else "")
            ),
        }
    except (HTTPException, ResidencyRefused):
        raise
    except Exception as e:
        raise safe_http_exception(e, event="connectors.rerun_transfer_job.failed", public_message="Couldn't start the job again.", status_code=500)


def _resume_restarts_from_scratch(xfer_req: Any) -> bool:
    """True when Resume should re-run the transfer rather than continue it.

    A full refresh replaces the destination instead of adding to it, so there is
    no partial state to resume into and re-running is idempotent by definition.
    Continuing mid-stream is the case that needs an identity key, to make the
    interrupted batch's replay idempotent — and a keyless source such as an
    ordinary CSV export can never supply one, which left Resume as an action
    that could only ever refuse itself.
    """
    from services.sync_cursor import is_overwrite_sync

    contracts = getattr(xfer_req, "stream_contracts", None) or []
    for contract in contracts:
        if isinstance(contract, dict) and contract.get("sync_mode"):
            if not is_overwrite_sync(str(contract.get("sync_mode"))):
                return False
    return is_overwrite_sync(str(getattr(xfer_req, "sync_mode", "") or "")) or bool(
        contracts
        and all(
            isinstance(c, dict) and is_overwrite_sync(str(c.get("sync_mode") or ""))
            for c in contracts
        )
    )


#: Resume asks whether a CDC stream can attach before it re-queues the job; a
#: source that does not answer inside this window refuses instead of leaving the
#: job "running" at 5% with a frozen ``updated_at`` (D176).
RESUME_ATTACH_DEADLINE_SECONDS = 20.0


async def _cdc_resume_attach_refusal(xfer_req: Any) -> str:
    """Why a CDC job's change-log stream cannot attach now; empty when it can.

    Runs the same g9c log-capture check Validate runs, so Resume and Validate
    cannot disagree, bounded by :data:`RESUME_ATTACH_DEADLINE_SECONDS`.
    """
    from services.preflight_population import GateStatus, _cdc_log_capture_gates
    from services.sync_cursor import normalize_sync_mode

    from ..transfer.adapters import resolve_connector_config
    from ..transfer.cdc_transfer import cdc_source_type

    if normalize_sync_mode(getattr(xfer_req, "sync_mode", "") or "", default="") != "cdc":
        return ""
    source = xfer_req.source
    if getattr(source, "kind", "") in {"file", "cloud"}:
        return ""
    from services.connector_lane import run_connector_route

    contracts = list(getattr(xfer_req, "stream_contracts", None) or [])
    gate_kwargs = {
        "source_type": cdc_source_type(source),
        "source_config": resolve_connector_config(source),
        "source_table": getattr(source, "table", "") or getattr(source, "collection", "") or "",
        "catalog_primary_key_columns": None,
        "mappings": getattr(xfer_req, "mappings", None),
    }

    def _slow(message: str) -> Any:
        raise asyncio.TimeoutError(message)

    try:
        # It probes the source's change log: on the connector lane, where a
        # timed-out probe is counted and interrupted instead of keeping a
        # default-executor thread GET /jobs needs (D321).
        gates = await run_connector_route(
            "cdc_resume_attach", lambda: _cdc_log_capture_gates(contracts, **gate_kwargs),
            seconds=RESUME_ATTACH_DEADLINE_SECONDS, on_timeout=_slow,
            what="Checking the source's change log before resuming",
        )
    except asyncio.TimeoutError:
        return (
            f"The CDC stream did not attach within {RESUME_ATTACH_DEADLINE_SECONDS:g}s. "
            "Check that the source is reachable and the user holds REPLICATION SLAVE and "
            "REPLICATION CLIENT, then resume again."
        )
    return " ".join(
        str(g.get("message") or "") for g in gates if g.get("status") == GateStatus.BLOCK.value
    ).strip()


@router.post("/jobs/{job_id}/resume")
async def resume_transfer_job(
    job_id: str,
    background_tasks: BackgroundTasks,
    request: Request,
    body: SchemaDecision | None = None,
):
    """Resume a failed or paused transfer from its last durable checkpoint.

    ``body`` is the operator's decision for a run that stopped on a source
    column (``services.resume_decision``): a policy that adds it, or the
    columns to leave out, with a reason. Recorded on the job and audited.
    """
    try:
        from ..transfer.background import run_transfer_async
        from ..transfer.models import transfer_request_from_dict

        mongo = get_mongodb_service()
        job = mongo.get_job(job_id)
        if not job or not _can_access_job(request, job):
            raise HTTPException(status_code=404, detail="Job not found")
        if not _can_mutate_job(request, job):
            raise HTTPException(status_code=403, detail="Workspace write access required")
        _refuse_rehearsal_extract(job, "resumed")

        payload = job.get("transfer_request")
        if not payload:
            raise HTTPException(
                status_code=400,
                detail="This job has no saved configuration — re-run from Transfer Studio.",
            )
        xfer_req_probe = transfer_request_from_dict(payload)
        _refresh_saved_connectors(xfer_req_probe)
        # Review H3: resume reuses the job, so job creation's residency check
        # never sees the connector as it is now. Answer 403 here; the engine
        # refuses the run itself as well (job_scope.start_refusal).
        enforce_request_residency(xfer_req_probe)
        from services.transfer_file_staging import (
            file_source_bytes_available,
            hydrate_file_source,
        )

        hydrate_file_source(xfer_req_probe)
        if xfer_req_probe.source.kind == "file" and not file_source_bytes_available(
            xfer_req_probe
        ):
            # ERR-38: a coded refusal; the page decides on the code, not the words.
            raise coded_http_exception("object.upload_expired", status_code=400)

        from services.checkpoint_service import Checkpoint, evaluate_resume_safety

        cp_raw = job.get("checkpoint")
        safety = evaluate_resume_safety(
            Checkpoint.from_dict(cp_raw) if isinstance(cp_raw, dict) else cp_raw,
            job=job,
        )
        if not safety.get("ok"):
            raise HTTPException(
                status_code=409,
                detail={
                    # D424: the remedy is Retry, and the message says so.
                    "error": (
                        "Resume refused: the checkpoint is not safe to continue from. "
                        "Use Retry to run the job again from the start."
                    ),
                    "reasons": safety.get("reasons") or [],
                    "warnings": safety.get("warnings") or [],
                    "age_hours": safety.get("age_hours"),
                    "honesty": safety.get("honesty"),
                },
            )

        xfer_req = xfer_req_probe
        # Resume must never inherit a stale skip_preflight flag — gates re-run.
        xfer_req.skip_preflight = False
        resume_decision: dict | None = None
        if body is not None and body.has_decision():
            import copy as _copy_mod

            from services.resume_decision import (
                apply_schema_decision,
                decision_record,
                decision_refusal,
                omit_refusal,
            )

            refusal = decision_refusal(getattr(request.state, "user", None), body)
            refusal = refusal or omit_refusal(job, body)
            if refusal:
                raise HTTPException(status_code=refusal[0], detail=refusal[1])
            decided_by = _actor_email(request) or "anonymous"
            apply_schema_decision(xfer_req, body, actor=decided_by)
            # The stored (redacted) request carries the decision to later resumes;
            # the live request is never re-serialized (it holds connector secrets).
            payload = _copy_mod.deepcopy(payload)
            apply_schema_decision(payload, body, actor=decided_by)
            resume_decision = decision_record(body, actor=decided_by, action="resume")
        # A full refresh has nothing to resume *into*: it replaces the
        # destination rather than adding to it, so the safe continuation is to
        # run it again from the top. Continuing mid-file needs an identity key to
        # make the replay idempotent, and a keyless source — an ordinary CSV
        # export — can never supply one. Operators hit exactly that wall: Resume
        # was the only action offered on a failed 1M-row overwrite, and it
        # answered by demanding a key the sync mode never needed.
        # A CDC cursor gap is the same class: the durable cursor is the problem,
        # so Resume restarts (when_needed snapshots current keys) rather than
        # polling the purged LSN from the last checkpoint.
        restart_full_refresh = _resume_restarts_from_scratch(xfer_req) or bool(
            safety.get("gap_restart")
        )
        # Resume is the one sanctioned exit from a terminal status, and it must
        # also drop any stale cancel request or the resumed run would abort at
        # its first checkpoint.
        # A CDC job re-enters with the stored failure on it. Refuse while the
        # stream still cannot attach (the failure stays visible); otherwise a
        # resume sat "running" with the old error and no progress (D176).
        attach_refusal = await _cdc_resume_attach_refusal(xfer_req)
        if attach_refusal:
            raise HTTPException(
                status_code=409,
                detail={
                    "error": "Resume refused — the CDC stream cannot attach",
                    "reasons": [attach_refusal],
                },
            )
        mongo.clear_job_cancel(job_id)
        mongo.update_job_status(
            job_id,
            "pending",
            message=f"Resume requested for job {job_id}",
            error="",
            allow_terminal_exit=True,
            **(
                {"transfer_request": payload, "resume_decision": resume_decision}
                if resume_decision
                else {}
            ),
        )
        if resume_decision:
            from services.resume_decision import audit_schema_decision

            audit_schema_decision(
                resume_decision, job_id=job_id, workspace_id=job.get("workspace_id") or None
            )
        background_tasks.add_task(
            run_transfer_async, job_id, xfer_req, resume=not restart_full_refresh
        )
        emit_event(
            logger, "job.resume.requested", outcome="succeeded",
            job_id=job_id, workspace_id=job.get("workspace_id") or None,
            restarted=restart_full_refresh, gap_restart=bool(safety.get("gap_restart")),
        )
        return {
            "success": True,
            "async": True,
            "job_id": job_id,
            "status": "running",
            "resume": not restart_full_refresh,
            "restarted": restart_full_refresh,
            "message": (
                "CDC cursor-gap recovery restarted. Purged-window events are gone. "
                "when_needed snapshots current source keys, then streams from the new tip. "
                "At-least-once upsert — not continuous CDC, not migration_proven."
                if safety.get("gap_restart")
                else "Full refresh restarted from the beginning — it replaces the "
                "destination, so there is nothing to resume into."
                if restart_full_refresh
                else "Resume started from last committed checkpoint (at-least-once upsert)."
            ),
            "checkpoint_age_hours": safety.get("age_hours"),
            "warnings": safety.get("warnings") or [],
            "honesty": safety.get("honesty"),
        }
    except (HTTPException, ResidencyRefused):
        raise
    except Exception as e:
        raise safe_http_exception(e, event="connectors.resume_transfer_job.failed", public_message="Couldn't resume the job.", status_code=500)


@router.post("/jobs/{job_id}/cancel")
@off_event_loop
def cancel_transfer_job(job_id: str, request: Request):
    """Request cancellation of a running/pending transfer job."""
    try:
        mongo = get_mongodb_service()
        job = mongo.get_job(job_id)
        if not job or not _can_access_job(request, job):
            raise HTTPException(status_code=404, detail="Job not found")
        if not _can_mutate_job(request, job):
            raise HTTPException(status_code=403, detail="Workspace write access required")
        from services.job_status import is_terminal

        if is_terminal(job.get("status")):
            emit_event(
                logger, "job.cancel.requested", outcome="skipped",
                job_id=job_id, workspace_id=job.get("workspace_id") or None,
                reason="already_terminal", status=str(job.get("status")),
            )
            return {"success": False, "job_id": job_id, "status": job.get("status"), "message": "Job already terminal — nothing was cancelled"}
        # Durable intent flag first, status second. The flag is what the worker
        # loop actually consults, and unlike `status` nothing in the progress
        # path ever overwrites it — so a cancel cannot be lost to a race with
        # the worker's next chunk update.
        mongo.request_job_cancel(job_id)
        queue_release: dict[str, Any] = {"queue": "not_attempted"}
        try:
            from services.worker_fleet import cancel_queued_job

            queue_release = cancel_queued_job(job_id)
        except Exception as exc:
            logger.warning("Queue cancel failed for %s: %s", job_id, exc)
            queue_release = {"queue": "unavailable"}
        recorded = mongo.update_job_status(
            job_id, "cancelled",
            phase="cancelled",
            message="Transfer cancelled by user",
            progress_pct=job.get("progress_pct", 0),
            operator_command=True,
        )
        if not recorded:
            current = mongo.get_job(job_id) or {}
            actual = str(current.get("status") or job.get("status") or "")
            if actual != "cancelled":
                emit_event(
                    logger, "job.cancel.requested", outcome="held",
                    level=logging.INFO, job_id=job_id,
                    workspace_id=job.get("workspace_id") or None,
                    reason="status_not_changed", status=actual or None,
                    queue_release=str(queue_release.get("queue") or "") or None,
                )
                return {
                    "success": False,
                    "job_id": job_id,
                    "status": actual,
                    "message": (
                        "Cancel was requested but the job status was not changed "
                        f"(it is {actual or 'unknown'}). The running worker stops "
                        "at its next checkpoint; nothing was rolled back."
                    ),
                    "cancel_requested": True,
                    "queue_release": queue_release,
                }
        # A cancelled one-shot keeps its slot so the next run resumes from the
        # log (release_finished_cdc_slot, E3-006); the response names it so the
        # operator can drop an abandoned route's slot by hand.
        slot_release: dict[str, Any] = {"released": False, "reason": "not_attempted"}
        try:
            from services.cdc_catchup import release_finished_cdc_slot

            slot_release = release_finished_cdc_slot(
                job, reason="cancelled", job_id=job_id
            )
        except Exception as exc:
            logger.warning("CDC slot release on cancel failed for %s: %s", job_id, exc)
            slot_release = {"released": False, "reason": "release_failed"}
        emit_event(
            logger, "job.cancel.requested", outcome="succeeded",
            job_id=job_id, workspace_id=job.get("workspace_id") or None,
            queue_release=str(queue_release.get("queue") or "") or None,
            cdc_slot_released=bool(slot_release.get("released")),
        )
        return {
            "success": True,
            "job_id": job_id,
            "status": "cancelled",
            "message": "Cancellation requested",
            "cdc_slot_release": slot_release,
            "queue_release": queue_release,
        }
    except HTTPException:
        raise
    except Exception as e:
        raise safe_http_exception(e, event="connectors.cancel_transfer_job.failed", public_message="Couldn't cancel the job.", status_code=500)


#: How often the job stream reads the job, how often it re-sends an unchanged
#: frame (the web client treats 8s of silence as a dropped stream and falls
#: back to polling), and how long one stream may stay open.
JOB_STREAM_POLL_SECONDS = 1.0
JOB_STREAM_REFRESH_SECONDS = 5.0
JOB_STREAM_MAX_SECONDS = 6 * 3600.0


def _job_stream_frame(job_id: str) -> tuple[str | None, bool]:
    """The job as one SSE data frame and whether it is terminal (None: job gone).

    Synchronous on purpose: the stream runs it on the thread pool, so the
    store read never holds the event loop.
    """
    from services.job_status import is_terminal

    from ..transfer.models import sanitize_job_for_api

    job = get_mongodb_service().get_job(job_id)
    if not job:
        return None, True
    for key in ("created_at", "updated_at", "started_at", "completed_at"):
        if job.get(key) and hasattr(job[key], "isoformat"):
            job[key] = job[key].isoformat()
    safe = sanitize_job_for_api(job)
    safe["runtime_estimate"] = estimate_for_job_doc(job)
    from services.job_trust import present_job_trust

    present_job_trust(safe, job)
    return f"data: {json.dumps(safe, default=json_default)}\n\n", is_terminal(safe.get("status"))


STREAM_TICKET_TTL_SECONDS = 60


@router.post("/jobs/{job_id}/stream-ticket")
async def issue_job_stream_ticket(job_id: str, request: Request):
    """A single-use ticket for ``GET /jobs/{job_id}/stream`` (SEC-14).

    EventSource cannot send an Authorization header; a ticket that works once,
    for 60 seconds, on this one URL takes the bearer's place in the query
    string. Empty when the caller's session needs none (a cookie, or sign-in off).
    """
    import secrets

    from starlette.concurrency import run_in_threadpool

    def _visible() -> bool:
        job = get_mongodb_service().get_job(job_id)
        return bool(job) and _can_access_job(request, job)

    if not await run_in_threadpool(_visible):
        raise HTTPException(status_code=404, detail="Job not found")
    auth = request.headers.get("Authorization", "")
    token = auth[7:].strip() if auth.lower().startswith("bearer ") else ""
    if not token:
        return {"ticket": "", "expires_in": 0}
    from services.auth_state import get_auth_state

    ticket = secrets.token_urlsafe(24)
    path = f"/api/v1/connectors/jobs/{job_id}/stream"
    get_auth_state().put_stream_ticket(ticket, {"token": token, "path": path}, STREAM_TICKET_TTL_SECONDS)
    return {"ticket": ticket, "expires_in": STREAM_TICKET_TTL_SECONDS}


@router.get("/jobs/{job_id}/stream")
async def stream_transfer_job(job_id: str, request: Request):
    """Server-sent events for live transfer job progress."""
    import time

    from starlette.concurrency import run_in_threadpool

    def _authorized_job() -> dict | None:
        job = get_mongodb_service().get_job(job_id)
        return job if job and _can_access_job(request, job) else None

    # Pre-check workspace access before entering the stream loop.
    try:
        if await run_in_threadpool(_authorized_job) is None:
            raise HTTPException(status_code=404, detail="Job not found")
    except HTTPException:
        raise
    except Exception as e:
        raise safe_http_exception(e, event="connectors.stream_transfer_job.failed", public_message="Couldn't stream the job's progress.", status_code=500)

    async def event_generator():
        last_frame: str | None = None
        last_sent = 0.0
        opened = time.monotonic()
        while True:
            # A viewer that closed the tab must not keep a store poll alive.
            if await request.is_disconnected():
                break
            frame, terminal = await run_in_threadpool(_job_stream_frame, job_id)
            if frame is None:
                yield f"event: error\ndata: {json.dumps({'error': 'Job not found'}, default=json_default)}\n\n"
                break
            now = time.monotonic()
            if frame != last_frame or terminal or now - last_sent >= JOB_STREAM_REFRESH_SECONDS:
                yield frame
                last_frame, last_sent = frame, now
            if terminal:
                break
            if now - opened >= JOB_STREAM_MAX_SECONDS:
                # The client reconnects (EventSource) or falls back to polling.
                yield f"event: timeout\ndata: {json.dumps({'reason': 'stream_max_age'})}\n\n"
                break
            # On SIGTERM the stream ends at once so the server can run its
            # shutdown; the client reconnects to another replica (ops review High 4).
            if await shutdown_signal.sleep_unless_shutdown(JOB_STREAM_POLL_SECONDS):
                yield f"event: shutdown\ndata: {json.dumps({'reason': 'server_restarting'})}\n\n"
                break

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


def _operator_quarantine_rows(details: list) -> list:
    """Response copy. Stored rejected_details keep the internal NULL wire."""
    from services.dest_quarantine import project_operator_quarantine_details

    return project_operator_quarantine_details(details)


def _operator_csv_cell(value: object) -> str:
    """CSV has no NULL token. SQL NULL is an empty field; ``""`` stays empty."""
    from services.dest_quarantine import operator_quarantine_json_cell

    cell = operator_quarantine_json_cell(value)
    if cell is None:
        return ""
    return str(cell)


@router.get("/jobs/{job_id}/quarantine")
@off_event_loop
def get_job_quarantine(job_id: str, request: Request):
    """Return quarantined rows for a job with their rejection reasons.

    Includes write-time rejects and preflight integrity findings (encoding, etc.)
    so Inspect Quarantine is never empty when Validate/Run reported bad cells.
    """
    from services.quarantine_from_preflight import (
        merge_job_quarantine,
        quarantine_evidence_source,
    )

    mongo = get_mongodb_service()
    job = mongo.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    if not _can_access_job(request, job):
        # Another workspace's job answers exactly like a missing one (D222).
        raise HTTPException(status_code=404, detail="Job not found")

    details = merge_job_quarantine(job)
    from services.quarantine_dlq import (
        evaluate_replay_closure,
        job_quarantine_closure,
    )

    stored_closure = job_quarantine_closure(job)
    closure = evaluate_replay_closure(details, last_replay=(stored_closure or {}).get("last_replay"))
    from services.quarantine_dlq import (
        MaskedQuarantineReplayError,
        canonical_replay_details,
        quarantine_sample_incomplete,
    )

    stored_details = job.get("rejected_details") or (job.get("destination_summary") or {}).get("rejected_details") or []
    try:
        replay_details = canonical_replay_details(job) or list(stored_details)
        replay_block_reason = quarantine_sample_incomplete(job, replay_details)
    except MaskedQuarantineReplayError as exc:
        replay_block_reason = str(exc)
    if stored_closure:
        closure = {
            **stored_closure,
            "open_count": closure["open_count"],
            "promoted_count": closure["promoted_count"],
            "failed_count": closure["failed_count"],
            "durable_count": closure["durable_count"],
            "verdict": closure["verdict"],
            "next_action": closure["next_action"],
            "note": closure["note"],
            "migration_proven": False,
        }
    open_n = int(closure.get("open_count") or 0)
    from services.quarantine_dlq import quarantine_row_ledger, replay_parent_not_committed

    parent_refusal = replay_parent_not_committed(job) if open_n else None
    if parent_refusal:
        # Replay refuses a failed parent (D133); the next action must say so.
        replay_block_reason = parent_refusal
        closure = {**closure, "next_action": parent_refusal}

    _ledger = quarantine_row_ledger(
        details,
        job_rejected_rows=job.get("rejected_rows"),
        details_total=job.get("rejected_details_total"),
    )
    finding_rows = _ledger["finding_rows"]
    rejected_rows = _ledger["rejected_rows"]
    summary = job.get("destination_summary")
    has_write = bool(summary.get("rejected_details")) if isinstance(summary, dict) else False
    source = quarantine_evidence_source(job, details)
    # DLQ hydrate when job sample was truncated / incomplete.
    if details and (
        job.get("rejected_details_truncated")
        or int(job.get("rejected_details_total") or 0) > len(job.get("rejected_details") or [])
        or len(details) > len(job.get("rejected_details") or [])
    ):
        source = "dlq" if has_write or source == "none" else source
    ds = job.get("destination_summary") if isinstance(job.get("destination_summary"), dict) else {}
    dest_q = ds.get("dest_quarantine") if isinstance(ds.get("dest_quarantine"), dict) else {}
    dest_dlq: dict[str, Any] = {
        "table": ds.get("dest_quarantine_table") or dest_q.get("table"),
        "rows_written": ds.get("dest_quarantine_rows") or dest_q.get("rows_written"),
        "ok": dest_q.get("ok"),
        "skipped": dest_q.get("skipped"),
        "reason": dest_q.get("reason"),
        "error": ds.get("dest_quarantine_error") or dest_q.get("error"),
    }
    # Control-plane JSONL durability is independent of the destination-table
    # DLQ. Module 5: persist failure fail-closes the job (quarantine_durable=False
    # never pairs with a successful terminal status when rejects exist).
    quarantine_durable = ds.get("quarantine_durable")
    if quarantine_durable is None and rejected_rows:
        # Older jobs wrote rejects without the flag — treat as unknown, not lost.
        quarantine_durable = None
    quarantine_dlq_error = ds.get("quarantine_dlq_error")
    # A refused write unit rolls back rows that carry no finding of their own.
    # Those rows are not reviewable quarantine scraps, so they are named here
    # instead of inflating a total Inspect cannot show a single row for.
    rows_rolled_back = int(ds.get("rows_rolled_back") or 0)
    rows_refused_unit = int(ds.get("rows_refused_unit") or 0)
    rows_unaccounted = max(0, rejected_rows - finding_rows - rows_rolled_back)
    # `quarantine_durable` speaks for the control plane only. A destination DLQ
    # table write can fail in the same run, so the two stores are reported
    # separately instead of one flag reading `true` beside a failed write.
    dest_dlq_durable: bool | None = None
    if dest_dlq.get("table") or dest_dlq.get("error") or dest_dlq.get("ok") is not None:
        dest_dlq_durable = bool(dest_dlq.get("ok")) and not dest_dlq.get("error")
    # Live open-row count when we have a saved transfer request + SQL dest.
    payload = job.get("transfer_request")
    if payload and dest_dlq.get("table"):
        try:
            from services.dest_quarantine import count_open_dlq_rows

            from ..transfer.models import transfer_request_from_dict

            treq = transfer_request_from_dict(payload)
            open_info = count_open_dlq_rows(treq.destination, job_id=job_id)
            dest_dlq["open_rows"] = open_info.get("open_rows")
            dest_dlq["supported"] = open_info.get("supported")
        except Exception as exc:
            logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)

    return {
        "job_id": job_id,
        "rejected_rows": rejected_rows,
        "issue_count": len(details),
        "finding_rows": finding_rows,
        "rows_rolled_back": rows_rolled_back,
        "rows_refused_unit": rows_refused_unit,
        "rows_unaccounted": rows_unaccounted,
        "open_count": open_n,
        "replay_block_reason": replay_block_reason,
        "source": source,
        "quarantine": _operator_quarantine_rows(details),
        "dest_dlq": dest_dlq,
        "quarantine_durable": quarantine_durable,
        "dest_dlq_durable": dest_dlq_durable,
        "quarantine_dlq_error": quarantine_dlq_error,
        "quarantine_closure": {
            "verdict": closure.get("verdict"),
            "open_count": open_n,
            "promoted_count": int(closure.get("promoted_count") or 0),
            "failed_count": int(closure.get("failed_count") or 0),
            "durable_count": int(closure.get("durable_count") or 0),
            "next_action": closure.get("next_action") or "",
            "note": closure.get("note") or "",
            "migration_proven": False,
        },
    }


@router.post("/jobs/{job_id}/quarantine/export")
@off_event_loop
def export_job_quarantine(job_id: str, request: Request):
    """Export quarantined rows to a CSV in the exports folder and return a download URL."""
    import uuid

    mongo = get_mongodb_service()
    job = mongo.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    if not _can_access_job(request, job):
        # Another workspace's job answers exactly like a missing one (D222).
        raise HTTPException(status_code=404, detail="Job not found")
    if not _can_mutate_job(request, job):
        raise HTTPException(status_code=403, detail="Workspace write access required")

    from services.quarantine_from_preflight import merge_job_quarantine
    from services.pii_guard import redact_destination_summary

    details = merge_job_quarantine(job)
    if not details:
        return {"success": True, "row_count": 0, "download_url": "", "filename": ""}

    # Export only redacted samples — never cleartext PII from dual-stamped scraps.
    mappings = (job.get("transfer_request") or {}).get("mappings") or []
    redacted = redact_destination_summary({"rejected_details": details}, mappings)
    details = redacted.get("rejected_details") or details

    from services.format_converter import convert_rows

    headers = ["row", "column", "target", "value", "reason", "policy", "suggested_transform"]
    from services.csv_safety import neutralize_formula_cell

    rows = [
        [
            str(d.get("row", "")),
            str(d.get("column", "")),
            str(d.get("target", "")),
            _operator_csv_cell(d.get("value", "")),
            str(d.get("reason", "")),
            str(d.get("policy", "")),
            str(d.get("suggested_transform", "")),
        ]
        for d in details
    ]
    rows = [[neutralize_formula_cell(cell) for cell in row] for row in rows]
    content, _ = convert_rows(headers, rows, source_format="csv", target_format="csv")

    from services.export_paths import generated_export_path

    # The folder GET /transfer/download serves (DATAFLOW_EXPORTS_DIR aware).
    filename = f"quarantine_{job_id}_{uuid.uuid4().hex[:8]}.csv"
    # In the job's own workspace folder, so only that workspace downloads it.
    export_path = generated_export_path(filename, workspace_id=str(job.get("workspace_id") or ""))
    export_path.write_bytes(content)

    return {
        "success": True,
        "row_count": len(details),
        "download_url": f"/api/v1/transfer/download/{filename}",
        "filename": filename,
    }


class QuarantineReplayRequest(BaseModel):
    """Replay quarantined rows through the destination writer with optional edits."""

    rows: list[dict] = Field(default_factory=list, description="Edited rejected_details; empty = all quarantine rows")
    transform_overrides: dict = Field(default_factory=dict, description="Optional per-column transform overrides keyed by source column")
    acknowledge_endpoint_change: bool = Field(
        default=False,
        description=(
            "The destination connection now points at another host or database than the job "
            "wrote to; set true to replay into the connection as it is saved now (D413)."
        ),
    )


_QUARANTINE_DETAIL_KEYS = frozenset({
    "column", "value", "values", "source_values", "row", "reason",
    "failure_reason", "policy", "retry_status", "source_pk", "cell",
    "transform", "gate", "target", "quarantine",
})


def _is_record_payload_row(d: Any) -> bool:
    """An edited *row payload* carries cell columns only — no finding keys.

    ``{id: 4, flt: '4.0'}`` is a replacement row; ``{row: 2, column: 'flt',
    value: 'not-a-number'}`` is a finding scrap. The endpoint used to feed
    both through the detail path and lose every payload cell (QA Q05).
    """
    return isinstance(d, dict) and bool(d) and not any(
        k in d for k in _QUARANTINE_DETAIL_KEYS
    )


def _merge_edited_row_payloads(
    open_details: list[dict],
    base_records: list[dict],
    edits: list[dict],
    *,
    job_id: str = "",
) -> tuple[list[dict], list[dict]]:
    """Bind each edited row payload to the open finding it remediates.

    The edit replaces cells in the stored row — an edit like
    ``{id: 4, flt: '4.0'}`` is not a complete record by itself, so replaying
    it raw would write NULLs for every unmapped field. Binding: a base
    record is a candidate when at least one shared cell agrees and no
    shared cell disagrees *outside* the finding's quarantined column —
    the quarantined cell is exactly what the edit is allowed to change.
    Zero or ambiguous candidates refuse: writing the wrong row is worse
    than asking the operator to be more specific.
    """
    if len(base_records) != len(open_details):
        # Details grouped by row can collapse — rebuild 1:1 so each edit
        # binds to exactly one finding.
        rebuilt: list[dict] = []
        for d in open_details:
            recs, _cols = _quarantine_details_to_records([d])
            rebuilt.append(recs[0] if recs else {})
        base_records = rebuilt
    # A cell finding quarantines one named column; a shape-divert finding
    # quarantines the whole record (``row`` is a dict), so its marker is "*" —
    # the edit may rewrite any cell and binds on the cells that still agree.
    quarantined_cols = {
        i: (
            "*"
            if isinstance(d.get("row"), dict)
            else str(d.get("column") or d.get("target") or "").strip()
        )
        for i, d in enumerate(open_details)
    }
    bound: list[tuple[int, dict]] = []
    used: set[int] = set()

    def _mask_preview(value: Any) -> bool:
        text = str(value or "")
        return "…" in text or "***" in text

    for edit in edits:
        candidates: list[int] = []
        edit_row = edit.get("row")
        if edit_row is not None:
            try:
                want_row = int(edit_row)
            except (TypeError, ValueError):
                want_row = None
            if want_row is not None:
                for i, detail in enumerate(open_details):
                    if i in used:
                        continue
                    row_val = detail.get("row")
                    try:
                        # Dict-row findings address themselves by the source
                        # row index they were diverted from.
                        have_row = int(
                            detail.get("source_row_index")
                            if isinstance(row_val, dict)
                            else (row_val or -1)
                        )
                    except (TypeError, ValueError):
                        continue
                    if have_row == want_row:
                        candidates.append(i)
        if len(candidates) == 1:
            idx = candidates[0]
            used.add(idx)
            from services.quarantine_dlq import merge_replay_record

            base_row = dict(base_records[idx] if idx < len(base_records) else {})
            merged = merge_replay_record(base_row, {str(k): v for k, v in edit.items() if k != "row"})
            bound.append((idx, merged))
            continue
        candidates = []
        for i, base in enumerate(base_records):
            if i in used:
                continue
            shared = [k for k in edit if k in base]
            if not shared:
                continue
            qcol = quarantined_cols.get(i) or ""
            agreeing = [
                k for k in shared
                if str(edit[k]) == str(base[k]) and not _mask_preview(base.get(k))
            ]
            disagreeing = (
                []
                if qcol == "*"
                else [
                    k for k in shared
                    if k not in agreeing and k != qcol and not _mask_preview(base.get(k))
                ]
            )
            if agreeing and not disagreeing:
                candidates.append(i)
        if not candidates:
            raise HTTPException(
                status_code=400,
                detail=(
                    "Edited row does not match any open quarantine finding — "
                    "keep the unchanged cells from get_job's quarantined row "
                    "so the edit binds to exactly one finding."
                ),
            )
        if len(candidates) > 1:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"Edited row matches {len(candidates)} open findings — "
                    "include the finding's ``row`` index or enough unchanged "
                    "cells to make the match unique."
                ),
            )
        idx = candidates[0]
        used.add(idx)
        from services.quarantine_dlq import merge_replay_record

        merged = merge_replay_record(dict(base_records[idx]), edit)
        bound.append((idx, merged))
    # Replay only the bound findings — unedited open rows stay open.
    return (
        [merged for _, merged in bound],
        [open_details[i] for i, _ in bound],
    )


def _quarantine_details_to_records(details: list[dict], transform_overrides: Optional[dict] = None) -> tuple[list[dict], list[str]]:
    """Group rejected_details by row index into records for rewrite.

    Values may be source-shaped (transform quarantine) or target-shaped
    (write-matrix quarantine). Callers canonicalize to source keys before
    ``write_destination_database``.
    """
    by_row: dict[int, dict] = {}
    order: list[int] = []
    for detail in details:
        raw_row = detail.get("row")
        if isinstance(raw_row, dict):
            # Shape-divert findings carry the rejected record in ``row``
            # itself — a dict, not a source row index. Hydrate it as its own
            # record under a synthetic negative key so it never merges with a
            # real row number; cell-scrap fields below can still refine it.
            from connectors.writer_common import quarantine_cell_wire

            row_num = -(len(order) + 1)
            by_row[row_num] = {
                str(k): quarantine_cell_wire(v) for k, v in raw_row.items()
            }
            order.append(row_num)
        else:
            try:
                row_num = int(raw_row or 0)
            except (TypeError, ValueError):
                row_num = 0
            if row_num not in by_row:
                by_row[row_num] = {}
                order.append(row_num)
        # Prefer explicit source_values when dual-stamped (Wave 32).
        base = detail.get("source_values") if isinstance(detail.get("source_values"), dict) else None
        values = detail.get("values") if isinstance(detail.get("values"), dict) else {}
        if not base:
            base = values
        elif "_df_lsn" in values and "_df_lsn" not in base:
            # The stale-CDC guard matches replay rows by key + _df_lsn; source
            # values never carry the LSN the writer stamped.
            base = {**base, "_df_lsn": values["_df_lsn"]}
        if base:
            from connectors.writer_common import quarantine_cell_wire

            for k, v in base.items():
                by_row[row_num].setdefault(str(k), quarantine_cell_wire(v))
        col = str(detail.get("column") or "").strip()
        if col:
            from connectors.writer_common import quarantine_cell_wire

            by_row[row_num][col] = quarantine_cell_wire(detail.get("value"))
    records = [by_row[n] for n in order if by_row[n]]
    columns: list[str] = []
    seen: set[str] = set()
    for rec in records:
        for k in rec:
            if k not in seen:
                seen.add(k)
                columns.append(k)
    _ = transform_overrides  # applied to mappings by caller
    return records, columns


def _canonicalize_quarantine_records_to_source(
    records: list[dict],
    mappings: list[dict],
) -> tuple[list[dict], list[str]]:
    """Project quarantine values onto source column names for rewrite.

    Write quarantine stamps target keys; transform quarantine stamps source
    keys. Mapping rewrite always reads source → target, so target-only scraps
    would otherwise insert NULL for every mapped field.
    """
    pairs: list[tuple[str, str]] = []
    for m in mappings or []:
        src = str(m.get("source") or m.get("source_column") or "").strip()
        tgt = str(m.get("target") or m.get("target_column") or "").strip() or src
        if src:
            pairs.append((src, tgt))
    if not pairs:
        cols: list[str] = []
        seen: set[str] = set()
        for rec in records:
            for k in rec:
                if k not in seen:
                    seen.add(k)
                    cols.append(k)
        return records, cols

    out: list[dict] = []
    for rec in records:
        from connectors.writer_common import quarantine_cell_wire

        shaped: dict[str, str] = {}
        for src, tgt in pairs:
            if src in rec:
                shaped[src] = quarantine_cell_wire(rec[src])
            elif tgt in rec:
                shaped[src] = quarantine_cell_wire(rec[tgt])
            else:
                # Keep absence visible to refuse-incomplete (key missing).
                continue
        # Preserve unmapped extras (operator edits) under their original keys.
        for k, v in rec.items():
            if k not in shaped and all(k != t for _, t in pairs):
                shaped[str(k)] = quarantine_cell_wire(v)
        out.append(shaped)
    columns: list[str] = []
    seen_c: set[str] = set()
    for rec in out:
        for k in rec:
            if k not in seen_c:
                seen_c.add(k)
                columns.append(k)
    # Ensure mapped source columns appear in column order even when sparse.
    for src, _tgt in pairs:
        if src not in seen_c:
            columns.append(src)
            seen_c.add(src)
    return out, columns


def _refuse_incomplete_quarantine_replay(
    records: list[dict],
    mappings: list[dict],
) -> None:
    """Fail-closed when quarantine scraps cannot reconstruct a mapped row.

    Transform quarantine stamps full source-shaped ``values``; write matrix
    holdouts stamp target-shaped ``values`` (``append_write_quarantine_detail``).
    Accept either shape so target-keyed scraps are not false-refused — then
    canonicalize to source before rewrite. Single-column scraps would insert
    NULL/empty for other mapped fields — refuse rather than silent data loss.
    """
    pairs: list[tuple[str, str]] = []
    for m in mappings or []:
        src = str(m.get("source") or m.get("source_column") or "").strip()
        tgt = str(m.get("target") or m.get("target_column") or "").strip() or src
        if src:
            pairs.append((src, tgt))
    if len(pairs) < 2:
        return
    min_required = max(2, (len(pairs) + 1) // 2)
    for i, rec in enumerate(records):
        # Empty-string cells are valid (Oracle '' / intentional blank) — key must exist.
        present = sum(1 for src, tgt in pairs if src in rec or tgt in rec)
        if present < min_required:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"Quarantine row {i + 1} is incomplete for replay "
                    f"({present}/{len(pairs)} mapped columns). "
                    "Re-run the parent transfer so quarantine stamps full "
                    "``values``, then edit and replay."
                ),
            )


def _pipeline_job_history(pipeline_key: str) -> list[dict]:
    """Jobs of one CDC pipeline (cursor key) with their CDC summary. Raises when unreadable."""
    mongo = get_mongodb_service()
    store = getattr(mongo, "_jobs", None)
    if not isinstance(store, dict):
        store = getattr(mongo, "jobs", None)
    if isinstance(store, dict):
        return [{"id": jid, **(doc or {})} for jid, doc in store.items()]
    coll = mongo.get_database()["transfer_jobs"]
    return list(coll.find(
        {"$or": [
            {"destination_summary.cursor_key": pipeline_key},
            {"destination_summary.cdc.cursor_key": pipeline_key},
        ]},
        {"destination_summary.cursor_key": 1, "destination_summary.cdc": 1},
    ))


async def _drop_stale_cdc_replay_images(
    job_id: str,
    job: dict,
    details: list[dict],
    records: list[dict],
    mappings: list[dict],
    *,
    dest_cfg: dict,
    dest_kind: str,
    schema: str,
    table: str,
    key_columns: list[str],
) -> tuple[list[dict], list[dict], list[dict[str, Any]]]:
    """Drop quarantined CDC images the destination already holds newer.

    Each refused finding is named with its reason and closed in the DLQ as
    superseded, so it neither replays nor stays open. Raises 409 when nothing
    replayable is left, and fails closed when the destination cannot be read.
    """
    from starlette.concurrency import run_in_threadpool

    from services.quarantine_dlq import (
        CLOSING_STALE_REASONS,
        append_dlq_event,
        cdc_key_tombstones,
        job_quarantine_pipeline_tagged,
        later_untracked_deletes,
        partition_stale_cdc_replay,
        read_destination_cdc_lsns,
        replay_row_identity,
        replay_stale_cdc_refusal,
    )

    def _lookup(keys: list[tuple[str, ...]]) -> dict[tuple[str, ...], Any]:
        return read_destination_cdc_lsns(
            dest_cfg, dest_kind=dest_kind, schema=schema, table=table,
            key_columns=key_columns, keys=keys,
        )

    summary = job.get("destination_summary") or {}
    pipeline_key = str(summary.get("cursor_key") or (summary.get("cdc") or {}).get("cursor_key") or "")

    def _partition():
        tombstones: dict[str, str] = {}
        unproven = None
        if pipeline_key:
            tombstones = cdc_key_tombstones(pipeline_key, table)
            unproven = later_untracked_deletes(
                _pipeline_job_history(pipeline_key),
                parent_job_id=job_id,
                pipeline_key=pipeline_key,
                parent_tagged=job_quarantine_pipeline_tagged(job_id),
            )
        return partition_stale_cdc_replay(
            details,
            key_columns=key_columns,
            destination_lsns=_lookup,
            tombstones=tombstones,
            deleted_after_unproven=unproven,
        )

    try:
        keep, stale = await run_in_threadpool(_partition)
    except Exception as exc:
        logger.warning("quarantine replay %s: CDC staleness read failed: %s", job_id, exc, exc_info=exc)
        raise HTTPException(
            status_code=409,
            detail=(
                "Quarantine replay refused: could not read the destination _df_lsn or the CDC "
                f"delete history for the quarantined keys ({type(exc).__name__}), so a stale "
                "image cannot be told from a pending one. Check destination access, then replay."
            ),
        ) from exc
    if not stale:
        return details, records, []
    closing = [s for s in stale if s["reason"] in CLOSING_STALE_REASONS]
    identities = sorted({s["identity"] for s in closing} - {replay_row_identity(d) for d in keep})
    if identities:
        append_dlq_event(
            job_id=job_id,
            action="quarantine_superseded",
            rows=len(identities),
            workspace_id=str(job.get("workspace_id") or ""),
            details={
                "identities": identities,
                "reason": "replay: a later CDC change or delete of the same key already landed",
                "stale_refused": closing[:200],
            },
        )
    if not keep:
        raise HTTPException(status_code=409, detail=replay_stale_cdc_refusal(table, stale))
    tgt_to_src = {
        str(m.get("target") or m.get("target_column") or ""): str(m.get("source") or m.get("source_column") or "")
        for m in mappings
    }
    src_keys = [tgt_to_src.get(c) or c for c in key_columns]
    dropped = {
        (tuple(str(s["key"][c]) for c in key_columns), s["quarantined_lsn"]) for s in stale
    }

    def _record_stale(rec: dict) -> bool:
        lsn = str(rec.get("_df_lsn") or "").strip()
        if not lsn or not all(k in rec for k in src_keys):
            return False
        return (tuple(str(rec[k]) for k in src_keys), lsn) in dropped

    return keep, [r for r in records if not _record_stale(r)], stale


@router.post("/jobs/{job_id}/quarantine/replay")
async def replay_job_quarantine(job_id: str, body: QuarantineReplayRequest, request: Request):
    """Rewrite quarantined (optionally edited) rows through the destination with the original mapping.

    Creates a child tracked job, writes synchronously, and returns rows_written / rejected
    plus the new job_id for audit.
    """
    from ..transfer.adapters import write_destination_database
    from ..transfer.engine import get_transfer_engine
    from ..transfer.models import transfer_request_from_dict

    mongo = get_mongodb_service()
    job = mongo.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    if not _can_access_job(request, job):
        # Another workspace's job answers exactly like a missing one (D222).
        raise HTTPException(status_code=404, detail="Job not found")
    if not _can_mutate_job(request, job):
        raise HTTPException(status_code=403, detail="Workspace write access required")
    _refuse_rehearsal_extract(job, "replayed from quarantine")

    from services.quarantine_dlq import replay_parent_not_committed

    parent_refusal = replay_parent_not_committed(job)
    if parent_refusal:
        raise HTTPException(status_code=409, detail=parent_refusal)

    payload = job.get("transfer_request")
    if not payload:
        raise HTTPException(
            status_code=400,
            detail="This job has no saved configuration — cannot replay quarantine.",
        )

    stored_details = job.get("rejected_details") or job.get("destination_summary", {}).get("rejected_details") or []
    from services.quarantine_dlq import (
        compact_replay_closure,
        job_quarantine_closure,
        open_quarantine_details,
        quarantine_sample_incomplete,
        record_replay,
        overlay_cell_edit,
        ConflictingQuarantineReplayError,
        replay_row_identity,
        restore_replay_source_cells,
        snapshot_quarantine_cells,
        VERDICT_CLOSED,
    )

    from services.quarantine_dlq import MaskedQuarantineReplayError, canonical_replay_details

    try:
        hydrated = canonical_replay_details(job)
    except MaskedQuarantineReplayError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    durable = hydrated or list(stored_details)
    incomplete = quarantine_sample_incomplete(job, durable)
    if incomplete:
        raise HTTPException(status_code=400, detail=incomplete)

    promoted_ids = {
        replay_row_identity(d)
        for d in durable
        if str(d.get("retry_status") or "").lower() == "promoted"
    }
    # A closed ledger must refuse before edited payloads are bound. Binding
    # against an empty open set answered "does not match any open finding"
    # and hid the closed-ledger refusal (D401 / DW-D488).
    if not open_quarantine_details(durable) and (
        promoted_ids
        or str((job_quarantine_closure(job) or {}).get("verdict") or "") == VERDICT_CLOSED
    ):
        raise HTTPException(
            status_code=400,
            detail=(
                "Quarantine ledger is closed — remediations already Gate-8 promoted. "
                "Replay would only re-upsert already-landed keys."
            ),
        )
    record_rows = False
    if body.rows:
        raw_rows = [d for d in body.rows if isinstance(d, dict)]
        if raw_rows and all(_is_record_payload_row(d) for d in raw_rows):
            # The operator sent edited *row payloads* — {id: 4, flt: '4.0'} —
            # not quarantine-detail scrap. Bind each edit to the open finding
            # it remediates and merge over the stored cells (QA Q05). Only
            # bound findings join the replay attempt — unedited rows stay open.
            record_rows = True
            open_details = open_quarantine_details(durable)
            base_records, _ = _quarantine_details_to_records(open_details)
            try:
                records, details = _merge_edited_row_payloads(
                    open_details, base_records, raw_rows, job_id=job_id
                )
            except MaskedQuarantineReplayError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc
            columns = list(dict.fromkeys(k for r in records for k in r))
        else:
            try:
                details = [
                    overlay_cell_edit(d, durable)
                    for d in body.rows
                    if isinstance(d, dict) and replay_row_identity(d) not in promoted_ids
                ]
            except (MaskedQuarantineReplayError, ConflictingQuarantineReplayError) as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc
    else:
        details = open_quarantine_details(durable)
    if not details:
        raise HTTPException(
            status_code=400,
            detail=(
                "Quarantine ledger is closed — remediations already Gate-8 promoted. "
                "Replay would only re-upsert already-landed keys."
                if promoted_ids or str((job_quarantine_closure(job) or {}).get("verdict") or "") == VERDICT_CLOSED
                else "No quarantine rows to replay"
            ),
        )
    prior_closure = job_quarantine_closure(job) or {}
    # Snapshot before the write. Transforms and the child quarantine image
    # must not replace these cells on the parent ledger (R4-D04).
    source_cell_snaps = snapshot_quarantine_cells(details)

    if not record_rows:
        records, columns = _quarantine_details_to_records(details, body.transform_overrides)
    if not records:
        raise HTTPException(
            status_code=400,
            detail=(
                f"Cannot replay: none of the {len(details)} open finding(s) name a column "
                "or carry stored cell values, so there is no row payload to rewrite. "
                "Export the CSV, fix the mapping or the source, then re-run the transfer."
            ),
        )

    transfer_req = transfer_request_from_dict(payload)
    transfer_req.workspace_id = str(job.get("workspace_id") or "")
    # D413: write through the destination connector as it is saved now, never
    # the host frozen on the parent job (retry/rerun already do, D172).
    from ..transfer.endpoint_refresh import (
        ReplayConnectorMissing,
        ReplayEndpointChanged,
        refresh_replay_destination,
        replay_endpoint_note,
    )

    try:
        endpoint_resolution = refresh_replay_destination(
            job_id, payload, transfer_req, acknowledged=bool(body.acknowledge_endpoint_change)
        )
    except (ReplayConnectorMissing, ReplayEndpointChanged) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(
            status_code=422,
            detail=f"Replay refused: the destination connection could not be resolved: {exc}",
        ) from exc
    mappings = list(transfer_req.mappings or [])
    if body.transform_overrides:
        from services.transform_engine import transform_override_refusal

        refusal = transform_override_refusal(
            dict(body.transform_overrides),
            [str(m.get("source") or m.get("source_column") or "") for m in mappings] or columns,
        )
        if refusal:
            logger.warning("Quarantine replay of job %s refused: %s", job_id, refusal)
            raise HTTPException(status_code=400, detail=refusal)
        for m in mappings:
            src = m.get("source") or m.get("source_column") or ""
            if src in body.transform_overrides:
                m["transform"] = body.transform_overrides[src]
                m["transform_override"] = True
    if not mappings:
        mappings = [{"source": c, "target": c, "confidence": 0.95} for c in columns]

    _refuse_incomplete_quarantine_replay(records, mappings)
    from services.cdc_exactly_once import (
        ExactlyOnceRouteError,
        assert_cdc_eos_quarantine_replay,
        dest_view_from_job_summary,
    )

    try:
        assert_cdc_eos_quarantine_replay(
            details=list(details),
            dest=dest_view_from_job_summary(job),
        )
    except ExactlyOnceRouteError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    records, columns = _canonicalize_quarantine_records_to_source(records, mappings)

    schema = dict(transfer_req.column_types or {})
    for c in columns:
        schema.setdefault(c, "string")

    dest = transfer_req.destination
    if dest.kind == "file_export":
        raise HTTPException(status_code=400, detail="Quarantine replay is not supported for file_export destinations")
    # A replay writes like a run, so it is judged like one (review 3, H5): the
    # destination as it resolves now, in the parent job's workspace, before any
    # connect or write (a saved connector moved out of region after the job
    # ran, or an inline destination stored before the workspace was fenced).
    replay_workspace = str(job.get("workspace_id") or "")
    transfer_req.workspace_id = replay_workspace
    from ..transfer.job_scope import start_refusal

    replay_refusal = start_refusal(transfer_req)
    if replay_refusal:
        logger.warning("Quarantine replay of job %s refused before any write", job_id)
        raise HTTPException(status_code=403, detail=replay_refusal)

    # Replay must never carry the parent's overwrite semantics. A parent that
    # ran full_refresh_overwrite stamps overwrite-class flags on the request
    # destination extra (e.g. pg_overwrite_in_transaction); replayed through
    # the writer those flags truncate the table even though the write below is
    # a keyed upsert — deleting every previously landed row (P0-R1).
    _overwrite_extras = {
        "pg_overwrite_in_transaction",
        "overwrite_backup",
        "overwrite_backup_engine",
        "route_backups",
    }
    dest_extra = dict(getattr(dest, "extra", None) or {})
    if _overwrite_extras & dest_extra.keys():
        import copy as _copy

        dest = _copy.copy(dest)
        dest.extra = {k: v for k, v in dest_extra.items() if k not in _overwrite_extras}

    # The stored mappings carry the target types the parent job planned with.
    # The remedy for a hold-out is often to fix the destination column, so the
    # replay is judged against the destination as it is now (D185).
    if dest.kind == "database" and dest.table:
        from services.dest_physical_types import refresh_mapping_target_types

        from ..transfer.adapters import resolve_connector_config

        dest_cfg = resolve_connector_config(dest, workspace_id=replay_workspace or None)
        mappings = refresh_mapping_target_types(
            mappings,
            resolve_driver_type(str(dest_cfg.get("type") or dest.format or "")).lower(),
            dest_cfg,
            table=dest.table,
        )

    # Prefer stream-contract / identity PK — never hardcode only id/_id
    # (Mongo→SQL users use `_id`→`id`, but many routes use user_id / code).
    conflict_columns: list[str] = []
    try:
        from services.primary_key import resolve_primary_key_target
        from services.sync_cursor import map_source_to_target, resolve_sync_contract

        contract = resolve_sync_contract(transfer_req.stream_contracts)
        if contract and contract.primary_key:
            conflict_columns = [
                map_source_to_target(col, mappings)
                for col in contract.primary_key_columns()
            ]
        if not conflict_columns:
            pk_tgt = resolve_primary_key_target(
                mappings,
                (dest.format or "").lower(),
                validation_mode=transfer_req.validation_mode or "balanced",
            )
            if pk_tgt:
                conflict_columns = [pk_tgt]
        if not conflict_columns:
            conflict_columns = [
                m.get("target") or m.get("target_column") or m.get("source")
                for m in mappings
                if (m.get("source") or "").lower() in {"id", "_id"}
                or (m.get("target") or "").lower() in {"id", "_id"}
            ]
        conflict_columns = [c for c in conflict_columns if c]
        if conflict_columns and dest.kind == "database" and dest.table:
            from ..transfer.ladder_batch_scope import replay_conflict_key

            conflict_columns = replay_conflict_key(
                resolve_driver_type(str(dest_cfg.get("type") or dest.format or "")).lower(),
                dest_cfg,
                schema=str(dest.schema or dest_cfg.get("schema") or ""),
                table_name=str(dest.table),
                columns=[str(m.get("target") or "") for m in mappings if m.get("target")],
                resolved=conflict_columns,
            )
    except Exception as exc:
        logger.warning("quarantine replay PK resolve failed: %s", exc, exc_info=exc)
        conflict_columns = []

    from services.destination_key_collision_probe import (
        sync_mode_appends_without_key_resolution,
    )

    # Replay writes the way the route wrote. An append route's table may hold
    # the same key twice by design, so a keyed upsert there tried to CREATE a
    # UNIQUE index over rows the append legitimately wrote (D257). The key
    # still scopes the read-back to the replayed rows.
    parent_appends = sync_mode_appends_without_key_resolution(
        str(getattr(transfer_req, "sync_mode", "") or "")
    )
    write_mode = "insert" if parent_appends else "upsert"
    replay_sync_mode = "full_refresh_append" if parent_appends else "incremental_deduped"
    if not conflict_columns:
        # Refuse silent insert replay — partial loads + insert duplicates rows.
        # Operator must set primary key on Map / stream contract first.
        raise HTTPException(
            status_code=400,
            detail=(
                "Quarantine replay needs a primary key (stream contract or "
                "id/_id mapping) so rows upsert instead of duplicating. "
                "Set primary_key on Map, then replay."
            ),
        )

    if not parent_appends and dest.kind == "database" and dest.table:
        # A keyed replay merges on a UNIQUE index; over a table that already
        # repeats the key the engine cannot build it (QA C2: a raw 500).
        from services.connector_lane import run_connector_route
        from services.quarantine_dlq import replay_destination_duplicate_keys

        from ..ai.copilot.tool_deadline import preflight_deadline_seconds

        dup_kind = resolve_driver_type(str(dest_cfg.get("type") or dest.format or "")).lower()
        # It queries the destination: on the connector lane, not the pool the
        # middlewares share (D321). Past the deadline nothing is refused here;
        # the writer's own failure is mapped (replay_unique_index_failure).
        dup_refusal = await run_connector_route(
            "replay_duplicate_keys",
            lambda: replay_destination_duplicate_keys(
                dest_cfg, dest_kind=dup_kind, table=str(dest.table), key_columns=list(conflict_columns),
            ),
            seconds=preflight_deadline_seconds(), on_timeout=lambda _message: None,
            what="Checking the destination for duplicate keys before the replay",
        )
        if dup_refusal:
            raise HTTPException(status_code=409, detail=dup_refusal)

    stale_refused: list[dict[str, Any]] = []
    if not parent_appends and dest.kind == "database" and dest.table:
        details, records, stale_refused = await _drop_stale_cdc_replay_images(
            job_id,
            job,
            details,
            records,
            mappings,
            dest_cfg=dest_cfg,
            dest_kind=resolve_driver_type(str(dest_cfg.get("type") or dest.format or "")).lower(),
            schema=str(dest.schema or dest_cfg.get("schema") or ""),
            table=str(dest.table),
            key_columns=list(conflict_columns),
        )

    engine = get_transfer_engine()
    # Child job: upsert remediations (never full-refresh overwrite).
    # sync_mode must match write_mode so Gate-8 allow_extra / sample proof
    # treats this as keyed upsert — not soft append.
    child_payload = dict(payload)
    child_payload["sync_mode"] = replay_sync_mode
    child_payload["skip_preflight"] = True
    child_req = transfer_request_from_dict(child_payload)
    child_req.destination = transfer_req.destination  # the refreshed endpoint (D413)
    from src.transfer.contract_engine import enforce_bound_contract, stamp_request_contract

    try:
        from services.data_contract import ContractViolation
    except ImportError:  # pragma: no cover
        from src.services.data_contract import ContractViolation

    try:
        stamp_request_contract(
            child_req,
            explicit_id=str(getattr(transfer_req, "contract_id", "") or ""),
            explicit_require=bool(getattr(transfer_req, "require_signed_contract", False)),
        )
        enforce_bound_contract(
            child_req,
            schema=schema,
            mappings=mappings,
        )
    except (ValueError, ContractViolation) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    # The replay writes with skip_preflight, so a job that must be reversible runs g24 here, on the rows
    # it replays: a lossy override is refused, conditional columns are enforced while writing (review 3).
    from services.reversibility_sources import execute_gate

    reversibility = execute_gate(child_req, (mappings, schema, None, records, len(records)))
    if reversibility is not None and reversibility.get("status") == "block":
        raise HTTPException(status_code=409, detail=str(reversibility.get("message") or "g24_reversibility"))
    # The replay writes without Validate, so it is judged like any run without
    # it: no source column leaves undecided, no column is added unapproved.
    from ..transfer.source_column_coverage import (
        SourceColumnsUnaccounted,
        _stream_live_types,
        refuse_unaccounted_without_validate,
        is_cdc_route,
        refuse_unapproved_add_without_validate,
        replay_source_columns,
    )

    source_columns = replay_source_columns(columns, cdc=is_cdc_route(transfer_req))
    try:
        refuse_unaccounted_without_validate(child_req, source_columns, mappings)
        if dest.kind == "database" and dest.table:
            refuse_unapproved_add_without_validate(
                child_req, source_columns, mappings,
                _stream_live_types(
                    resolve_driver_type(str(dest_cfg.get("type") or dest.format or "")).lower(),
                    dest_cfg, str(dest.table),
                ),
            )
    except SourceColumnsUnaccounted as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    child_job_id = engine._create_pending_job(child_req)
    from services.reversibility_enforce import rekey

    rekey(mappings, child_job_id)  # g24 stamped before the child existed: its tally is the child's (review 4)
    mongo.update_job_status(
        child_job_id,
        "running",
        retry_of=job_id,
        phase="writing",
        message=f"Quarantine replay of job {job_id}",
        operation="quarantine_replay",
        endpoint_refresh=endpoint_resolution,
    )

    try:
        from services.pii_hash_keys import transfer_job_scope

        # The replay digests with the PARENT job's hash_pii key version (retired
        # versions are kept), so remediated rows match the rows the parent
        # wrote; the child job records that version (review B2).
        from services.egress_guard import egress_workspace

        with egress_workspace(replay_workspace), transfer_job_scope(
            child_req,
            child_job_id,
            store=get_mongodb_service,
            version=str((job or {}).get("pii_hash_key_version") or "") or None,
        ):
            rows_written, ddl_log, dest_summary = write_destination_database(
                dest,
                records,
                columns,
                schema,
                mappings,
                validation_mode=transfer_req.validation_mode or "balanced",
                backfill_new_fields=bool(transfer_req.backfill_new_fields),
                write_mode=write_mode,
                conflict_columns=None if parent_appends else (conflict_columns or None),
                # Replay is a keyed upsert of the remediated rows (an insert on an
                # append route). It is never a full-refresh overwrite, and a
                # failure must not replace an object that already landed (R11-001).
                sync_mode=replay_sync_mode,
                protect_landed_object=True,
            )
        rejected = int(dest_summary.get("rejected_rows") or 0)
        # Gate-8 on the child job — Airbyte-class post-write integrity (count +
        # checksum / keyed sample). Upsert into a live table may have extras;
        # sync_mode + reconcile_sample make allow_extra + sample proof honest.
        dest_summary = dict(dest_summary or {})
        dest_summary["sync_mode"] = replay_sync_mode
        dest_summary["source_row_count"] = len(records)
        # C21: the ladder must scope its destination read-back to the
        # replayed keys, not the whole table. Without conflict_columns the
        # scope is empty and a 1-row replay is digested against every row
        # the destination holds — a guaranteed mismatch that stamped
        # "verified" nowhere but reported diverging on a correct write.
        if conflict_columns:
            dest_summary["conflict_columns"] = list(conflict_columns)
        # The writer landed these rows against the live column. Gate-8 must
        # digest that same carrier: a parent mapping that still says INT
        # holds every fractional replay row out of the source digest.
        if dest.kind == "database" and dest.table:
            from ..transfer.replay_reconcile import stamp_live_replay_types

            mappings = stamp_live_replay_types(
                dest_summary,
                mappings,
                resolve_driver_type(str(dest_cfg.get("type") or dest.format or "")).lower(),
                dest_cfg,
                table=str(dest.table),
            )
        # reconcile_sample is operator-facing: records carry the
        # ``__DF_SQL_NULL__`` wire sentinel for the writer, but the sample
        # must show real NULL — the destination holds real NULL too (R4).
        from services.value_serializer import (
            SQL_NULL_SENTINEL as _SQL_NULL,
            unescape_wire_text as _unesc,
        )

        dest_summary["reconcile_sample"] = [
            {
                k: (None if isinstance(v, str) and v == _SQL_NULL else _unesc(v))
                for k, v in rec.items()
            }
            for rec in records[:50]
        ]
        recon: dict[str, Any] = {}
        try:
            from ..transfer.reconcile_step import run_reconciliation

            recon = run_reconciliation(
                endpoint=dest,
                records=records,
                columns=columns,
                rows_written=rows_written,
                writer_checksum=str(
                    dest_summary.get("checksum")
                    or dest_summary.get("active_checksum")
                    or ""
                ),
                dest_summary=dest_summary,
                mappings=mappings,
                source_schema=schema,
                validation_mode=transfer_req.validation_mode or "balanced",
            )
        except Exception as exc:
            logger.warning(
                "quarantine replay Gate-8 failed closed: %s", exc, exc_info=exc
            )
            recon = {
                "passed": False,
                "message": f"Gate-8 reconciliation error: {exc}",
                "phase": "post_write_failed",
            }

        if int(rows_written or 0) == 0 and records:
            # A replay that lands nothing is not a success (QA R2-061).
            status = "failed"
            recon["passed"] = False
            recon["message"] = (
                "Quarantined values were not loaded — replay wrote 0 rows."
            )
        elif recon.get("passed") is not True:
            status = "failed"
        elif rejected > 0:
            status = "completed_with_quarantine"
        else:
            status = "completed"

        gate8_passed = recon.get("passed") is True
        recorded = record_replay(
            durable,
            attempted=details,
            child_rejected=list(dest_summary.get("rejected_details") or []),
            gate8_passed=gate8_passed,
            child_job_id=child_job_id,
            rows_written=int(rows_written or 0),
            rejected=rejected,
            prior=prior_closure,
        )
        compact = compact_replay_closure(recorded)
        stamped_findings = restore_replay_source_cells(
            list(recorded.get("findings") or []),
            source_cell_snaps,
            list(dest_summary.get("rejected_details") or []),
        )
        landed_ids = set(recorded.get("promoted_identities") or [])

        promote_meta: dict[str, Any] = {}
        if gate8_passed and landed_ids:
            try:
                from services.dest_quarantine import mark_dlq_promoted

                qids = [
                    str(d.get("_df_qid") or "")
                    for d in details
                    if isinstance(d, dict)
                    and d.get("_df_qid")
                    and replay_row_identity(d) in landed_ids
                ]
                # Full close without qids: stamp every open dest DLQ row for this job.
                # Partial close without qids: refuse dest stamp rather than mark poison pills.
                failed_ids = set(recorded.get("failed_identities") or [])
                if qids:
                    promote_meta = mark_dlq_promoted(dest, qids=qids, job_id=job_id)
                elif not failed_ids:
                    promote_meta = mark_dlq_promoted(dest, qids=[], job_id=job_id)
                else:
                    promote_meta = {
                        "updated": 0,
                        "skipped": True,
                        "reason": "partial promote needs _df_qid on each finding",
                    }
            except Exception as exc:
                logger.warning(
                    "quarantine replay %s: DLQ promote stamp failed: %s", job_id, exc, exc_info=exc
                )
                promote_meta = {"error": str(exc)[:300]}
        from services.quarantine_dlq import closure_with_promotion_outcome

        compact = closure_with_promotion_outcome(compact, promote_meta, job_id=job_id)
        from services.reversibility_enforce import record_on_success

        child_fields: dict = {"records_processed": rows_written,
                              "destination_summary": {**dest_summary, "dest_dlq_promoted": promote_meta}}
        unchecked = record_on_success(child_job_id, child_fields)  # the replay's own enforcement tally
        if unchecked and status != "failed":
            status, recon = "failed", {**recon, "message": unchecked}
        phase = "completed" if status != "failed" else "failed"
        mongo.update_job_status(
            child_job_id,
            status,
            phase=phase,
            message=(
                recon.get("message")
                if status == "failed"
                else f"Quarantine replay wrote {rows_written} row(s)"
            ),
            records_processed=rows_written,
            progress_pct=100 if status != "failed" else 99,
            rejected_rows=rejected,
            rejected_details=dest_summary.get("rejected_details") or [],
            destination_summary=child_fields["destination_summary"],
            reconciliation=recon,
            ddl_log=ddl_log,
            error=recon.get("message") if status == "failed" else None,
        )
        parent_ds = dict(job.get("destination_summary") or {})
        parent_ds["quarantine_closure"] = compact
        parent_status = str(job.get("status") or "completed_with_quarantine")
        try:
            mongo.update_job_status(
                job_id,
                parent_status,
                quarantine_closure=compact,
                rejected_details=stamped_findings[:2000],
                destination_summary=parent_ds,
            )
        except Exception as exc:
            logger.warning("parent quarantine_closure persist failed: %s", exc, exc_info=exc)
        try:
            from services.audit_log import append_audit_event
            from services.quarantine_dlq import append_dlq_event

            append_dlq_event(
                job_id=job_id,
                action="replay",
                rows=rows_written,
                child_job_id=child_job_id,
                workspace_id=str(job.get("workspace_id") or ""),
                details={
                    "rejected": rejected,
                    "status": status,
                    "gate8_passed": bool(recon.get("passed")),
                    "verdict": compact.get("verdict"),
                    "open_count": compact.get("open_count"),
                },
            )
            append_dlq_event(
                job_id=job_id,
                action="replay_closure",
                rows=int(compact.get("promoted_count") or 0),
                child_job_id=child_job_id,
                workspace_id=str(job.get("workspace_id") or ""),
                details={
                    "verdict": compact.get("verdict"),
                    "open_count": compact.get("open_count"),
                    "promoted_count": compact.get("promoted_count"),
                    "failed_count": compact.get("failed_count"),
                    "gate8_passed": bool(recon.get("passed")),
                    "promoted_identities": list(recorded.get("promoted_identities") or []),
                    "failed_identities": list(recorded.get("failed_identities") or []),
                    "migration_proven": False,
                },
            )
            actor = getattr(getattr(request, "state", None), "user", None)
            append_audit_event(
                action="quarantine.replay",
                resource=f"job:{job_id}",
                actor=str(actor or "system"),
                level="info" if status != "failed" else "error",
                correlation_id=child_job_id,
                details={
                    "parent_job_id": job_id,
                    "child_job_id": child_job_id,
                    "rows_written": rows_written,
                    "rejected": rejected,
                    "status": status,
                    "gate8_passed": bool(recon.get("passed")),
                    "gate8_phase": recon.get("phase"),
                    "verdict": compact.get("verdict"),
                    "open_count": compact.get("open_count"),
                },
            )
        except Exception as exc:
            logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
        return {
            "success": status != "failed",
            "job_id": child_job_id,
            "parent_job_id": job_id,
            "rows_written": rows_written,
            "rejected": rejected,
            "rows_attempted": len(records),
            "status": status,
            "destination_summary": dest_summary,
            "dest_dlq_promoted": promote_meta,
            "reconciliation": recon,
            "stale_refused": stale_refused,
            "endpoint_refresh": endpoint_resolution,
            "quarantine_closure": {
                "verdict": compact.get("verdict"),
                "open_count": compact.get("open_count"),
                "promoted_count": compact.get("promoted_count"),
                "failed_count": compact.get("failed_count"),
                "durable_count": compact.get("durable_count"),
                "next_action": compact.get("next_action") or "",
                "note": compact.get("note") or "",
                "promotion_error": compact.get("promotion_error") or "",
                "migration_proven": False,
            },
        }
    except HTTPException:
        mongo.update_job_status(child_job_id, "failed", phase="failed", message="Quarantine replay failed")
        try:
            from services.audit_log import append_audit_event
            from services.quarantine_dlq import append_dlq_event

            append_dlq_event(
                job_id=job_id,
                action="replay_failed",
                rows=0,
                child_job_id=child_job_id,
                workspace_id=str(job.get("workspace_id") or ""),
            )
            append_audit_event(
                action="quarantine.replay_failed",
                resource=f"job:{job_id}",
                actor="system",
                level="error",
                correlation_id=child_job_id,
                details={"parent_job_id": job_id, "child_job_id": child_job_id},
            )
        except Exception as exc:
            logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
        raise
    except Exception as e:
        mongo.update_job_status(child_job_id, "failed", phase="failed", message=str(e), error=str(e))
        from services.quarantine_dlq import replay_unique_index_failure

        typed_refusal = replay_unique_index_failure(
            e, table=str(dest.table or ""), key_columns=list(conflict_columns)
        )
        try:
            from services.audit_log import append_audit_event
            from services.quarantine_dlq import append_dlq_event

            append_dlq_event(
                job_id=job_id,
                action="replay_failed",
                rows=0,
                child_job_id=child_job_id,
                workspace_id=str(job.get("workspace_id") or ""),
                details={"error": str(e)[:500]},
            )
            append_audit_event(
                action="quarantine.replay_failed",
                resource=f"job:{job_id}",
                actor="system",
                level="error",
                correlation_id=child_job_id,
                details={"parent_job_id": job_id, "error": str(e)[:500]},
            )
        except Exception as exc:
            logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
        if typed_refusal:
            raise HTTPException(status_code=409, detail=typed_refusal) from e
        # A refused replay is a failed run: the job record's words, with a reference.
        raise run_failure_http_exception(
            e, status_code=422, event="connectors.replay_job_quarantine.failed", side="destination", phase="write",
            note=replay_endpoint_note(endpoint_resolution),
        ) from e


@router.get("/{connector_id}")
@off_event_loop
def get_connector(connector_id: str, request: Request):
    """Get a specific connector"""
    try:
        from services.mongodb_service import redact_connector_secrets

        mongo = get_mongodb_service()
        connector = mongo.get_connector(connector_id)

        if not connector:
            raise HTTPException(status_code=404, detail="Connector not found")

        assert_resource_workspace(request, str(connector.get("workspace_id") or ""))
        return redact_connector_secrets(connector)

    except HTTPException:
        raise
    except Exception as e:
        raise safe_http_exception(e, event="connectors.get_connector.failed", public_message="Couldn't load the connection.", status_code=500)


@router.delete("/{connector_id}")
@off_event_loop
def delete_connector(
    connector_id: str,
    request: Request,
    bound_schedules: Annotated[str, Query(max_length=32)] = "",
    acknowledge_schedules: Annotated[str, Query(max_length=8000)] = "",
    repoint_to: Annotated[str, Query(max_length=128)] = "",
):
    """Delete a connector (D432: the saved-connector delete's contract).

    The scheduler resolves a schedule's connector here too, so a connector
    schedules use is refused 409 unless ``bound_schedules`` and
    ``acknowledge_schedules`` say what happens to them, exactly as on
    ``DELETE /connectors/saved/{id}``.
    """
    try:
        mongo = get_mongodb_service()
        connector = mongo.get_connector(connector_id)
        if not connector:
            raise HTTPException(status_code=404, detail="Connector not found")
        workspace = str(connector.get("workspace_id") or "")
        assert_resource_workspace(request, workspace, write=True)
        from types import SimpleNamespace

        from services.connector_delete_guard import delete_via_route

        conn = SimpleNamespace(
            id=connector_id, name=str(connector.get("name") or connector_id),
            type=str(connector.get("type") or connector.get("format") or ""), workspace_id=workspace,
            # A legacy document is addressed by its ObjectId or its UUID; a
            # schedule may hold either, so both are guarded.
            aliases=[str(connector.get(k)) for k in ("_id", "id") if connector.get(k)],
        )
        delete_via_route(
            request, conn, workspace_id=workspace, bound_schedules=bound_schedules,
            acknowledge_schedules=acknowledge_schedules, repoint_to=repoint_to,
            delete=lambda: bool(mongo.delete_connector(connector_id)),
        )
        return {"success": True, "message": "Connector deleted"}

    except HTTPException:
        raise
    except Exception as e:
        raise safe_http_exception(e, event="connectors.delete_connector.failed", public_message="Couldn't delete the connection.", status_code=500)


# ═══════════════════════════════════════════════════════════════════════════════
# FILE UPLOAD & TRANSFER
# ═══════════════════════════════════════════════════════════════════════════════

def _default_sqlite_table(content: bytes, filename: str, read_options):
    """Profile a multi-table SQLite upload's first table and say so in ``read_options``.

    The Source step needs a preview to render the table picker; echoing the
    table in the returned window keeps the run on the table the operator saw.
    """
    if read_options.sheet or read_options.sheet_index >= 0:
        return read_options
    if FileParser.detect_file_type(filename, content) != "sqlite":
        return read_options
    from services.file_parser import list_sqlite_tables

    tables = list_sqlite_tables(content)
    if len(tables) < 2:
        return read_options
    import dataclasses

    return dataclasses.replace(read_options, sheet=str(tables[0]["name"]))


def profile_file_upload(
    content: bytes, filename: str, *, use_ocr: bool = False, read_options=None, file_id: str = "",
) -> dict:
    """Parse, profile and register file bytes — the one Source-step profile.

    ``/connectors/upload`` and journal replay (``/journals/{id}/open``) both
    return this shape, so Map and Validate see the same population either way.
    """
    if read_options is None:
        from services.read_options import parse_read_options_payload

        read_options = parse_read_options_payload("")
    read_options = _default_sqlite_table(content, filename, read_options)
    result = FileParser.parse(
        content,
        filename,
        enable_ocr=use_ocr,
        read_options=read_options,
    )

    if not result.success:
        raise HTTPException(status_code=400, detail=result.error)

    if result.row_count == 0:
        detail = "File contains no records"
        if not read_options.is_default:
            detail += f" through the declared read window ({read_options.describe()})"
        raise HTTPException(status_code=400, detail=detail)

    if not result.columns:
        raise HTTPException(
            status_code=400,
            detail="No columns detected — use CSV/JSON/JSONL with object rows and consistent field names",
        )

    schema = FileParser.infer_schema(result.data, invalid_calendar_votes=True)
    if str(getattr(result, "file_type", "") or "") in {"json", "jsonl"}:
        from services.file_parser import _json_value_kinds_override

        schema = _json_value_kinds_override(schema, list(result.data or [])[:1000])  # DATA-20
    try:
        from services.data_profiler import merge_profiler_schema, profile_dataset

        profile = profile_dataset(
            result.columns, result.data, invalid_calendar_votes=True
        )
        schema = merge_profiler_schema(schema, profile["schema"])
    except Exception:
        profile = None
    if result.file_type == "sqlite" and result.column_meta:
        # A declared schema (SQLite affinity) is the type Execute reads the
        # staged source with; sample digits never override it (QA1 S12).
        schema = {
            **schema,
            **{
                str(c["name"]): str(c["inferred_type"])
                for c in result.column_meta
                if isinstance(c, dict) and c.get("name") and c.get("inferred_type")
            },
        }
    sample_cap = 100
    from services.file_parser import json_safe_cell

    sample = [
        {k: json_safe_cell(v) for k, v in r.items()} if isinstance(r, dict) else r
        for r in result.data[:sample_cap]
    ]

    validation_report = None
    if result.file_type in ("csv", "tsv"):
        import sys
        from pathlib import Path
        _api_root = Path(__file__).resolve().parents[2]
        if str(_api_root) not in sys.path:
            sys.path.insert(0, str(_api_root))
        from services.csv_validator import validate_csv_content
        from services.upload_limits import gunzip_capped

        # Scan the CSV the parser read: a .csv.gz upload is still gzip here, and
        # its header bytes (mtime) could abort the scan with a csv.Error (500).
        scanned = gunzip_capped(content) if content[:2] == b"\x1f\x8b" else content
        validation_report = validate_csv_content(scanned, result.columns, schema)

    from services.pdf_ocr import ocr_dependency_status

    sheets: list[dict] = []
    if result.file_type == "excel":
        from services.excel_parser import list_excel_sheets

        sheets = list_excel_sheets(content)
    elif result.file_type == "sqlite":
        from services.file_parser import list_sqlite_tables

        sheets = list_sqlite_tables(content)

    stored_file_id = file_id
    stored_path = ""
    from services.file_parser import get_file, publish_upload_path, store_upload

    if not stored_file_id:
        try:
            stored = store_upload(filename or "upload.csv", content)
            stored_file_id = str(stored.get("file_id") or "")
            stored_path = str(stored.get("path") or "")
        except Exception:
            stored_file_id = ""
    else:
        record = get_file(stored_file_id)
        stored_path = str((record or {}).get("path") or "")

    return {
        "success": True,
        "filename": filename,
        "file_id": stored_file_id or None,
        # Server path Test opens. Empty when the bytes were not stored under
        # the upload directory — the client must not invent a path.
        "path": publish_upload_path(stored_path) or None,
        "file_type": result.file_type,
        "sheets": sheets,
        "read_options": read_options.to_wire(),
        "row_count": result.row_count,
        "columns": result.columns,
        "schema": schema,
        "sample_data": sample,
        "data": sample,
        "validation": validation_report,
        "profile": profile,
        "ocr_used": bool(result.ocr_used),
        "ocr_page_count": int(result.ocr_page_count or 0),
        "ocr_status": ocr_dependency_status(),
    }



@router.post("/uploads/{file_id}/profile")
def profile_stored_upload(file_id: str) -> dict:
    """Re-profile a stored upload — reopening a job's file source in Studio.

    The same bytes the job read (and Validate scanned) are profiled again and
    keep their ``file_id``, so nothing is re-uploaded and the population is
    identical.
    """
    from pathlib import Path as _Path

    from services.file_parser import get_file

    from services.workspace_filter import bound_allows

    record = get_file(file_id)
    owner = str((record or {}).get("workspace_id") or "")
    if record and owner and not bound_allows(owner):
        # Another workspace's upload reads exactly like a missing one.
        record = None
    path = _Path(str((record or {}).get("path") or ""))
    if not record or not path.is_file():
        raise HTTPException(
            status_code=404,
            detail="The source file of this job is no longer stored. Upload it again to re-run.",
        )
    filename = str(record.get("filename") or path.name)
    profile = profile_file_upload(path.read_bytes(), filename, file_id=file_id)
    profile["filename"] = filename
    return profile


@router.post("/upload")
async def upload_file(
    file: UploadFile = File(...),
    enable_ocr: str = Form("false"),
    read_options_json: str = Form(""),
):
    """Upload and parse a file, through the declared read window if any."""
    from services.read_options import ReadOptionsError, parse_read_options_payload

    try:
        read_options = parse_read_options_payload(read_options_json)
    except ReadOptionsError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    try:
        content = await read_upload(file)
        use_ocr = enable_ocr.lower() in ("true", "1", "yes")
        return profile_file_upload(
            content, file.filename, use_ocr=use_ocr, read_options=read_options,
        )

    except (HTTPException, PayloadTooLarge):
        raise
    except Exception as e:
        raise safe_http_exception(e, event="connectors.upload_file.failed", public_message="Couldn't read the uploaded file.", status_code=500)


@router.post("/transfer")
async def transfer_data(
    background_tasks: BackgroundTasks,
    destination_database: str = Form(...),
    destination_collection: str = Form(...),
    file: UploadFile = File(...),
    connector_id: Optional[str] = Form(None),
    skip_preflight: str = Form("false"),
    dest_type: str = Form("mongodb"),
    dest_host: str = Form(""),
    dest_port: int = Form(0),
    dest_schema: str = Form("public"),
    dest_username: str = Form(""),
    dest_password: str = Form(""),
    dest_connection_string: str = Form(""),
    dest_warehouse: str = Form(""),
    async_mode: str = Form("true"),
    sync_mode: str = Form("full_refresh_overwrite"),
    schema_policy: str = Form("manual_review"),
    validation_mode: str = Form("strict"),
    source_filter_json: str = Form(""),
    priority_column: str = Form(""),
    priority_direction: str = Form("desc"),
    limit: str = Form("0"),
    backfill_new_fields: str = Form("false"),
    stream_contracts_json: str = Form(""),
    mappings_json: str = Form(""),
    data_region: str = Form(""),
    request: Request = None,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    """Universal file transfer — delegates to UniversalTransferEngine."""
    from services.transfer_policy_values import form_policy_value

    # QA r12 bugs 6/7: an unknown word is a 422, not a queued job.
    schema_policy = form_policy_value("schema_policy", schema_policy) or "manual_review"
    validation_mode = form_policy_value("validation_mode", validation_mode) or "strict"
    try:
        from ..transfer.background import run_transfer_async
        from ..transfer.engine import get_transfer_engine
        from ..transfer.models import EndpointConfig, TransferRequest

        workspace_id = resolve_write_workspace(request, workspace_id)

        from connectors.sql_identifiers import unsafe_destination_identifier_reason

        ident_err = unsafe_destination_identifier_reason(dest_type, destination_collection)
        if ident_err:
            raise HTTPException(status_code=400, detail=ident_err)

        content = await read_upload(file)
        src_fmt = FileParser.detect_file_type(file.filename or "upload.csv", content)
        if src_fmt == "unknown":
            src_fmt = "csv"

        from services.row_filter import filter_spec_from_json

        try:
            # Not a filter object is a 400, never "no filter" (review 1 H3).
            source_filter = filter_spec_from_json(source_filter_json)
        except ValueError as exc:
            raise HTTPException(
                status_code=400, detail=f"source_filter_json: {exc}"
            ) from exc

        # The workspace's own region wins over the caller's tag (audit H-4).
        from services.data_residency import job_data_region

        region = job_data_region(
            workspace_id, data_region, host_tenant_id=str(getattr(request.state, "tenant_id", "") or "")
        )
        from services.body_id_ownership import assert_body_ids

        await asyncio.to_thread(assert_body_ids, request, connectors=(connector_id or "",), write=True)  # review 3, body routes
        request_obj = TransferRequest(
            source=EndpointConfig(kind="file", format=src_fmt),
            destination=EndpointConfig(
                kind="database",
                format=dest_type,
                connector_id=connector_id,
                host=dest_host,
                port=dest_port,
                database=destination_database,
                schema=dest_schema,
                collection=destination_collection,
                table=destination_collection,
                username=dest_username,
                password=dest_password,
                connection_string=dest_connection_string,
                warehouse=dest_warehouse,
            ),
            skip_preflight=False,
            source_filename=file.filename or "upload.csv",
            source_content=content,
            sync_mode=sync_mode,
            schema_policy=schema_policy,
            validation_mode=validation_mode,
            source_filter=source_filter,
            priority_column=priority_column,
            priority_direction=priority_direction,
            limit=int(limit) if limit.isdigit() else 0,
            workspace_id=workspace_id,
            data_region=region,
            backfill_new_fields=backfill_new_fields.lower() in ("true", "1", "yes"),
        )
        if stream_contracts_json.strip():
            try:
                import json as _json
                parsed = _json.loads(stream_contracts_json)
                if isinstance(parsed, list):
                    request_obj.stream_contracts = parsed
            except Exception as exc:
                logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
            # QA C3: a query/procedure key on a file transfer cannot run — refuse it
            # rather than store it unread and copy the whole file.
            from services.callable_intake import apply_callable_intake
            from services.procedure_source import ProcedureSourceError

            try:
                apply_callable_intake(request_obj, source_kind="file")
            except ProcedureSourceError as exc:
                raise HTTPException(status_code=422, detail=str(exc)) from exc
        if mappings_json.strip():
            try:
                import json as _json
                parsed = _json.loads(mappings_json)
                if isinstance(parsed, list):
                    request_obj.mappings = parsed
            except Exception as exc:
                logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
        engine = get_transfer_engine()
        job_id = engine._create_pending_job(request_obj)

        if async_mode.lower() in ("true", "1", "yes"):
            background_tasks.add_task(run_transfer_async, job_id, request_obj)
            return {
                "success": True,
                "async": True,
                "job_id": job_id,
                "status": "running",
                "operation": request_obj.operation,
                "source": {"type": "file", "filename": file.filename, "file_type": src_fmt},
            }

        from services.exit_job_guard import refuse_synchronous_run

        refused = refuse_synchronous_run(job_id, request_obj)  # what the background worker checks too
        if refused:
            raise HTTPException(status_code=409, detail=refused)
        result = engine.execute_tracked(request_obj, job_id)
        if not result.success:
            raise HTTPException(status_code=422, detail={"error": result.error, "job_id": result.job_id})

        return {
            "success": True,
            "async": False,
            "job_id": result.job_id,
            "source": {"type": "file", "filename": file.filename, "file_type": src_fmt},
            "destination": result.destination_summary,
            "records_transferred": result.records_transferred,
            "columns": result.columns,
            "ddl_executed": result.ddl_executed,
            "operation": result.operation,
        }
    except (HTTPException, PayloadTooLarge, ResidencyRefused):
        raise
    except Exception as e:
        raise safe_http_exception(e, event="connectors.transfer_data.failed", public_message="The transfer couldn't start.", status_code=500)
