"""Universal transfer API — any source to any destination."""

from __future__ import annotations

import asyncio
import json
import logging
from services.threadpool_handler import off_event_loop
from services.log_redaction import redact_log_text
from services.mapping_proof import mappings_from_request
from services.plan_store_offload import compute_then_commit, run_plan_write
from services.safe_errors import safe_http_exception
from services.secret_fields import public_plan_dict
from services.shape_preflight import ShapePreflightRefused
from services.upload_limits import PayloadTooLarge, read_upload
from typing import Any, Optional

from fastapi import (
    APIRouter,
    BackgroundTasks,
    Body,
    File,
    Form,
    Header,
    HTTPException,
    Request,
    UploadFile,
)
from fastapi.responses import FileResponse, PlainTextResponse, Response
from pydantic import BaseModel, ConfigDict, Field, field_validator
from services.rbac import require_admin_for_endpoints
from services.workspace_access import assert_connector_accessible, resolve_write_workspace, tenant_scope
from services.transfer_policy_values import (
    PolicyFieldsModel,
    canonicalize_policy_fields,
    form_policy_value,
)
from services.value_serializer import cell_to_string

router = APIRouter(prefix="/transfer", tags=["Universal Transfer"])


def _can_access_job(request: Request | None, job: dict) -> bool:
    """Tenant scope (D154) + optional resource-ACL gate for job-scoped sub-resources."""
    if request is None:
        return True
    workspace_id = (job.get("workspace_id") or "").strip()
    actor = _actor_email(request)
    scope = tenant_scope(request)
    if not scope.allows(workspace_id):
        return False
    job_id = str(job.get("_id") or job.get("id") or "").strip()
    if not job_id:
        return True
    try:
        from services.resource_acl import acl_exempt, assert_resource_acl

        assert_resource_acl(
            tenant_id=workspace_id,
            resource_type="job",
            resource_id=job_id,
            principal=actor,
            min_role="viewer",
            is_admin=acl_exempt(scope, workspace_id),
        )
    except PermissionError:
        return False
    except Exception as exc:
        logging.getLogger(__name__).warning("resource ACL check fail-closed: %s", exc)
        return False
    return True


def _public_destination(summary: Any) -> Any:
    """A destination summary without this server's file-system path (SEC-12).

    A file export is named by its ``filename`` and ``download_url``; where it
    sits on the API host is not the caller's business.
    """
    if not isinstance(summary, dict) or not summary.get("download_url"):
        return summary
    return {k: v for k, v in summary.items() if k not in ("path", "export_path")}


def _stamp_job_mapping_artifacts(
    job_id: str,
    *,
    status: str = "pending",
    plan_id: str | None = None,
    plan_payload: dict | None = None,
    mappings: list | None = None,
    destination_format: str = "",
    source_format: str = "",
    source_kind: str = "",
    dest_kind: str = "",
    sync_mode: str = "",
) -> None:
    """Persist mapping_proof (+ plan linkage) on the job for Theater/Jobs deep-link."""
    from services.mapping_proof import mapping_proof_or_build

    from ..services.mongodb_service import get_mongodb_service

    proof = mapping_proof_or_build(
        list(mappings or []),
        existing=(plan_payload or {}).get("mapping_proof") if plan_payload else None,
        destination_db_type=(destination_format or "").lower(),
        source_kind=source_kind or "",
        dest_kind=dest_kind or "",
        sync_mode=sync_mode or "",
        source_db_type=(source_format or "").lower(),
    )
    updates: dict = {}
    if proof:
        updates["mapping_proof"] = proof
    if plan_id:
        updates["plan_id"] = plan_id
        if plan_payload:
            if plan_payload.get("mapping_version") is not None:
                updates["mapping_version"] = plan_payload.get("mapping_version")
            if plan_payload.get("mapping_hash"):
                updates["mapping_hash"] = plan_payload.get("mapping_hash")
    if not updates:
        return
    try:
        mongo = get_mongodb_service()
        job = mongo.get_job(job_id) or {}
        mongo.update_job_status(job_id, job.get("status") or status, **updates)
    except Exception as exc:
        logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)


def _host_tenant_id(request) -> str:
    """The tenant this request's custom domain resolved to (``TenantMiddleware``)."""
    return str(getattr(request.state, "tenant_id", "") or "")


def _job_region(request, workspace_id: str, requested: str = "") -> str:
    """The job's ``data_region`` tag: the workspace's own region wins over the
    caller's (``services.data_residency``, audit H-4)."""
    from services.data_residency import job_data_region

    return job_data_region(workspace_id, requested, host_tenant_id=_host_tenant_id(request))


def _residency_check(request, endpoint, workspace_id: str):
    """403 when the destination is outside the workspace's configured region.

    The region is the workspace tenant's, never the request's; a destination
    whose region cannot be established is refused too. The engine repeats the
    check where every job is created (``services.data_residency``).
    """
    from services.data_residency import addressing_refusal_for, residency_refusal

    # A connection option or extra not on the family's allowlist: 422 naming it
    # (review round 3, H1/H2).
    keyed = addressing_refusal_for(workspace_id, endpoint, host_tenant_id=_host_tenant_id(request))
    if keyed:
        raise HTTPException(status_code=422, detail=keyed)
    refusal = residency_refusal(workspace_id, endpoint, host_tenant_id=_host_tenant_id(request))
    if refusal:
        raise HTTPException(status_code=403, detail=refusal)


def _actor_email(request: Request) -> str:
    return getattr(request.state, "user_email", None) or "anonymous"


def _validated_read_options(raw: dict | str | None) -> dict:
    """Normalize the declared source read window, or 400 with the fix.

    Accepts the JSON body dict and the multipart JSON string. Refusing here
    means an unreadable sheet name is a rejected request, not a job that
    quietly ingests the active sheet instead.
    """
    from services.read_options import ReadOptionsError, parse_read_options_payload

    try:
        return parse_read_options_payload(raw).to_wire()
    except ReadOptionsError as exc:
        raise HTTPException(
            status_code=400, detail=redact_log_text(str(exc))
        ) from exc


def _validated_source_filter(raw: str) -> dict:
    """The form's ``source_filter_json``, or 400 before any job or read.

    Text that is not a filter object used to become "no filter", and every row
    landed under a filter the operator declared (review 1 H3).
    """
    from services.row_filter import filter_spec_from_json

    try:
        return filter_spec_from_json(raw)
    except ValueError as exc:
        raise HTTPException(
            status_code=400, detail=redact_log_text(f"source_filter_json: {exc}")
        ) from exc


def _validated_shape_recipe(raw: dict | str | None) -> dict:
    """Normalize the declared shaping recipe, or 400 with the operation at fault.

    A recipe the engine cannot run must be refused at the door: accepting it here
    would only surface as a failed run after the source has been read.
    """
    from services.shape_models import ShapeError, ShapeRecipe

    payload: Any = raw
    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return {}
        try:
            payload = json.loads(text)
        except ValueError as exc:
            raise safe_http_exception(
                exc,
                event="transfer.shape_recipe.invalid",
                public_message="shape_recipe is not valid JSON.",
                status_code=400,
            ) from exc
    if not payload:
        return {}
    try:
        recipe = ShapeRecipe.parse(payload)
    except ShapeError as exc:
        raise HTTPException(
            status_code=400, detail=redact_log_text(str(exc))
        ) from exc
    if recipe.set_errors:
        raise HTTPException(
            status_code=400,
            detail=redact_log_text(recipe.set_errors[0].message),
        )
    return recipe.to_wire()


def _connector_id_of(endpoint: Any) -> str | None:
    return endpoint if isinstance(endpoint, str) else getattr(endpoint, "connector_id", None)


def _assert_endpoint_connectors(
    request: Request,
    *,
    read: tuple[Any, ...] = (),
    write: tuple[Any, ...] = (),
) -> None:
    """404 / 403 when a named saved connector is outside the caller's tenant scope.

    A ``connector_id`` expands into stored host and credentials, so it is
    authorized against the connector's own workspace before it is resolved;
    a destination also needs write access there.
    """
    for endpoint in read:
        assert_connector_accessible(request, _connector_id_of(endpoint))
    for endpoint in write:
        assert_connector_accessible(request, _connector_id_of(endpoint), write=True)


def _refuse_unavailable_destination(endpoint: Any, workspace_id: str | None) -> None:
    """D276: 422 for a destination this host refuses (on the hosted cloud: SQLite,
    a local DuckDB file, a local Iceberg warehouse/catalog, a file export).

    Before any job exists or any row is read; the engine refuses the same run
    again before it writes, for every path that does not come through here.
    """
    from services.local_file_policy import endpoint_local_destination_refusal

    refusal = endpoint_local_destination_refusal(endpoint, workspace_id)
    if refusal:
        raise HTTPException(status_code=422, detail=refusal)


def _refuse_unavailable_plan_destination(plan_id: str) -> None:
    """:func:`_refuse_unavailable_destination` for a saved plan's destination (Validate)."""
    from services.local_file_policy import (
        local_file_destinations_allowed,
        sqlite_destination_allowed,
    )

    if sqlite_destination_allowed() and local_file_destinations_allowed():
        return
    from services.transfer_plan_store import get_plan

    plan = get_plan(plan_id)
    if plan is not None:
        _refuse_unavailable_destination(plan.destination, None)


class EndpointDTO(BaseModel):
    # Allow Studio flat keys (schema_types, table_exists, …) so EndpointConfig.from_dict
    # can fold them into extra — never silently strip live DDL / existence SSOT.
    model_config = ConfigDict(populate_by_name=True, extra="allow")

    kind: str = Field(..., description="file | database | file_export")
    format: str = Field("", description="csv, json, mongodb, postgresql, snowflake")
    connector_id: Optional[str] = None
    host: str = Field("", max_length=253)
    port: int = Field(0, ge=0, le=65535)
    database: str = Field("", max_length=128)
    db_schema: str = Field("", alias="schema", max_length=128)
    table: str = ""
    collection: str = ""
    username: str = Field("", max_length=128)
    password: str = ""
    connection_string: str = Field("", max_length=4096)
    warehouse: str = ""
    ssl: bool = False
    auth_mode: str = ""
    auth_role: str = ""
    auth_source: str = ""
    api_key: str = ""
    service_account: str = ""
    # Vector / CDC / writer options (content_column, embedding_model, allow_append_only, …).
    extra: dict = Field(
        default_factory=dict,
        description=(
            "Writer options. file_export CSV/TSV: formula_protection = \"off\" (default: "
            "the file is data, byte-exact) | \"prefix\" (text cells starting with = + - @ "
            "tab or CR get a leading ' so a spreadsheet never runs them; numbers are "
            "untouched). file_export and object-store (S3/GCS/ADLS/SFTP) TSV: tsv_null = "
            "\"empty\" (default: SQL NULL is an empty cell) | \"\\\\N\" (the MySQL/PostgreSQL "
            "text convention: NULL is \\N, an empty string an empty cell, a literal \\N text "
            "quoted; Gate-8 and the TSV readers read it back the same way; refused for "
            "non-TSV files). Both are also accepted as top-level destination keys."
        ),
    )

    def writer_options_payload(self) -> dict[str, Any]:
        """This endpoint as the shared writer-option validator reads a destination."""
        return {
            **dict(self.model_extra or {}), "kind": self.kind, "format": self.format,
            "table": self.table or self.collection, "extra": self.extra,
        }


def _checked_destination_dto(value: "EndpointDTO") -> "EndpointDTO":
    """G7: a destination's unknown formula_protection / tsv_null is a 422 (never a source's)."""
    from services.dest_writer_options import validate_dest_writer_options

    validate_dest_writer_options(value.writer_options_payload())
    return value


class AnalyzeRequest(BaseModel):
    source: EndpointDTO
    destination: EndpointDTO
    source_columns: list[str] = Field(default_factory=list)
    source_schema: dict[str, str] = Field(default_factory=dict)

    @field_validator("destination")
    @classmethod
    def _destination_writer_options(cls, value: EndpointDTO) -> EndpointDTO:
        return _checked_destination_dto(value)


class ExecuteTransferRequest(PolicyFieldsModel):
    """JSON body for SDK / GitOps transfers (db→db, no multipart file)."""
    source: EndpointDTO
    destination: EndpointDTO
    mappings: list[dict] = Field(default_factory=list)
    column_types: dict[str, str] = Field(default_factory=dict)
    sync_mode: str = "full_refresh_overwrite"

    @field_validator("sync_mode", mode="before")
    @classmethod
    def _sync_mode_vocabulary(cls, value: Any) -> Any:
        """Same vocabulary as POST /schedules (QA MySQL D13); unknown is a 422."""
        from services.transfer_policy_values import canonical_sync_mode

        return canonical_sync_mode(value) or "full_refresh_overwrite"

    @field_validator("mappings")
    @classmethod
    def _mapping_types_are_types(cls, value: list[dict]) -> list[dict]:
        from services.type_stamp_grammar import validate_mapping_type_stamps

        validate_mapping_type_stamps(value, context="mapping")
        return value
    schema_policy: str = "manual_review"
    validation_mode: str = "strict"
    skip_preflight: bool = False
    async_mode: bool = True
    backfill_new_fields: bool = False
    write_via_staging: bool = False
    source_filter: dict = Field(default_factory=dict)
    # Tabular read window for a file source: sheet, header_row, skip_rows, skip_footer.
    read_options: dict = Field(default_factory=dict)
    priority_column: str = ""
    priority_direction: str = "desc"
    limit: int = Field(default=0, ge=0, le=10_000_000)
    plan_id: Optional[str] = None
    #: The Map session the mapping was checked in (defaults to the plan id): the job takes that evidence only.
    witness_session_id: Optional[str] = Field(default=None, max_length=128)
    stream_contracts: list[dict] = Field(default_factory=list)
    data_region: str = ""
    contract_id: str = ""
    enforce_contract: bool = True
    require_signed_contract: bool = False
    # Reversibility gate (g24): block unless every table can be turned back into the source.
    require_reversibility: bool = False
    # Locale for ambiguous day/month dates: 'DMY' (European/Indian/Australian), 'MDY' (US), or ''.
    date_locale: str = ""
    source_timezone: str = ""

    @field_validator("source_timezone")
    @classmethod
    def _validate_source_timezone(cls, value: str) -> str:
        from services.timezone_policy import validate_source_timezone

        zone, error = validate_source_timezone(value)
        if error:
            raise ValueError(error)
        return zone

    # Locale for ambiguous grouping: 'US' (1,234.56), 'EU' (1.234,56), or ''.
    number_locale: str = ""
    # Delivery guarantee — auto selects dest-owned exactly-once on an eligible
    # CDC route. Pin at_least_once to keep upsert redelivery.
    delivery_guarantee: str = "auto"
    # Validate→Execute ack trail (must match Studio Validate acknowledgments).
    compliance_acknowledged: bool = False
    schema_drift_acknowledged: bool = False
    fk_risk_acknowledged: bool = False
    # Operator approved destination DDL disclosed at Validate (e.g. the
    # unique index an upsert needs on an existing table — D101).
    ddl_changes_acknowledged: bool = False
    # Empty a populated destination from a 0-row source on purpose (D56).
    empty_source_overwrite_acknowledged: bool = False
    # Accept a load far below this route's history (strict volume guard, D82).
    load_volume_acknowledged: bool = False
    session_zone_acknowledged: bool = False
    session_zone_ack_actor: str = ""
    session_zone_ack_reason: str = ""
    acknowledgment_actor: str = ""
    acknowledgment_reason: str = ""
    # Phase C11 — pin Validate Decision Artifact (64-hex content_hash).
    approved_decision_artifact_hash: str = ""
    decision_artifact: dict = Field(default_factory=dict)
    # Map→DDL fingerprint the operator saw pass at Validate. Without it Execute
    # can only re-check its own derived stamps against themselves.
    approved_ddl_identity_hash: str = ""
    # Ordered row-local shaping applied on the read, before mapping.
    shape_recipe: dict = Field(default_factory=dict)
    # The recipe identity Validate approved; a different recipe is refused.
    approved_shape_recipe_hash: str = ""
    # Transform Library provenance — which recipe/version/params produced the
    # shape_recipe. Proof-pack only; the engine executes shape_recipe.
    transform_recipe_id: str = ""
    transform_recipe_version: int = 0
    transform_recipe_version_mode: str = "pin"
    transform_recipe_params: dict = Field(default_factory=dict)
    # Set-graph identity. Empty matches a recipe with no set nodes.
    approved_set_hash: str = ""
    # One row per key (D402): a file overwrite keeps the last row of the key;
    # a route that cannot honour it is a 422, never a run that ignores it.
    dedupe_key: str = Field("", max_length=512)
    dedupe_key_equality: str = ""
    in_file_dedupe: str = ""

    @field_validator("destination")
    @classmethod
    def _destination_writer_options(cls, value: EndpointDTO) -> EndpointDTO:
        return _checked_destination_dto(value)


class MapColumnsRequest(PolicyFieldsModel):
    source_columns: list[str]
    source_schema: dict[str, str] = Field(default_factory=dict)
    target_columns: list[str] = Field(default_factory=list)
    target_schema: dict[str, str] = Field(default_factory=dict)
    # Destination primary key / identity / partition key columns, as the probe
    # read them. Map never proposes an unrelated source onto one (rule 4).
    # Only a hint: with ``destination`` the server reads the keys from the
    # catalog; without it only names that are target columns are kept.
    target_key_columns: list[str] = Field(default_factory=list)
    # The destination table being mapped onto, so its keys come from its own
    # catalog (services.map_key_columns), not from the client's list.
    destination: Optional[EndpointDTO] = None
    validation_mode: str = "balanced"
    file_format: Optional[str] = None
    use_llm: bool = True
    source_samples: dict[str, list[str]] = Field(default_factory=dict)
    destination_db_type: str = ""
    sync_mode: str = ""
    schema_policy: str = "manual_review"
    # None = unknown; True = confirmed on destination; False = will CREATE.
    # Empty target_columns + True must NOT invent identity create-new.
    destination_table_exists: Optional[bool] = None
    # "database"/"warehouse" means source_schema came from introspected DDL, so
    # sample inference must not re-guess DECIMAL(12,2) down to a bare DECIMAL.
    source_kind: str = ""
    # Source engine id ("postgresql", "oracle", "csv"…). Text encoding polarity
    # is a property of the source engine: a Unicode-only source must not be
    # stamped onto a code-page destination carrier.
    source_db_type: str = ""
    # Module 13 — prior operator mappings (user_override / risk contracts) must
    # survive re-map; engine alternatives attach as engine_suggestion only.
    prior_mappings: list[dict] = Field(default_factory=list)
    # The Map session (plan id or the id Map minted): model suggestions are recorded under it.
    witness_session_id: str = Field(default="", max_length=128)
    # Optional job / plan id so N2 AI-egress events are job-scoped in the chain.
    # Studio Map before a job exists leaves this empty; the manifest records
    # resource ``map:unscoped`` rather than inventing a job.
    job_id: str = ""


@router.get("/capabilities")
def transfer_capabilities():
    """All live source → destination combinations + honest platform manifest.

    Sync on purpose: the catalog walk is CPU-bound, so FastAPI runs it in the
    threadpool instead of stalling every other request on the event loop."""
    from ..transfer.connector_capabilities import manifest_summary
    from ..transfer.registry import get_capabilities

    from services.destination_sync_modes import capabilities_destination_sync_modes

    caps = get_capabilities()
    caps["platform"] = manifest_summary()
    # CLM-8: per destination, the sync modes Validate's destination gates allow.
    caps["destination_sync_modes"] = capabilities_destination_sync_modes()
    caps["format_conversion"] = __import__(
        "services.format_converter", fromlist=["conversion_matrix"]
    ).conversion_matrix()
    try:
        from services.llm_mapping import llm_provider_available
        caps["llm_mapping_available"] = llm_provider_available()
    except Exception:
        caps["llm_mapping_available"] = False
    return caps


@router.get("/platform")
async def platform_status():
    """Honest readiness summary for UI and marketing."""
    from ..services.catalog_service import catalog_summary
    from ..transfer.connector_capabilities import manifest_summary

    cat = catalog_summary()
    manifest = manifest_summary()
    try:
        from services.llm_mapping import llm_provider_available
        llm_ready = llm_provider_available()
    except Exception:
        llm_ready = False
    return {
        "catalog_total": cat.get("total", 0),
        "transfer_ready": cat.get("transfer_live", 0),
        "connect_test_only": cat.get("connect_only", 0),
        "roadmap": cat.get("roadmap", 0),
        "live_drivers": manifest.get("transfer_live_drivers", []),
        "live_route_combinations": manifest.get("live_route_combinations", 0),
        "llm_mapping_available": llm_ready,
        "preflight_gates": 9,
        "tagline": "Governed transfers with honest connector readiness",
    }


@router.get("/readiness")
async def transfer_readiness():
    """Per-driver dependency + module wiring check — run after deploy."""
    from ..transfer.readiness import platform_readiness_report
    return platform_readiness_report()


@router.post("/route")
async def analyze_route(body: AnalyzeRequest, request: Request):
    """Score a source → destination route with conversion and driver hints."""
    _assert_endpoint_connectors(request, read=(body.source, body.destination))
    from services.universal_router import analyze_route as score_route

    from ..transfer.adapters import resolve_endpoint
    from ..transfer.models import EndpointConfig

    src = resolve_endpoint(EndpointConfig.from_dict(body.source.kind, body.source.model_dump(by_alias=True)))
    dst = resolve_endpoint(EndpointConfig.from_dict(body.destination.kind, body.destination.model_dump(by_alias=True)))
    src_fmt = src.format or ("csv" if src.kind == "file" else src.format or "")
    dst_fmt = dst.format or ("json" if dst.kind == "file_export" else dst.format or "")
    return score_route(src.kind, src_fmt, dst.kind, dst_fmt)


@router.post("/analyze")
async def analyze_transfer(request: AnalyzeRequest, http_request: Request):
    """Understand source/destination and show auto-creation plan."""
    _assert_endpoint_connectors(http_request, read=(request.source, request.destination))
    from ..transfer.engine import get_transfer_engine
    from ..transfer.models import EndpointConfig

    engine = get_transfer_engine()
    src_data = request.source.model_dump(by_alias=True)
    dst_data = request.destination.model_dump(by_alias=True)
    # It introspects both systems: off the event loop, under the deadline (D321).
    return await _analyze_off_loop(
        lambda: engine.analyze_compatibility(
            EndpointConfig.from_dict(request.source.kind, src_data),
            EndpointConfig.from_dict(request.destination.kind, dst_data),
            source_columns=request.source_columns or None,
            source_schema=request.source_schema or None,
        )
    )


async def _analyze_off_loop(fn: Any) -> Any:
    """Run an analysis that reads customer systems off the event loop (D321)."""
    from ..ai.copilot.tool_deadline import run_off_event_loop

    def _timed_out(message: str) -> Any:
        raise HTTPException(status_code=504, detail=message)

    return await run_off_event_loop("plan_transfer", fn, _timed_out)


@router.post("/introspect")
async def introspect_endpoint_route(request: AnalyzeRequest, http_request: Request):
    """Probe source or destination — list tables/collections, infer schema."""
    _assert_endpoint_connectors(http_request, read=(request.source, request.destination))
    from ..transfer.endpoint_intelligence import introspect_endpoint
    from ..transfer.models import EndpointConfig

    src = EndpointConfig.from_dict(request.source.kind, request.source.model_dump(by_alias=True))
    dst = EndpointConfig.from_dict(request.destination.kind, request.destination.model_dump(by_alias=True))
    # Role-tag so missing-table copy is correct (source ≠ create-on-write).
    src.extra = {**(src.extra or {}), "introspect_purpose": "source", "introspect_strict": True}
    dst.extra = {**(dst.extra or {}), "introspect_purpose": "destination"}

    def _probe() -> dict[str, Any]:
        return {
            "source": introspect_endpoint(src),
            "destination": introspect_endpoint(dst),
        }

    # Snowflake / warehouse introspect is seconds of network. Running it on the
    # event loop freezes /health (nginx 504) while Destination is still open.
    # On the default executor with no deadline, a dozen of them against a
    # silent host took every thread GET /jobs needs (D321): it runs on the
    # connector lane under its own deadline instead, 150 s by default
    # (DATAFLOW_INTROSPECT_DEADLINE_SECONDS): a Snowflake cold start takes one
    # to two minutes and the web waits 180 s, so the server answers first.
    from services.connector_lane import run_connector_route

    from ..ai.copilot.tool_deadline import introspect_deadline_seconds

    def _timed_out(message: str) -> Any:
        raise HTTPException(status_code=504, detail=message)

    return await run_connector_route(
        "introspect_endpoints", _probe, seconds=introspect_deadline_seconds(),
        on_timeout=_timed_out, what="Reading the source and destination schemas",
    )


@router.post("/map")
async def map_columns_route(body: MapColumnsRequest, request: Request):
    """
    Map source columns to destination columns using semantic engine.
    Uses real destination schema when target_columns are provided.
    """
    from services.body_id_ownership import assert_body_ids

    await asyncio.to_thread(assert_body_ids, request, jobs=(str(body.job_id or ""),))  # review 3, body routes
    import sys
    from pathlib import Path

    from ..services.preflight_service import confidence_threshold_for_mode
    _api_root = Path(__file__).resolve().parents[2]
    if str(_api_root) not in sys.path:
        sys.path.insert(0, str(_api_root))
    from services.data_profiler import source_types_are_authoritative
    from services.mapping_pipeline import run_mapping_pipeline

    threshold = confidence_threshold_for_mode(body.validation_mode)
    samples_by_col = body.source_samples or {}
    source_schemas = [
        {
            "name": c,
            "inferred_type": body.source_schema.get(c, "VARCHAR"),
            "samples": [cell_to_string(x) for x in samples_by_col.get(c, [])[:8]],
        }
        for c in body.source_columns
    ]
    # Only a destination type the probe actually read is a declared type. Filling
    # the gap with "VARCHAR" made the mapper compare every DECIMAL/DATE source
    # against a string column nothing declares, so faithful create-new carriers
    # were billed as lossy casts; names-only lets the type kernel project the
    # carrier the run will really CREATE.
    target_schemas = (
        [
            {"name": c, "inferred_type": body.target_schema[c], "samples": []}
            for c in body.target_columns
        ]
        if body.target_columns
        and all(str(body.target_schema.get(c) or "").strip() for c in body.target_columns)
        else None
    )
    from services.key_column_guard import with_key_flags

    # What Map could not read from the destination and fell back from: the
    # answer says so instead of falling back silently (D321 r2).
    # Kept on the request so the probes' (body, request) signature stays put.
    fallbacks: list[dict[str, str]] = []
    request.state.map_probe_fallbacks = fallbacks
    key_columns, key_source = await _map_key_columns(body, request)
    target_schemas = with_key_flags(target_schemas, {"primary_key_columns": key_columns})

    try:
        from services.tracing import get_correlation_id, start_span
    except Exception:
        start_span = None  # type: ignore[assignment]
        get_correlation_id = lambda: ""  # noqa: E731

    span_attrs = {
        "dataflow.phase": "map",
        "dataflow.source_column_count": len(body.source_columns or []),
        "dataflow.target_column_count": len(body.target_columns or []),
        "dataflow.validation_mode": body.validation_mode or "",
        "dataflow.correlation_id": get_correlation_id() if callable(get_correlation_id) else "",
    }
    with (start_span("studio.map", attributes=span_attrs, kind="internal") if start_span is not None else __import__('contextlib').nullcontext()), \
            await _map_oracle_session(body, request):
        result = run_mapping_pipeline(
            body.source_columns,
            body.target_columns or [],
            source_schemas=source_schemas,
            target_schemas=target_schemas,
            file_format=body.file_format,
            confidence_threshold=threshold,
            use_llm=body.use_llm,
            source_samples=body.source_samples or None,
            validation_mode=body.validation_mode,
            destination_db_type=body.destination_db_type or "",
            source_db_type=(body.source_db_type or body.file_format or "").lower(),
            schema_policy=body.schema_policy or "manual_review",
            sync_mode=body.sync_mode or "",
            destination_table_exists=body.destination_table_exists,
            source_types_authoritative=source_types_are_authoritative(
                body.source_kind, body.file_format or ""
            ),
            prior_mappings=list(body.prior_mappings or []),
            job_id=str(body.job_id or "").strip(),
        )
    if body.destination is not None and any(
        isinstance(m.get("engine_suggestion"), dict) and m["engine_suggestion"].get("llm_provider")
        for m in result["mappings"]
    ):
        # The AI decisions ledger reads model suggestions from the server's own record of this answer.
        await asyncio.to_thread(_record_model_suggestions, request, body, result)
    from services.schema_drift_map_review import flag_rename_suggestions

    flag_rename_suggestions(
        result["mappings"],
        source_columns=list(body.source_columns or []),
        target_columns=list(body.target_columns or []),
        schema_policy=body.schema_policy or "manual_review",
        table_exists=body.destination_table_exists,
    )
    nested_fields: list[dict[str, str]] = []
    try:
        from services.json_intelligence import flatten_column_recommendations

        nested_fields = flatten_column_recommendations(body.source_columns)
    except Exception:
        nested_fields = []

    return {
        "mappings": result["mappings"],
        "transforms": result.get("transforms", []),
        "validation": result["validation"],
        "classification": result["classification"],
        "pruned_sources": result.get("pruned_sources", []),
        "agents_used": result.get("agents_used", []),
        "llm": result.get("llm", {}),
        "confidence_threshold": threshold,
        "destination_aware": bool(body.target_columns),
        # Which keys Map protected, and where they came from (catalog or the
        # client's list checked against the target columns).
        "target_key_columns": key_columns,
        "target_key_columns_source": key_source,
        "destination_probe_fallbacks": fallbacks,
        "destination_table_exists": body.destination_table_exists,
        "plan_summary": result.get("plan_summary", {}),
        "mapping_proof": result.get("mapping_proof", {}),
        "shape_contract": result.get("shape_contract", {}),
        "quality_issues": result.get("quality_issues", []),
        # The engine computes these; dropping them here left the Map step
        # showing client-side guesses while the real verdict stayed server-side.
        "coercion_issues": result.get("coercion_issues", []),
        "integrity": result.get("integrity", {}),
        "nested_fields": nested_fields,
        "correlation_id": get_correlation_id(),
    }


def _record_model_suggestions(request: Request, body: MapColumnsRequest, result: dict[str, Any]) -> None:
    from services.mapping_witness_service import destination_identity, record_model_suggestions

    from ..transfer.models import EndpointConfig

    try:
        workspace = resolve_write_workspace(request, request.headers.get("X-Workspace-Id", ""))
        dest = body.destination
        endpoint = EndpointConfig.from_dict(dest.kind, dest.model_dump(by_alias=True))
        record_model_suggestions(workspace_id=workspace, session=body.witness_session_id,
                                 identity=destination_identity(endpoint, workspace),
                                 mappings=list(result["mappings"]), llm=result.get("llm"))
    except Exception as exc:  # noqa: BLE001 - Map answers whatever the evidence store does
        logging.getLogger(__name__).warning("model suggestions not recorded: %s", type(exc).__name__)


def _record_plan_suggestions(request: Request, plan_id: str, result: Any) -> None:
    """Model suggestions from a plan's Map, recorded under the plan (its Map session)."""
    from services.mapping_witness_service import destination_identity, record_model_suggestions
    from services.transfer_plan_store import get_plan

    try:
        mappings = list((result or {}).get("mappings") or []) if isinstance(result, dict) else []
        if not any(isinstance(m.get("engine_suggestion"), dict) and m["engine_suggestion"].get("llm_provider")
                   for m in mappings if isinstance(m, dict)):
            return
        plan = get_plan(plan_id)
        workspace = resolve_write_workspace(request, request.headers.get("X-Workspace-Id", ""))
        record_model_suggestions(workspace_id=workspace, session=plan_id,
                                 identity=destination_identity(dict(getattr(plan, "destination", {}) or {}), workspace),
                                 mappings=mappings, llm=result.get("llm"))
    except Exception as exc:  # noqa: BLE001 - Map answers whatever the evidence store does
        logging.getLogger(__name__).warning("plan model suggestions not recorded: %s", type(exc).__name__)


def _probe_fallback(probe: str, exc: BaseException | None, consequence: str) -> dict[str, str]:
    """One plain-language note for a destination read Map had to do without."""
    from services.connector_lane import ConnectorLaneBusy

    if isinstance(exc, ConnectorLaneBusy):
        why = "this server was busy with other calls to connected systems"
        reason = "busy"
    elif isinstance(exc, TimeoutError):
        why = "the destination did not answer in time"
        reason = "timeout"
    else:
        why = "the destination could not be read"
        reason = "error"
    return {"probe": probe, "reason": reason, "message": f"Map could not check this because {why}: {consequence}"}


def _note_fallback(request: Request, note: dict[str, str]) -> None:
    """Add a probe fallback to the Map answer being built for ``request``."""
    notes = getattr(getattr(request, "state", None), "map_probe_fallbacks", None)
    if isinstance(notes, list):
        notes.append(note)


async def _map_oracle_session(body: MapColumnsRequest, request: Request) -> Any:
    """Map grades an Oracle zone pair on the destination's session, as Validate does.

    Unbound, PostgreSQL TIMESTAMPTZ into a new Oracle table was stamped lossy at
    0.70, under the Map floor Validate then enforced on a session that read back
    UTC. No destination endpoint (or an unopenable one) keeps it unconfirmed.
    """
    from services.oracle_session_scope import is_oracle, oracle_destination_scope

    dest = body.destination
    if not is_oracle(body.destination_db_type) or dest is None or dest.kind != "database":
        return oracle_destination_scope(body.destination_db_type, None)
    _assert_endpoint_connectors(request, read=(dest,))
    from services.secret_config import probe_config_from_endpoint

    from ..transfer.adapters import resolve_endpoint
    from ..transfer.models import EndpointConfig

    from services.map_key_columns import MAP_KEY_PROBE_TIMEOUT_S

    def _scope() -> Any:
        endpoint = resolve_endpoint(EndpointConfig.from_dict(dest.kind, dest.model_dump(by_alias=True)))
        cfg = probe_config_from_endpoint(body.destination_db_type, endpoint)
        return oracle_destination_scope(body.destination_db_type, cfg)

    from services.connector_lane import run_connector_route

    unconfirmed = oracle_destination_scope(body.destination_db_type, None)
    consequence = "the Oracle session's time zone stays unconfirmed, so zone-sensitive pairs are graded without it."

    def _slow(message: str) -> Any:
        raise TimeoutError(message)

    try:
        # A timed-out probe used to stay on the default executor, uncounted (D321).
        return await run_connector_route(
            "map_destination_scope", _scope, seconds=MAP_KEY_PROBE_TIMEOUT_S,
            on_timeout=_slow, what="Checking the destination's Oracle session",
        )
    except Exception as exc:  # noqa: BLE001 - unresolvable, slow or lane full: the pin stays unconfirmed
        _note_fallback(request, _probe_fallback("destination_session", exc, consequence))
        return unconfirmed


async def _map_key_columns(body: MapColumnsRequest, request: Request) -> tuple[list[str], str]:
    """Map's rule-4 keys from the destination catalog, never the client's word alone."""
    from services.map_key_columns import MAP_KEY_PROBE_TIMEOUT_S, resolve_map_key_columns

    catalog = None
    dest = body.destination
    if dest is not None and dest.kind == "database" and (dest.table or dest.collection):
        _assert_endpoint_connectors(request, read=(dest,))
        from ..transfer.endpoint_intelligence import introspect_endpoint
        from ..transfer.models import EndpointConfig

        endpoint = EndpointConfig.from_dict(dest.kind, dest.model_dump(by_alias=True))
        endpoint.extra = {**(endpoint.extra or {}), "introspect_purpose": "destination"}
        from services.connector_lane import run_connector_route

        def _slow(message: str) -> Any:
            raise TimeoutError(message)

        try:
            # On the connector lane: a timed-out read used to stay on the default
            # executor, uncounted, holding a thread GET /jobs needs (D321).
            catalog = await run_connector_route(
                "map_key_columns", lambda: introspect_endpoint(endpoint),
                seconds=MAP_KEY_PROBE_TIMEOUT_S, on_timeout=_slow,
                what="Reading the destination's key columns",
            )
        except Exception as exc:  # an unreadable catalog falls back to the checked list
            logging.getLogger(__name__).warning(
                "Map could not read the destination keys; using checked client keys: %s", exc
            )
            catalog = None
            _note_fallback(request, _probe_fallback(
                "destination_keys", exc,
                "Map protected the key columns you listed that exist in the target, not the "
                "destination's own primary key.",
            ))
    return resolve_map_key_columns(
        body.target_key_columns, target_columns=body.target_columns, catalog=catalog
    )


class CreatePlanRequest(BaseModel):
    name: str = "Transfer plan"
    source: dict = Field(default_factory=dict)
    destination: dict = Field(default_factory=dict)
    source_columns: list[str] = Field(default_factory=list)
    source_schema: dict[str, str] = Field(default_factory=dict)
    target_columns: list[str] = Field(default_factory=list)
    target_schema: dict[str, str] = Field(default_factory=dict)
    row_count_estimate: int = 0
    sample_rows: list[dict] = Field(default_factory=list)
    policies: dict = Field(default_factory=dict)

    @field_validator("policies")
    @classmethod
    def _policy_values_are_known(cls, value):
        # The Studio /run form inherits these when its own field is blank, so
        # an unknown word here would reach Execute unchecked (QA r12 bugs 6/7).
        if not isinstance(value, dict):
            return value
        return canonicalize_policy_fields(value, drop_blank=False)

    @field_validator("destination")
    @classmethod
    def _dest_writer_options(cls, value: Any) -> Any:
        """An unknown formula_protection / tsv_null is a 422 when the plan is saved."""
        from services.dest_writer_options import checked_dest_payload

        return checked_dest_payload(value)


class PlanMapRequest(PolicyFieldsModel):
    validation_mode: str = "balanced"
    use_llm: bool = True
    source_samples: dict[str, list[str]] = Field(default_factory=dict)
    #: Opaque id the caller picks for this Map (stored on the revision as
    #: plan_summary.client_request_id), so a client that gave up waiting can
    #: tell its own Map from someone else's.
    client_request_id: Optional[str] = Field(
        default=None, max_length=64, pattern=r"^[A-Za-z0-9._:-]+$",
    )


class UpdatePlanRequest(BaseModel):
    name: Optional[str] = None
    source: Optional[dict] = None
    destination: Optional[dict] = None
    source_columns: Optional[list[str]] = None
    source_schema: Optional[dict[str, str]] = None
    target_columns: Optional[list[str]] = None
    target_schema: Optional[dict[str, str]] = None
    row_count_estimate: Optional[int] = None
    sample_rows: Optional[list[dict]] = None
    policies: Optional[dict] = None

    @field_validator("policies")
    @classmethod
    def _policy_values_are_known(cls, value):
        # The Studio /run form inherits these when its own field is blank, so
        # an unknown word here would reach Execute unchecked (QA r12 bugs 6/7).
        if not isinstance(value, dict):
            return value
        return canonicalize_policy_fields(value, drop_blank=False)

    @field_validator("destination")
    @classmethod
    def _dest_writer_options(cls, value: Any) -> Any:
        """An unknown formula_protection / tsv_null is a 422 when the plan is saved."""
        from services.dest_writer_options import checked_dest_payload

        return checked_dest_payload(value)


class SyncMappingsRequest(BaseModel):
    mappings: list[dict] = Field(default_factory=list)
    #: Optimistic concurrency (PS-1): the newest revision version the edit
    #: started from. Omitted, the save is appended as a new revision.
    base_version: int | None = Field(
        default=None,
        ge=0,
        description=(
            "The `version` of the newest entry in the plan's `revisions` when this "
            "edit was loaded (0 for a plan with no revisions). It is compared with "
            "the newest revision version only — not with `active_version` and not "
            "with `doc_version`, which also changes on preflight runs, job links and "
            "plan edits. Any other value — older (a newer mapping revision exists) "
            "or ahead of it — is refused with 409 and the current version, and "
            "nothing is saved. Omit it to always append a new revision."
        ),
    )

    @field_validator("mappings")
    @classmethod
    def _mapping_types_are_types(cls, value: list[dict]) -> list[dict]:
        from services.type_stamp_grammar import validate_mapping_type_stamps

        validate_mapping_type_stamps(value, context="mapping")
        return value


@router.get("/plans")
async def list_transfer_plans(limit: int = 50):
    from services.transfer_plan_store import list_plans

    plans = await asyncio.to_thread(list_plans, limit=limit)
    return {
        "plans": [
            {
                "id": p.id,
                "name": p.name,
                "status": p.status,
                "active_version": p.active_version,
                "mapped_count": len(p.active_revision().mappings) if p.active_revision() else 0,
                "updated_at": p.updated_at,
                "job_ids": p.job_ids,
            }
            for p in plans
        ]
    }


@router.post("/plans")
async def create_transfer_plan(body: CreatePlanRequest, request: Request):
    from services.audit_log import append_audit_event
    from services.body_id_ownership import assert_body_ids
    from services.transfer_plan_store import create_plan

    # A plan stores its endpoints' connector ids: they must be the caller's (review 3, Low).
    await asyncio.to_thread(assert_body_ids, request, connectors=tuple(
        str((side or {}).get("connector_id") or "") for side in (body.source, body.destination)
    ))

    def _create() -> dict:
        plan = create_plan(body.model_dump())
        append_audit_event(
            action="transfer_plan.created",
            resource=f"plan/{plan.id}",
            details={"name": plan.name, "source_columns": len(plan.source_columns)},
        )
        return {"plan": public_plan_dict(plan)}

    # A plan write can wait on the store lock: off the loop, on the plan-write pool.
    return await run_plan_write(_create)


@router.get("/plans/{plan_id}")
async def get_transfer_plan(plan_id: str):
    from services.transfer_plan_store import get_plan

    plan = await asyncio.to_thread(get_plan, plan_id)
    if not plan:
        raise HTTPException(status_code=404, detail="Plan not found")
    return {"plan": public_plan_dict(plan)}


@router.patch("/plans/{plan_id}")
async def update_transfer_plan(plan_id: str, body: UpdatePlanRequest):
    from services.transfer_plan_service import patch_plan

    try:
        plan = await run_plan_write(patch_plan, plan_id, body.model_dump(exclude_none=True))
        return {"plan": public_plan_dict(plan)}
    except ValueError as e:
        raise safe_http_exception(
            e,
            event="transfer.plan_update.errored",
            public_message="Could not update transfer plan.",
            status_code=404,
        ) from e


async def _link_job_to_plan(plan_id: str, job_id: str) -> None:
    """Record a created run on its plan — best effort.

    The pending job already holds the idempotency key and the destination, so
    a failure here must not fail the request (that would orphan the job and
    turn the caller's retry into a 409 duplicate). The run does not need the
    link, so any failure — a busy or unreadable store, a full or read-only
    disk, a lock file it may not open — is logged and skipped. The log names
    the error class and the ids only: the error text can carry store paths.
    """
    from services.transfer_plan_store import (
        PlanStoreBusy,
        PlanStoreLockUnavailable,
        PlanStoreReentry,
        PlanStoreUnreadable,
        attach_job,
    )

    try:
        await run_plan_write(attach_job, plan_id, job_id, status="running")
    except Exception as exc:  # noqa: BLE001 - the job exists; the link is optional
        # Disk and store refusals are expected operating conditions; anything
        # else is a bug and keeps its traceback in the log (never the client).
        expected = isinstance(
            exc,
            (OSError, PlanStoreBusy, PlanStoreUnreadable, PlanStoreLockUnavailable, PlanStoreReentry),
        )
        logging.getLogger(__name__).warning(
            "Run %s started but was not linked to plan %s: %s",
            job_id,
            plan_id,
            type(exc).__name__,
            exc_info=None if expected else exc,
        )


def _plan_version_conflict(exc: Any, message: str) -> HTTPException:
    """409 for a revision based on anything but the plan's newest one."""
    return HTTPException(
        status_code=409,
        detail={
            "code": "plan_version_conflict",
            "message": message,
            "base_version": exc.base_version,
            "current_version": exc.current_version,
            "compared": getattr(exc, "compared", "head"),
        },
    )


@router.post("/plans/{plan_id}/mappings")
async def sync_transfer_plan_mappings(plan_id: str, body: SyncMappingsRequest):
    """Save edited mappings as a new plan revision.

    With ``base_version``, a save based on an older revision than the plan now
    holds answers 409 with ``current_version`` instead of replacing it.
    """
    from services.transfer_plan_service import sync_plan_mappings
    from services.transfer_plan_store import PlanVersionConflict

    try:
        plan = await run_plan_write(
            sync_plan_mappings, plan_id, body.mappings, base_version=body.base_version
        )
        return {"plan": public_plan_dict(plan)}
    except PlanVersionConflict as e:
        raise _plan_version_conflict(
            e, "A newer mapping revision exists than the one this edit was based on. "
            "Reload the plan and re-apply the edit."
        ) from e
    except ValueError as e:
        raise safe_http_exception(
            e,
            event="transfer.plan_mappings.errored",
            public_message="Could not update transfer mappings.",
            status_code=404,
        ) from e


@router.post("/plans/{plan_id}/map")
async def map_transfer_plan(plan_id: str, body: PlanMapRequest, request: Request):
    from services.transfer_plan_service import run_plan_mapping
    from services.transfer_plan_store import PlanVersionConflict

    try:
        # The pipeline on the default executor; its plan write (which can wait
        # on the store lock) on the plan-write pool.
        result = await compute_then_commit(
            run_plan_mapping,
            plan_id,
            validation_mode=body.validation_mode,
            use_llm=body.use_llm,
            source_samples=body.source_samples or None,
            client_request_id=body.client_request_id,
        )
        await asyncio.to_thread(_record_plan_suggestions, request, plan_id, result)
        return result
    except PlanVersionConflict as e:
        raise _plan_version_conflict(
            e, "The plan changed while Map ran (a newer mapping revision was saved, or a "
            "revision approved or reverted), so its result was not stored. Reload the plan "
            "and run Map again."
        ) from e
    except ValueError as e:
        raise safe_http_exception(
            e,
            event="transfer.plan_map.errored",
            public_message="Could not map transfer plan.",
            status_code=404,
        ) from e


class PlanPreflightRequest(BaseModel):
    """Operator attestations posted with a persisted-plan preflight run.

    Validate is where a PII/drift/FK risk is accepted, so this transport must
    carry the attestation — a body-less call cannot clear a compliance gate.
    """

    compliance_acknowledged: bool = False
    schema_drift_acknowledged: bool = False
    fk_risk_acknowledged: bool = False
    # Operator approved destination DDL disclosed at Validate (D101).
    ddl_changes_acknowledged: bool = False
    acknowledgment_actor: str = ""
    acknowledgment_reason: str = ""
    # Approved pre-load transform recipe. Execute shapes rows on the read, so the
    # gates have to judge the transformed image, not the raw source.
    shape_recipe: dict[str, Any] | None = None
    # The pinned library recipe (D400). Validate compiles this version against
    # the plan's source columns, as Execute will run it.
    transform_recipe_id: str = ""
    transform_recipe_version: int = 0
    transform_recipe_version_mode: str = "pin"
    transform_recipe_params: dict[str, Any] | None = None
    # Studio Validate of a stored 1M-row upload must not occupy the HTTP
    # worker. When true the handler returns 202 and GET /preflight polls.
    async_run: bool = False


@router.get("/plans/{plan_id}/preflight")
async def get_plan_preflight(plan_id: str, run_id: str = ""):
    from services.plan_preflight_job import get_plan_preflight_job

    job = await asyncio.to_thread(get_plan_preflight_job, plan_id, run_id)
    if job is None:
        raise HTTPException(status_code=404, detail="No Validate run for this plan")
    return job


@router.post("/plans/{plan_id}/preflight")
async def preflight_transfer_plan(
    plan_id: str,
    body: PlanPreflightRequest | None = None,
):
    from fastapi.responses import JSONResponse

    from services.acknowledgment_contract import (
        AcknowledgmentRefused,
        resolve_acknowledgments,
    )
    from services.plan_preflight_job import start_plan_preflight_job
    from services.transfer_plan_service import run_plan_preflight

    payload = body or PlanPreflightRequest()
    await asyncio.to_thread(_refuse_unavailable_plan_destination, plan_id)
    try:
        ack = resolve_acknowledgments(
            compliance=payload.compliance_acknowledged,
            schema_drift=payload.schema_drift_acknowledged,
            fk_risk=payload.fk_risk_acknowledged,
            ddl_changes=payload.ddl_changes_acknowledged,
            actor=payload.acknowledgment_actor,
            reason=payload.acknowledgment_reason,
        )
    except AcknowledgmentRefused as e:
        raise HTTPException(
            status_code=400, detail=redact_log_text(str(e))
        ) from e
    from services.transform_binding import compile_plan_recipe

    try:
        await asyncio.to_thread(compile_plan_recipe, plan_id, payload)
    except ValueError as e:
        raise HTTPException(status_code=422, detail=redact_log_text(str(e))) from e

    if payload.async_run:
        job = await asyncio.to_thread(
            start_plan_preflight_job,
            plan_id,
            acknowledgments=ack,
            shape_recipe=payload.shape_recipe,
        )
        return JSONResponse(status_code=202, content=job)

    try:
        # Even the sync path leaves the event loop — /health must answer while
        # a warehouse probe or file walk runs.
        # The gates on the default executor; the run record (and the
        # acknowledgments) wait for the store lock on the plan-write pool.
        return await compute_then_commit(
            run_plan_preflight,
            plan_id,
            acknowledgments=ack,
            shape_recipe=payload.shape_recipe,
        )
    except ShapePreflightRefused as e:
        raise HTTPException(
            status_code=400, detail=redact_log_text(str(e))
        ) from e
    except ValueError as e:
        raise safe_http_exception(
            e,
            event="transfer.plan_preflight.errored",
            public_message="Could not run transfer preflight.",
            status_code=400,
        ) from e


@router.post("/plans/{plan_id}/approve")
async def approve_transfer_plan(
    plan_id: str, version: Optional[int] = None, expected_version: Optional[int] = None
):
    """Approve a mapping revision (default: the active one).

    ``expected_version`` is the revision the caller checked (Validate's
    ``mapping_version``): when another revision has become active since, the
    approval is refused with 409 ``plan_version_conflict`` (``compared:
    "active"``) instead of approving something that was never checked.
    """
    from services.transfer_plan_service import approve_plan
    from services.transfer_plan_store import PlanVersionConflict, UnknownPlanVersion

    try:
        plan = await run_plan_write(approve_plan, plan_id, version, expected_version=expected_version)
        return {"plan": public_plan_dict(plan)}
    except PlanVersionConflict as e:
        raise _plan_version_conflict(
            e, "A different mapping revision is active than the one Validate checked. Review "
            "the latest revision and run Validate again before approving."
        ) from e
    except UnknownPlanVersion as e:
        have = (
            f"Its mapping revisions are {e.versions[0]} to {e.versions[-1]}."
            if e.versions
            else "It has no mapping revision yet: run Map or save mappings first."
        )
        raise HTTPException(
            status_code=400,
            detail={
                "code": "unknown_plan_version",
                "message": f"This plan has no mapping revision {e.version}. {have}",
                "version": e.version,
            },
        ) from e
    except ValueError as e:
        raise safe_http_exception(
            e,
            event="transfer.plan_approve.errored",
            public_message="Could not approve transfer plan.",
            status_code=404,
        ) from e


@router.get("/plans/{plan_id}/run-payload")
async def transfer_plan_run_payload(plan_id: str):
    """Immutable mapping contract for execution — use with POST /transfer/run."""
    from services.transfer_plan_service import build_run_payload

    try:
        payload = await asyncio.to_thread(build_run_payload, plan_id)
    except ValueError as e:
        raise safe_http_exception(
            e,
            event="transfer.plan_run_payload.errored",
            public_message="Could not build transfer run payload.",
            status_code=400,
        ) from e
    # A plan never returns raw endpoint credentials (SEC-4).
    from services.secret_config import mask_secrets_in_text
    from services.secret_fields import mask_secret_tree

    for side in ("source", "destination"):
        payload[side] = mask_secret_tree(payload.get(side) or {}, mask_url=mask_secrets_in_text)
    return payload


@router.post("/analyze-file")
async def analyze_file_transfer(
    file: UploadFile = File(...),
    dest_kind: str = Form("database"),
    dest_format: str = Form("mongodb"),
    dest_database: str = Form("test_db"),
    dest_table: str = Form(""),
    dest_collection: str = Form(""),
):
    """Analyze uploaded file against chosen destination — returns DDL plan."""
    from ..transfer.adapters import parse_file_route_sample
    from ..transfer.engine import get_transfer_engine
    from ..transfer.models import EndpointConfig

    content = await read_upload(file)
    from ..services.file_parser import FileParser
    src_fmt = FileParser.detect_file_type(file.filename or "upload.csv", content)
    if src_fmt == "unknown":
        src_fmt = "csv"
    try:
        columns, schema, row_count = parse_file_route_sample(content, file.filename or "upload.csv")
    except PayloadTooLarge:
        raise
    except ValueError as exc:
        raise safe_http_exception(
            exc,
            event="transfer.file_sample.invalid",
            public_message="Could not parse the uploaded file sample.",
            status_code=400,
        ) from exc
    dest = EndpointConfig(
        kind=dest_kind,
        format=dest_format,
        database=dest_database,
        table=dest_table,
        collection=dest_collection or (file.filename.rsplit(".", 1)[0] if file.filename else "import"),
    )
    source = EndpointConfig(kind="file", format=src_fmt)
    plan = await _analyze_off_loop(
        lambda: get_transfer_engine().analyze_compatibility(
            source,
            dest,
            source_columns=columns,
            source_schema=schema,
        )
    )
    plan["row_count_estimate"] = row_count
    stored_file_id = ""
    try:
        from services.file_parser import store_upload

        stored = store_upload(file.filename or "upload.csv", content)
        stored_file_id = str(stored.get("file_id") or "")
    except Exception:
        stored_file_id = ""
    if stored_file_id:
        plan["file_id"] = stored_file_id
    return plan


@router.post("/execute")
async def execute_transfer_json(
    body: ExecuteTransferRequest,
    background_tasks: BackgroundTasks,
    request: Request = None,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
    idempotency_key: str = Header(default="", alias="Idempotency-Key"),
):
    """JSON transfer execute for SDK/GitOps — Form upload remains on POST /transfer/run."""
    from services.cdc_exactly_once import (
        ExactlyOnceRouteError,
        dest_allow_append_only,
        route_declares_log_position,
        route_has_cdc_pk,
        select_route_delivery,
    )
    from services.execution_engine_contract import DeliveryGuaranteeError
    from services.procedure_source import is_callable_source
    from ..transfer.background import run_transfer_async
    from ..transfer.engine import DuplicateTransferSubmission, get_transfer_engine
    from ..transfer.models import EndpointConfig, TransferRequest, endpoint_to_dict

    src_preview = EndpointConfig.from_dict(
        body.source.kind, body.source.model_dump(by_alias=True)
    )
    dst_preview = EndpointConfig.from_dict(
        body.destination.kind, body.destination.model_dump(by_alias=True)
    )
    # QA C3: the one intake every route shares. One stream contract's CALL/SELECT
    # becomes the endpoint's, and a mode this run cannot honour is a 422 here.
    # Without it, a one-contract query copied the whole source.table, and an
    # unknown word was a 500 from the first is_callable_source below.
    from services.callable_intake import apply_callable_intake
    from services.procedure_source import ProcedureSourceError

    try:
        body.stream_contracts = list(
            apply_callable_intake(src_preview, list(body.stream_contracts or [])) or []
        )
    except ProcedureSourceError as exc:
        raise HTTPException(status_code=422, detail=redact_log_text(str(exc))) from exc
    try:
        # auto is the product default. select_route_delivery keeps an explicit
        # pin and resolves auto. assert_requested_cdc_delivery rejects auto,
        # which 400s every JSON execute that omits the field.
        select_route_delivery(
            body.delivery_guarantee,
            sync_mode=body.sync_mode or "",
            dest_type=str(getattr(dst_preview, "format", "") or ""),
            source_type=str(getattr(src_preview, "format", "") or ""),
            has_primary_key=route_has_cdc_pk(body.stream_contracts),
            has_lsn_column=route_declares_log_position(body.stream_contracts),
            allow_append_only=dest_allow_append_only(dst_preview),
            callable_source=is_callable_source(src_preview),
            dest_cfg=endpoint_to_dict(dst_preview),
        )
    except (DeliveryGuaranteeError, ExactlyOnceRouteError) as exc:
        raise HTTPException(
            status_code=400, detail=redact_log_text(str(exc))
        ) from exc

    workspace_id = resolve_write_workspace(request, workspace_id)
    _assert_endpoint_connectors(request, read=(body.source,), write=(body.destination,))
    _refuse_unavailable_destination(body.destination, workspace_id)
    # Same door as POST /schedules: an upsert with no resolvable key is a 422
    # here, not a job that the sync-contract gate refuses (MySQL D13 review).
    from services.upsert_key_door import assert_upsert_key_resolvable

    # The key probe may read the source catalog (bounded 8 s): off the event loop.
    await asyncio.to_thread(
        assert_upsert_key_resolvable,
        sync_mode=body.sync_mode,
        stream_contracts=body.stream_contracts,
        destination_extra=dict(body.destination.extra or {}),
        source_connector_id=str(body.source.connector_id or ""),
        source_table=str(body.source.table or body.source.collection or ""),
        source_schema=str(body.source.db_schema or ""),
        source_database=str(body.source.database or ""),
        source_type=str(getattr(src_preview, "format", "") or body.source.format or ""),
        callable_source=is_callable_source(src_preview),
    )
    src = src_preview
    dst = dst_preview
    require_admin_for_endpoints(request, workspace_id, src, dst)
    region = _job_region(request, workspace_id, body.data_region or "")
    request_obj = TransferRequest(
        source=src,
        destination=dst,
        source_timezone=body.source_timezone or "",
        mappings=list(body.mappings or []),
        column_types=dict(body.column_types or {}),
        # Public execute never honors client skip_preflight (enterprise fail-closed).
        skip_preflight=False,
        sync_mode=body.sync_mode or "full_refresh_overwrite",
        # Only a declared policy is operator intent (create-new DDL gate).
        **(
            {"schema_policy": body.schema_policy}
            if "schema_policy" in body.model_fields_set and body.schema_policy
            else {}
        ),
        schema_policy_declared="schema_policy" in body.model_fields_set
        and bool(body.schema_policy),
        validation_mode=body.validation_mode or "strict",
        source_filter=dict(body.source_filter or {}),
        read_options=_validated_read_options(body.read_options),
        priority_column=body.priority_column or "",
        priority_direction=body.priority_direction or "desc",
        limit=int(body.limit or 0),
        workspace_id=workspace_id,
        data_region=region,
        backfill_new_fields=bool(body.backfill_new_fields),
        write_via_staging=bool(body.write_via_staging),
        stream_contracts=list(body.stream_contracts or []),
        contract_id=body.contract_id or "",
        enforce_contract=bool(body.enforce_contract),
        require_signed_contract=bool(body.require_signed_contract),
        require_reversibility=bool(body.require_reversibility),
        date_locale=body.date_locale,
        number_locale=body.number_locale,
        triggered_by=_actor_email(request),
        idempotency_key=idempotency_key,
        delivery_guarantee=body.delivery_guarantee or "auto",
        compliance_acknowledged=bool(body.compliance_acknowledged),
        schema_drift_acknowledged=bool(body.schema_drift_acknowledged),
        fk_risk_acknowledged=bool(body.fk_risk_acknowledged),
        ddl_changes_acknowledged=bool(body.ddl_changes_acknowledged),
        empty_source_overwrite_acknowledged=bool(
            body.empty_source_overwrite_acknowledged
        ),
        load_volume_acknowledged=bool(body.load_volume_acknowledged),
        session_zone_acknowledged=bool(body.session_zone_acknowledged),
        session_zone_ack_actor=str(body.session_zone_ack_actor or ""),
        session_zone_ack_reason=str(body.session_zone_ack_reason or ""),
        acknowledgment_actor=str(body.acknowledgment_actor or "").strip(),
        acknowledgment_reason=str(body.acknowledgment_reason or "").strip(),
        approved_decision_artifact_hash=str(
            body.approved_decision_artifact_hash or ""
        ).strip(),
        approved_ddl_identity_hash=str(body.approved_ddl_identity_hash or "").strip(),
        decision_artifact=dict(body.decision_artifact or {}),
        shape_recipe=_validated_shape_recipe(body.shape_recipe),
        approved_shape_recipe_hash=str(
            body.approved_shape_recipe_hash or ""
        ).strip(),
        transform_recipe_id=str(body.transform_recipe_id or "").strip(),
        transform_recipe_version=int(body.transform_recipe_version or 0),
        transform_recipe_version_mode=str(
            body.transform_recipe_version_mode or "pin"
        ).strip().lower()
        or "pin",
        transform_recipe_params=dict(body.transform_recipe_params or {}),
        approved_set_hash=str(body.approved_set_hash or "").strip(),
    )
    from services.batch_progress import effective_backfill_new_fields

    # Only the operator's toggle and the policy persist on the request. A
    # create_new stamp in the mappings is not folded in here: it says "the table
    # did not exist" for the run that wrote it, and a schedule replaying it
    # against the table that run created would silently ADD COLUMN. Execute
    # derives that part from the live destination.
    request_obj.backfill_new_fields = effective_backfill_new_fields(
        backfill_new_fields=request_obj.backfill_new_fields,
        schema_policy=request_obj.schema_policy,
    )
    from services.body_id_ownership import assert_body_ids as _assert_body_ids

    # The plan and recipe a run uses must be the caller's (review 3, body routes).
    await asyncio.to_thread(_assert_body_ids, request, plans=(str(body.plan_id or ""),), recipes=(str(body.transform_recipe_id or ""),))
    if body.plan_id and str(body.plan_id).strip():
        from services.transfer_plan_service import merge_plan_into_run
        try:
            payload = await run_plan_write(
                merge_plan_into_run,
                str(body.plan_id).strip(),
                request_mappings=list(request_obj.mappings or []),
                request_column_types=dict(request_obj.column_types or {}),
            )
            if not request_obj.mappings:
                request_obj.mappings = payload.get("mappings") or []
                request_obj.column_types = payload.get("column_types") or {}
            plan_payload = payload
        except ValueError as e:
            raise safe_http_exception(
                e,
                event="transfer.plan_execute.errored",
                public_message="Could not prepare transfer execution.",
                status_code=400,
            ) from e
    else:
        plan_payload = None

    from services.execute_dedupe import apply_execute_dedupe, resolve_plan_dedupe
    from services.planned_dedupe import PlannedDedupeUnresolved, inherit_omitted_dedupe

    plan_policies = (plan_payload or {}).get("policies") or {}
    try:
        run_key, run_equality, _inherited_mode = inherit_omitted_dedupe(
            source_connector_id=str(body.source.connector_id or ""),
            source_table=str(body.source.table or body.source.collection or ""),
            dest_connector_id=str(body.destination.connector_id or ""),
            dest_table=str(body.destination.table or body.destination.collection or ""),
            source_kind=str(body.source.kind or ""),
            source_format=str(body.source.format or ""),
            sync_mode=str(body.sync_mode or ""),
            dedupe_key=body.dedupe_key,
            dedupe_key_equality=body.dedupe_key_equality,
            plan_policies=plan_policies if isinstance(plan_policies, dict) else {},
        )
        dedupe_options = resolve_plan_dedupe(
            plan_policies if isinstance(plan_policies, dict) else {},
            dedupe_key=run_key, dedupe_key_equality=run_equality,
            in_file_dedupe=body.in_file_dedupe,
        )
        dedupe_disclosure = await asyncio.to_thread(
            apply_execute_dedupe, request_obj, **dedupe_options, workspace_id=workspace_id,
        )
    except (ValueError, PlannedDedupeUnresolved) as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    from services.dedupe_postwrite import billed_scan_opt_in_refusal

    opt_in_refusal = billed_scan_opt_in_refusal(request_obj)
    if opt_in_refusal:
        raise HTTPException(status_code=422, detail=opt_in_refusal)
    _residency_check(request, dst, workspace_id)
    from services.body_id_ownership import assert_body_ids

    # Another workspace's contract answers like a missing one (review 3, Low).
    await asyncio.to_thread(assert_body_ids, request, contracts=(body.contract_id or "",))
    from src.transfer.contract_engine import stamp_request_contract

    plan_policies = (plan_payload or {}).get("policies") if plan_payload else {}
    try:
        stamp_request_contract(
            request_obj,
            explicit_id=body.contract_id or "",
            explicit_require=bool(body.require_signed_contract),
            policies=plan_policies if isinstance(plan_policies, dict) else {},
        )
        from services.reversibility_sources import stamp_plan_requirement

        stamp_plan_requirement(request_obj, plan_policies if isinstance(plan_policies, dict) else {})
    except ValueError as exc:
        raise safe_http_exception(
            exc,
            event="transfer.plan_execute.errored",
            public_message="Could not validate the transfer request contract.",
            status_code=400,
        ) from exc
    from services.validate_approvals import assert_execute_approved

    # SEC-APPROVAL-1 P1/P2: a validated plan runs only under its Validate's approval.
    await asyncio.to_thread(assert_execute_approved, request_obj, plan_id=str(body.plan_id or "").strip())
    request_obj.witness_session_id = str(body.witness_session_id or body.plan_id or "").strip()
    from services.transform_binding import compile_transfer_recipe

    try:
        compile_transfer_recipe(request_obj)
    except ValueError as exc:
        raise safe_http_exception(
            exc,
            event="transfer.recipe_compile.refused",
            public_message="Could not compile the saved transform recipe.",
            status_code=400,
        ) from exc
    engine = get_transfer_engine()
    try:
        job_id = engine._create_pending_job(request_obj)
    except DuplicateTransferSubmission as exc:
        # A conflict, not a server error. Answer with 409 and the in-flight job
        # so the caller can follow it instead of starting a second writer.
        raise HTTPException(
            status_code=409,
            detail={
                "error": "duplicate_transfer",
                "message": redact_log_text(str(exc)),
                "existing_job_id": exc.existing_job_id,
                "existing_status": exc.existing_status,
                "existing_created_at": exc.existing_created_at,
            },
        ) from exc
    except ValueError as exc:
        raise safe_http_exception(
            exc,
            event="transfer.job_create.invalid",
            public_message="Could not create transfer job.",
            status_code=400,
        ) from exc
    except Exception as exc:
        raise safe_http_exception(
            exc,
            event="transfer.job_create.errored",
            public_message="Could not create transfer job.",
            status_code=500,
        ) from exc

    try:
        from services.audit_log import actor_from_request, append_audit_event
        append_audit_event(
            action="transfer.execute",
            resource=f"/transfer/{job_id}",
            actor=actor_from_request(request),
            level="info",
            details={
                "source_format": src.format,
                "dest_format": dst.format,
                "sync_mode": request_obj.sync_mode,
                "workspace_id": workspace_id,
                "async": bool(body.async_mode),
            },
        )
    except Exception as exc:
        logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)

    if body.plan_id and str(body.plan_id).strip():
        await _link_job_to_plan(str(body.plan_id).strip(), job_id)

    _stamp_job_mapping_artifacts(
        job_id,
        plan_id=str(body.plan_id).strip() if body.plan_id else None,
        plan_payload=plan_payload,
        mappings=mappings_from_request(request_obj),
        destination_format=dst.format or "",
        source_format=src.format or "",
        source_kind=src.kind or "",
        dest_kind=dst.kind or "",
        sync_mode=request_obj.sync_mode or "",
    )

    if body.async_mode:
        from services.worker_fleet import fleet_enabled

        queued = fleet_enabled()
        background_tasks.add_task(run_transfer_async, job_id, request_obj)
        return {
            "success": True,
            "async": True,
            "job_id": job_id,
            "status": "queued" if queued else "running",
            "operation": request_obj.operation,
            "message": (
                "Transfer queued for Worker fleet — stream progress at /connectors/jobs/{job_id}/stream"
                if queued
                else "Transfer started — stream progress at /connectors/jobs/{job_id}/stream"
            ),
            **({"dedupe": dedupe_disclosure} if dedupe_disclosure else {}),
        }

    from services.exit_job_guard import refuse_synchronous_run

    refused = refuse_synchronous_run(job_id, request_obj)  # what the background worker checks too
    if refused:
        raise HTTPException(status_code=409, detail=refused)
    result = engine.execute_tracked(request_obj, job_id)
    if not result.success:
        raise HTTPException(status_code=422, detail={
            "error": result.error,
            "operation": result.operation,
            "job_id": result.job_id,
            "error_details": result.error_details,
        })
    return {
        "success": True,
        "async": False,
        "job_id": result.job_id,
        "operation": result.operation,
        "records_transferred": result.records_transferred,
        "elapsed_seconds": result.elapsed_seconds,
        "records_per_second": result.records_per_second,
        "source": result.source_summary,
        "destination": _public_destination(result.destination_summary),
        "reconciliation": result.reconciliation,
        "explanation": getattr(result, "explanation", "") or "",
        "mapping_proof": getattr(result, "mapping_proof", None) or {},
        "row_accounting": getattr(result, "row_accounting", None) or {},
        **({"dedupe": dedupe_disclosure} if dedupe_disclosure else {}),
    }


def incomplete_transfer_run_detail(*, has_source: bool, has_destination: bool) -> str:
    """Why POST /transfer/run must not start, or ``""`` when it may.

    An empty form used to create a job on the form defaults (source file,
    MongoDB ``test_db``). A destination with no source did the same (D374).
    A file with no explicit destination is still the upload form: the caller
    supplied a source.
    """
    if has_source:
        return ""
    if has_destination:
        return (
            "Name a source. This request has a destination and no source, "
            "so no job was started."
        )
    return (
        "Name a source and a destination. This request has neither, "
        "so no job was started."
    )


#: Database formats whose source is a file named by its path, with no host.
_PATH_DATABASE_FORMATS = frozenset({"sqlite", "sqlite3", "duckdb"})


def incomplete_source_detail(*, kind: str, fmt: str, has_file: bool, has_connection: bool, database: str) -> str:
    """Why a named-but-partial source must not start, or ``""`` (D374 edge).

    A table or collection name alone is not a source: with no file, no stored
    upload and no connection the run fell back to the form's defaults (a file
    source with no file) and created a job that failed "File wasn't found".
    """
    kind = (kind or "").strip().lower()
    if has_connection or has_file:
        return ""
    if kind == "file":
        return (
            "Upload a file, or name a source connector or connection. This request "
            "names a source table but no file and no connection, so no job was started."
        )
    if kind == "database" and not (
        str(fmt or "").strip().lower() in _PATH_DATABASE_FORMATS and str(database or "").strip()
    ):
        return (
            "Name a source connector, or the source's host or connection string. This "
            "request names a source table but no connection, so no job was started."
        )
    return ""


@router.post("/run")
async def run_universal_transfer(
    background_tasks: BackgroundTasks,
    file: UploadFile = File(None),
    source_kind: str = Form("file"),
    source_format: str = Form(""),
    dest_kind: str = Form("database"),
    dest_format: str = Form("mongodb"),
    dest_database: str = Form("test_db"),
    dest_schema: str = Form(""),
    dest_table: str = Form(""),
    dest_collection: str = Form(""),
    dest_connector_id: Optional[str] = Form(None),
    dest_host: str = Form(""),
    dest_port: int = Form(0),
    dest_username: str = Form(""),
    dest_password: str = Form(""),
    dest_connection_string: str = Form(""),
    dest_output_path: str = Form(""),
    dest_warehouse: str = Form(""),
    dest_auth_source: str = Form(""),
    source_connector_id: Optional[str] = Form(None),
    source_host: str = Form(""),
    source_port: int = Form(0),
    source_username: str = Form(""),
    source_password: str = Form(""),
    source_database: str = Form(""),
    source_schema: str = Form(""),
    source_table: str = Form(""),
    source_collection: str = Form(""),
    source_connection_string: str = Form(""),
    source_auth_source: str = Form(""),
    skip_preflight: str = Form("false"),
    async_mode: str = Form("true"),
    mappings_json: str = Form(""),
    plan_id: Optional[str] = Form(None),
    witness_session_id: str = Form(""),
    sync_mode: str = Form("full_refresh_append"),
    schema_policy: str = Form("manual_review"),
    validation_mode: str = Form("balanced"),
    source_filter_json: str = Form(""),
    read_options_json: str = Form(""),
    shape_recipe_json: str = Form(""),
    approved_shape_recipe_hash: str = Form(""),
    transform_recipe_id: str = Form(""),
    transform_recipe_version: str = Form("0"),
    transform_recipe_version_mode: str = Form("pin"),
    transform_recipe_params_json: str = Form(""),
    approved_set_hash: str = Form(""),
    priority_column: str = Form(""),
    priority_direction: str = Form("desc"),
    limit: str = Form("0"),
    backfill_new_fields: str = Form("false"),
    write_via_staging: str = Form("false"),
    enable_ocr: str = Form("false"),
    dest_extra_json: str = Form(""),
    source_extra_json: str = Form(""),
    source_file_id: str = Form(""),
    stream_contracts_json: str = Form(""),
    source_read_mode: str = Form(""),
    source_query: str = Form(""),
    procedure_call: str = Form(""),
    procedure_params: str = Form(""),
    data_region: str = Form(""),
    date_locale: str = Form(""),
    number_locale: str = Form(""),
    delivery_guarantee: str = Form("auto"),
    compliance_acknowledged: str = Form("false"),
    schema_drift_acknowledged: str = Form("false"),
    fk_risk_acknowledged: str = Form("false"),
    ddl_changes_acknowledged: str = Form("false"),
    # Studio declares its schema policy; the create-new DDL gate applies to it.
    schema_policy_declared: str = Form("false"),
    acknowledgment_actor: str = Form(""),
    acknowledgment_reason: str = Form(""),
    approved_decision_artifact_hash: str = Form(""),
    approved_ddl_identity_hash: str = Form(""),
    decision_artifact_json: str = Form(""),
    contract_id: str = Form(""),
    require_signed_contract: str = Form("false"),
    require_reversibility: str = Form("false"),
    risk_acceptance: str = Form(""),
    risk_acceptance_json: str = Form(""),
    dedupe_key: str = Form(""),
    dedupe_key_equality: str = Form(""),
    in_file_dedupe: str = Form(""),
    request: Request = None,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
    idempotency_key: str = Header(default="", alias="Idempotency-Key"),
):
    """
    Execute universal transfer: file/db → db/file/warehouse.
    Auto-creates tables, collections, and typed schemas.

    ``risk_acceptance`` (alias ``risk_acceptance_json``) is a JSON-encoded
    ``{approved_by, reason, execution_policy, on_cast_failure?, columns?}``:
    the same acceptance MCP ``start_transfer`` takes. It signs a
    continue-policy Risk Contract on the mapped columns that need one, so rows
    that fail to cast are quarantined and the valid rows load (QA r12 D2).
    """
    supplied_source = any(
        (
            file is not None and bool(getattr(file, "filename", None)),
            str(source_connector_id or "").strip(),
            str(source_host or "").strip(),
            str(source_connection_string or "").strip(),
            str(source_table or "").strip(),
            str(source_collection or "").strip(),
            str(source_database or "").strip(),
            str(source_file_id or "").strip(),
        )
    )
    supplied_dest = any(
        (
            str(dest_connector_id or "").strip(),
            str(dest_host or "").strip(),
            str(dest_connection_string or "").strip(),
            str(dest_table or "").strip(),
            str(dest_collection or "").strip(),
            str(dest_output_path or "").strip(),
        )
    )
    if detail := incomplete_transfer_run_detail(
        has_source=supplied_source, has_destination=supplied_dest
    ):
        # Form defaults (source file, mongodb test_db) are not an operator choice.
        # A destination with no source used to run on those defaults (D374).
        raise HTTPException(status_code=422, detail=detail)
    from services.execution_engine_contract import (
        DeliveryGuaranteeError,
        assert_delivery_guarantee_allowed,
    )
    from ..transfer.background import run_transfer_async
    from ..transfer.engine import DuplicateTransferSubmission, get_transfer_engine
    from ..transfer.models import EndpointConfig, TransferRequest

    # QA r12 D2: parse and shape-check the acceptance before anything runs.
    from services.risk_acceptance import (
        parse_risk_acceptance_form,
        sign_request_risk_acceptance,
    )

    try:
        if risk_acceptance.strip() and risk_acceptance_json.strip() and (
            risk_acceptance.strip() != risk_acceptance_json.strip()
        ):
            raise ValueError(
                "Send risk_acceptance or risk_acceptance_json, not two different values."
            )
        form_risk_acceptance = parse_risk_acceptance_form(
            risk_acceptance or risk_acceptance_json
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    # Same 422 as the JSON routes; blank still means "inherit the plan".
    validation_mode = form_policy_value("validation_mode", validation_mode)
    schema_policy = form_policy_value("schema_policy", schema_policy)
    if (sync_mode or "").strip():
        # One sync-mode vocabulary with POST /schedules (QA MySQL D13).
        sync_mode = form_policy_value("sync_mode", sync_mode)
    try:
        assert_delivery_guarantee_allowed(delivery_guarantee)
    except DeliveryGuaranteeError as exc:
        raise HTTPException(
            status_code=400, detail=redact_log_text(str(exc))
        ) from exc

    workspace_id = resolve_write_workspace(request, workspace_id)
    _assert_endpoint_connectors(
        request,
        read=tuple(c for c in (source_connector_id,) if c),
        write=tuple(c for c in (dest_connector_id,) if c),
    )
    dest_extra: dict = {}
    if dest_extra_json.strip():
        try:
            import json as _json
            parsed = _json.loads(dest_extra_json)
            if isinstance(parsed, dict):
                dest_extra = parsed
        except Exception:
            dest_extra = {}
    from services.dest_writer_options import refuse_invalid_dest_writer_options

    # An unknown formula_protection / tsv_null (or \\N on a non-TSV file) is the
    # request's fault: 422 now, not at run time.
    refuse_invalid_dest_writer_options({
        "kind": dest_kind, "format": dest_format, "table": dest_table or dest_collection,
        "file_format": dest_extra.get("file_format", ""), "extra": dest_extra,
    })
    from services.target_name_legacy import legacy_field_policy_refusal

    _policy_err = legacy_field_policy_refusal(dest_extra)
    if _policy_err:  # G11: a typo must not silently read as "no acknowledgement"
        raise HTTPException(status_code=422, detail=_policy_err)

    _refuse_unavailable_destination(
        {
            "kind": dest_kind,
            "format": dest_format,
            "connector_id": dest_connector_id,
            "connection_string": dest_connection_string,
            "database": dest_database,
            "warehouse": dest_warehouse,
            "extra": dest_extra,
        },
        workspace_id,
    )

    src_fmt = source_format
    if source_kind == "file" and file:
        content = await read_upload(file)
        filename = file.filename or "upload.csv"
        if not src_fmt:
            from ..services.file_parser import FileParser
            src_fmt = FileParser.detect_file_type(filename, content)
            if src_fmt == "unknown":
                src_fmt = "csv"
    else:
        content = b""
        filename = ""

    use_ocr = enable_ocr.lower() in ("true", "1", "yes")
    source_extra: dict = {}
    if use_ocr:
        source_extra["enable_ocr"] = True
    if source_extra_json.strip():
        try:
            import json as _json
            parsed = _json.loads(source_extra_json)
            if isinstance(parsed, dict):
                source_extra.update(parsed)
        except Exception as exc:
            logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
    # QA C3 / MySQL D9: a query/procedure source is resolved from every accepted
    # placement (form fields, source_extra_json, one stream contract) in one
    # place, or refused — never silently dropped for a whole-table copy.
    form_contracts: list | None = None
    if stream_contracts_json.strip():
        try:
            import json as _json

            loaded = _json.loads(stream_contracts_json)
        except ValueError as exc:
            raise HTTPException(
                status_code=422, detail="stream_contracts_json is not valid JSON."
            ) from exc
        if not isinstance(loaded, list):
            raise HTTPException(
                status_code=422, detail="stream_contracts_json must be a JSON list."
            )
        form_contracts = loaded
    from types import SimpleNamespace

    from services.callable_intake import apply_callable_intake
    from services.procedure_source import ProcedureSourceError

    # The same intake as /transfer/execute, schedules and preflight. The form
    # route adds its own query/procedure form fields.
    staged_source = SimpleNamespace(kind=source_kind, extra=source_extra)
    try:
        form_contracts = apply_callable_intake(
            staged_source,
            form_contracts,
            form={
                "source_read_mode": source_read_mode,
                "source_query": source_query,
                "procedure_call": procedure_call,
                "procedure_params": procedure_params,
            },
        )
    except ProcedureSourceError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    source_extra = staged_source.extra
    stored_file_id = (source_file_id or "").strip() or str(source_extra.get("file_id") or "").strip()
    if stored_file_id:
        source_extra["file_id"] = stored_file_id
        if not content:
            from services.file_parser import get_file

            stored = get_file(stored_file_id)
            if stored:
                filename = filename or str(stored.get("filename") or "upload.csv")
                if not src_fmt:
                    src_fmt = str(stored.get("format") or "")
    if partial := incomplete_source_detail(
        kind=source_kind,
        fmt=src_fmt,
        has_file=bool(getattr(file, "filename", None)) or bool(stored_file_id),
        has_connection=any(
            str(v or "").strip() for v in (source_connector_id, source_host, source_connection_string)
        ),
        database=source_database,
    ):
        raise HTTPException(status_code=422, detail=partial)
    source = EndpointConfig(
        kind=source_kind,
        format=src_fmt,
        connector_id=source_connector_id,
        host=source_host,
        port=source_port,
        username=source_username,
        password=source_password,
        database=source_database,
        schema=source_schema,
        table=source_table,
        collection=source_collection,
        connection_string=source_connection_string,
        auth_source=source_auth_source,
        extra=source_extra,
    )
    destination = EndpointConfig(
        kind=dest_kind,
        format=dest_format,
        connector_id=dest_connector_id,
        host=dest_host,
        port=dest_port,
        database=dest_database,
        schema=dest_schema,
        table=dest_table,
        collection=dest_collection,
        username=dest_username,
        password=dest_password,
        connection_string=dest_connection_string,
        output_path=dest_output_path,
        warehouse=dest_warehouse,
        auth_source=dest_auth_source,
        extra=dest_extra,
    )
    require_admin_for_endpoints(request, workspace_id, source, destination)

    source_filter = _validated_source_filter(source_filter_json)

    region = _job_region(request, workspace_id, data_region)
    request_obj = TransferRequest(
        source=source,
        destination=destination,
        skip_preflight=False,
        source_filename=filename,
        source_content=content,
        sync_mode=sync_mode,
        schema_policy=schema_policy,
        validation_mode=validation_mode,
        source_filter=source_filter,
        read_options=_validated_read_options(read_options_json),
        shape_recipe=_validated_shape_recipe(shape_recipe_json),
        approved_shape_recipe_hash=(approved_shape_recipe_hash or "").strip(),
        transform_recipe_id=(transform_recipe_id or "").strip(),
        transform_recipe_version=int(transform_recipe_version or 0),
        transform_recipe_version_mode=(transform_recipe_version_mode or "pin")
        .strip()
        .lower()
        or "pin",
        transform_recipe_params=_validated_shape_recipe(transform_recipe_params_json)
        if (transform_recipe_params_json or "").strip()
        else {},
        approved_set_hash=(approved_set_hash or "").strip(),
        priority_column=priority_column,
        priority_direction=priority_direction,
        limit=int(limit) if limit.isdigit() else 0,
        workspace_id=workspace_id,
        data_region=region,
        backfill_new_fields=backfill_new_fields.lower() in ("true", "1", "yes"),
        write_via_staging=write_via_staging.lower() in ("true", "1", "yes"),
        date_locale=date_locale,
        number_locale=number_locale,
        triggered_by=_actor_email(request),
        idempotency_key=idempotency_key,
        delivery_guarantee=delivery_guarantee or "auto",
        compliance_acknowledged=compliance_acknowledged.lower() in ("true", "1", "yes"),
        schema_drift_acknowledged=schema_drift_acknowledged.lower() in ("true", "1", "yes"),
        fk_risk_acknowledged=fk_risk_acknowledged.lower() in ("true", "1", "yes"),
        ddl_changes_acknowledged=ddl_changes_acknowledged.lower() in ("true", "1", "yes"),
        schema_policy_declared=schema_policy_declared.lower() in ("true", "1", "yes"),
        acknowledgment_actor=(acknowledgment_actor or "").strip() or _actor_email(request),
        acknowledgment_reason=(acknowledgment_reason or "").strip(),
        approved_decision_artifact_hash=(approved_decision_artifact_hash or "").strip(),
        approved_ddl_identity_hash=(approved_ddl_identity_hash or "").strip(),
    )
    if decision_artifact_json.strip():
        try:
            import json as _json

            parsed_art = _json.loads(decision_artifact_json)
            if isinstance(parsed_art, dict):
                request_obj.decision_artifact = parsed_art
        except Exception as exc:
            logging.getLogger(__name__).warning(
                "decision_artifact_json parse failed: %s", exc, exc_info=exc
            )
    # Explicit form fields win over stored plan policies (plan used to force
    # validation_mode=strict and re-block encoding after Studio quarantine).
    form_validation_mode = (validation_mode or "").strip()
    form_sync_mode = (sync_mode or "").strip()
    form_schema_policy = (schema_policy or "").strip()
    form_write_via_staging = write_via_staging.lower() in ("true", "1", "yes")
    plan_payload = None
    plan_policies: dict = {}

    if plan_id and plan_id.strip():
        from services.transfer_plan_service import merge_plan_into_run

        # Parse request mappings first so an empty draft plan can recover from Studio state.
        form_mappings: list = []
        if mappings_json.strip():
            try:
                import json as _json
                parsed_early = _json.loads(mappings_json)
                if isinstance(parsed_early, list):
                    form_mappings = parsed_early
                    request_obj.mappings = parsed_early
            except Exception as exc:
                logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
        try:
            payload = await run_plan_write(
                merge_plan_into_run,
                plan_id.strip(),
                request_mappings=form_mappings,
                request_column_types=dict(request_obj.column_types or {}),
            )
            plan_payload = payload
            if not form_mappings:
                request_obj.mappings = payload["mappings"]
                request_obj.column_types = payload.get("column_types") or {}
            policies = payload.get("policies") or {}
            if isinstance(policies, dict):
                plan_policies = policies
            if not form_sync_mode:
                request_obj.sync_mode = policies.get("sync_mode", request_obj.sync_mode)
            if not form_schema_policy:
                request_obj.schema_policy = policies.get("schema_policy", request_obj.schema_policy)
            if not form_validation_mode:
                request_obj.validation_mode = policies.get("validation_mode", request_obj.validation_mode)
            if policies.get("backfill_new_fields") and not request_obj.backfill_new_fields:
                request_obj.backfill_new_fields = True
            if policies.get("write_via_staging") and not form_write_via_staging:
                request_obj.write_via_staging = True
            if not date_locale:
                request_obj.date_locale = policies.get("date_locale", request_obj.date_locale)
            if not number_locale:
                request_obj.number_locale = policies.get("number_locale", request_obj.number_locale)
            if not stream_contracts_json.strip():
                plan_contracts = payload.get("stream_contracts") or policies.get("stream_contracts")
                if isinstance(plan_contracts, list) and plan_contracts:
                    request_obj.stream_contracts = plan_contracts
            from services.procedure_source import merge_callable_source_extra

            request_obj.source.extra = merge_callable_source_extra(
                request_obj.source.extra,
                payload.get("source") or {},
            )
            plan_src = payload.get("source") or {}
            plan_fid = str(
                plan_src.get("file_id")
                or (plan_src.get("extra") or {}).get("file_id")
                or ""
            ).strip()
            if plan_fid:
                request_obj.source.extra = {
                    **(request_obj.source.extra or {}),
                    "file_id": plan_fid,
                }
        except ValueError as e:
            raise safe_http_exception(
                e,
                event="transfer.plan_execute.errored",
                public_message="Could not prepare transfer execution.",
                status_code=400,
            ) from e
    if mappings_json.strip() and not (plan_id and plan_id.strip()):
        try:
            import json as _json
            parsed = _json.loads(mappings_json)
            if isinstance(parsed, list):
                request_obj.mappings = parsed
        except Exception as exc:
            logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)
    elif mappings_json.strip() and plan_id and plan_id.strip():
        # Form mappings already applied above; keep explicit form wins.
        pass
    if form_validation_mode:
        request_obj.validation_mode = form_validation_mode
    if form_sync_mode:
        request_obj.sync_mode = form_sync_mode
    if form_schema_policy:
        request_obj.schema_policy = form_schema_policy
    if form_write_via_staging:
        request_obj.write_via_staging = True
    # propagate_* implies additive columns even when the toggle was left off.
    from services.batch_progress import effective_backfill_new_fields

    request_obj.backfill_new_fields = effective_backfill_new_fields(
        backfill_new_fields=request_obj.backfill_new_fields,
        schema_policy=request_obj.schema_policy,
    )
    if form_contracts is not None:
        request_obj.stream_contracts = form_contracts

    _residency_check(request, destination, workspace_id)

    if form_risk_acceptance and not request_obj.mappings:
        # The engine builds the file mapping after this point. Refusing here
        # made a leading-zero column that needs no contract fail the run
        # before that mapping existed (D319).
        logging.getLogger(__name__).warning(
            "risk_acceptance was not applied: this run has no mappings yet"
        )
    elif form_risk_acceptance:
        try:
            signed_columns = sign_request_risk_acceptance(
                request_obj,
                form_risk_acceptance,
                no_mappings_hint=(
                    "risk_acceptance signs the mapped columns, and this run has "
                    "none: send mappings_json (or a plan_id whose plan has "
                    "mappings) with the column's target type."
                ),
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if not signed_columns:
            logging.getLogger(__name__).warning(
                "risk_acceptance signed nothing: no mapped column needs a Risk Contract"
            )

    from services.body_id_ownership import assert_body_ids
    from src.transfer.contract_engine import stamp_request_contract

    await asyncio.to_thread(assert_body_ids, request, contracts=(contract_id,))  # review 3, Low
    try:
        stamp_request_contract(
            request_obj,
            explicit_id=contract_id,
            explicit_require=require_signed_contract.lower() in ("true", "1", "yes"),
            policies=plan_policies,
        )
        from services.reversibility_sources import stamp_plan_requirement

        if require_reversibility.strip().lower() in ("true", "1", "yes", "on"):
            request_obj.require_reversibility = True
        stamp_plan_requirement(request_obj, plan_policies if isinstance(plan_policies, dict) else {})
    except ValueError as exc:
        raise safe_http_exception(
            exc,
            event="transfer.plan_execute.errored",
            public_message="Could not validate the transfer request contract.",
            status_code=400,
        ) from exc
    from services.validate_approvals import assert_execute_approved

    # SEC-APPROVAL-1 P1/P2: a validated plan runs only under its Validate's approval.
    await asyncio.to_thread(assert_execute_approved, request_obj, plan_id=(plan_id or "").strip())
    request_obj.witness_session_id = (witness_session_id or plan_id or "").strip()
    from services.transform_binding import compile_transfer_recipe

    try:
        compile_transfer_recipe(request_obj)
    except ValueError as exc:
        raise safe_http_exception(
            exc,
            event="transfer.recipe_compile.refused",
            public_message="Could not compile the saved transform recipe.",
            status_code=400,
        ) from exc
    from services.execute_dedupe import apply_execute_dedupe, resolve_plan_dedupe
    from services.planned_dedupe import PlannedDedupeUnresolved, inherit_omitted_dedupe

    try:  # D402: the form's key, or the plan's remembered key when no plan_id policy
        run_key, run_equality, _inherited_mode = inherit_omitted_dedupe(
            source_connector_id=str(source_connector_id or ""),
            source_table=str(source_table or source_collection or ""),
            dest_connector_id=str(dest_connector_id or ""),
            dest_table=str(dest_table or dest_collection or ""),
            source_kind=str(source_kind or ""),
            source_format=str(source_format or ""),
            sync_mode=str(request_obj.sync_mode or sync_mode or ""),
            dedupe_key=dedupe_key,
            dedupe_key_equality=dedupe_key_equality,
            plan_policies=plan_policies if isinstance(plan_policies, dict) else {},
        )
        dedupe_options = resolve_plan_dedupe(
            plan_policies, dedupe_key=run_key,
            dedupe_key_equality=run_equality, in_file_dedupe=in_file_dedupe,
        )
        dedupe_disclosure = await asyncio.to_thread(
            apply_execute_dedupe, request_obj, **dedupe_options, workspace_id=workspace_id,
        )
    except (ValueError, PlannedDedupeUnresolved) as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    engine = get_transfer_engine()
    try:
        job_id = engine._create_pending_job(request_obj)
    except DuplicateTransferSubmission as exc:
        raise HTTPException(
            status_code=409,
            detail={
                "error": "duplicate_transfer",
                "message": redact_log_text(str(exc)),
                "existing_job_id": exc.existing_job_id,
                "existing_status": exc.existing_status,
                "existing_created_at": exc.existing_created_at,
            },
        ) from exc
    except ValueError as exc:
        raise safe_http_exception(
            exc,
            event="transfer.job_create.invalid",
            public_message="Could not create transfer job.",
            status_code=400,
        ) from exc
    except Exception as exc:
        raise safe_http_exception(
            exc,
            event="transfer.job_create.errored",
            public_message="Could not create transfer job.",
            status_code=500,
        ) from exc

    try:
        from services.audit_log import actor_from_request, append_audit_event

        append_audit_event(
            action="transfer.run",
            resource=f"/transfer/{job_id}",
            actor=actor_from_request(request),
            level="info",
            details={
                "source_format": source_format,
                "dest_format": dest_format,
                "sync_mode": sync_mode,
                "workspace_id": workspace_id,
                "async": async_mode.lower() in ("true", "1", "yes"),
            },
        )
    except Exception as exc:
        logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)

    if plan_id and plan_id.strip():
        await _link_job_to_plan(plan_id.strip(), job_id)

    _stamp_job_mapping_artifacts(
        job_id,
        plan_id=plan_id.strip() if plan_id and plan_id.strip() else None,
        plan_payload=plan_payload,
        mappings=mappings_from_request(request_obj),
        destination_format=dest_format or "",
        source_format=source_format or "",
        source_kind=source_kind or "",
        dest_kind=dest_kind or "",
        sync_mode=request_obj.sync_mode or "",
    )

    if async_mode.lower() in ("true", "1", "yes"):
        from services.worker_fleet import fleet_enabled

        queued = fleet_enabled()
        background_tasks.add_task(run_transfer_async, job_id, request_obj)
        return {
            "success": True,
            "async": True,
            "job_id": job_id,
            "status": "queued" if queued else "running",
            "operation": request_obj.operation,
            "message": (
                "Transfer queued for Worker fleet — stream progress at /connectors/jobs/{job_id}/stream"
                if queued
                else "Transfer started — stream progress at /connectors/jobs/{job_id}/stream"
            ),
            **({"dedupe": dedupe_disclosure} if dedupe_disclosure else {}),
        }

    from services.exit_job_guard import refuse_synchronous_run

    refused = refuse_synchronous_run(job_id, request_obj)  # what the background worker checks too
    if refused:
        raise HTTPException(status_code=409, detail=refused)
    result = engine.execute_tracked(request_obj, job_id)
    if not result.success:
        raise HTTPException(status_code=422, detail={
            "error": result.error,
            "operation": result.operation,
            "job_id": result.job_id,
            "error_details": result.error_details,
        })
    return {
        "success": True,
        "async": False,
        "job_id": result.job_id,
        "operation": result.operation,
        "records_transferred": result.records_transferred,
        "elapsed_seconds": result.elapsed_seconds,
        "records_per_second": result.records_per_second,
        "peak_memory_bytes": result.peak_memory_bytes,
        "source": result.source_summary,
        "destination": _public_destination(result.destination_summary),
        "destination_summary": _public_destination(result.destination_summary),
        "ddl_executed": result.ddl_executed,
        "columns": result.columns,
        "validation_plan": result.validation_plan,
        "payload_shape": result.payload_shape,
        "reconciliation": result.reconciliation,
        "explanation": result.explanation,
        "mapping_proof": result.mapping_proof or {},
        "row_accounting": getattr(result, "row_accounting", None) or {},
        **({"dedupe": dedupe_disclosure} if dedupe_disclosure else {}),
    }


@router.get("/{job_id}/explanation")
@off_event_loop  # the job ACL check reads the shared control-plane store
def get_transfer_explanation(job_id: str, request: Request):
    """Return the human-readable pipeline explanation for a transfer job."""
    from ..services.mongodb_service import get_mongodb_service

    try:
        mongo = get_mongodb_service()
        job = mongo.get_job(job_id)
    except Exception as e:
        raise safe_http_exception(
            e,
            event="transfer.job_lookup.errored",
            public_message="Could not load job.",
            status_code=500,
        ) from e
    if not job or not _can_access_job(request, job):
        raise HTTPException(status_code=404, detail="Job not found")
    return {
        "job_id": job_id,
        "status": job.get("status"),
        "explanation": job.get("explanation", ""),
        "mapping_proof": job.get("mapping_proof") or {},
        "plan_id": job.get("plan_id") or "",
    }


@router.get("/{job_id}/mapping-proof")
@off_event_loop  # the job ACL check reads the shared control-plane store
def get_transfer_mapping_proof(job_id: str, request: Request):
    """Return persisted per-mapping evidence for Theater / Jobs deep-link."""
    from services.mapping_proof import mapping_proof_or_build

    from ..services.mongodb_service import get_mongodb_service

    try:
        mongo = get_mongodb_service()
        job = mongo.get_job(job_id)
    except Exception as e:
        raise safe_http_exception(
            e,
            event="transfer.job_lookup.errored",
            public_message="Could not load job.",
            status_code=500,
        ) from e
    if not job or not _can_access_job(request, job):
        raise HTTPException(status_code=404, detail="Job not found")

    proof = job.get("mapping_proof") if isinstance(job.get("mapping_proof"), dict) else {}
    if not proof.get("mappings"):
        req = job.get("transfer_request") if isinstance(job.get("transfer_request"), dict) else {}
        mappings = list(req.get("mappings") or [])
        dest = req.get("destination") if isinstance(req.get("destination"), dict) else {}
        src = req.get("source") if isinstance(req.get("source"), dict) else {}
        proof = mapping_proof_or_build(
            mappings,
            destination_db_type=str(dest.get("format") or job.get("destination_type") or "").lower(),
            source_kind=str(src.get("kind") or job.get("source_type") or ""),
            source_db_type=str(src.get("format") or src.get("type") or ""),
            dest_kind=str(dest.get("kind") or job.get("destination_kind") or ""),
            sync_mode=str(job.get("sync_mode") or req.get("sync_mode") or ""),
        )
        if proof:
            try:
                mongo.update_job_status(job_id, job.get("status") or "completed", mapping_proof=proof)
            except Exception as exc:
                logging.getLogger(__name__).warning("Exception suppressed: %s", exc, exc_info=exc)

    return {
        "job_id": job_id,
        "status": job.get("status"),
        "plan_id": job.get("plan_id") or "",
        "mapping_version": job.get("mapping_version"),
        "mapping_hash": job.get("mapping_hash") or "",
        "mapping_proof": proof or {},
        "honesty": (
            "Mapping proof explains column match / transform / confidence decisions. "
            "It is not row-level write fidelity (see Gate-8 reconcile) and does not imply "
            "exactly-once CDC."
        ),
    }


@router.get("/{job_id}/proof-pack")
@off_event_loop  # the job ACL check reads the shared control-plane store
def get_transfer_proof_pack(job_id: str, request: Request):
    """Export a signed Gate-8 + mapping proof pack (HMAC + content SHA-256).

    Engineering diligence artifact — not an auditor SOC2 / HIPAA letter.
    """
    from services.audit_log import actor_from_request, append_audit_event
    from services.signed_proof_pack import export_proof_pack_for_job

    from ..services.mongodb_service import get_mongodb_service

    try:
        mongo = get_mongodb_service()
        job = mongo.get_job(job_id)
    except Exception as e:
        raise safe_http_exception(
            e,
            event="transfer.job_lookup.errored",
            public_message="Could not load job.",
            status_code=500,
        ) from e
    if not job or not _can_access_job(request, job):
        raise HTTPException(status_code=404, detail="Job not found")

    actor = actor_from_request(request)
    pack = export_proof_pack_for_job(job, actor=actor)
    try:
        append_audit_event(
            action="proof_pack.export",
            resource=f"job:{job_id}",
            actor=actor,
            level="info",
            workspace_id=str(job.get("workspace_id") or "") or None,
            details={"content_sha256": pack.get("content_sha256"), "version": pack.get("version")},
        )
    except Exception as exc:
        logging.getLogger(__name__).warning("proof_pack audit failed: %s", exc, exc_info=exc)
    return pack


@router.post("/proof-pack/verify")
async def verify_transfer_proof_pack(request: Request, body: Any = Body(...)):
    """Verify a previously exported signed proof pack against the evidence key it names.

    A read (``job.read``): anyone who can read the pack's workspace can verify
    it. The key is that workspace's evidence signing key (retired versions
    included), or the legacy login secret for a pack signed before evidence
    keys existed. Only this deployment holds the keys: this is not a
    third-party or offline verification.

    Accepts ``{"pack": <pack>}`` or the pack itself, like ``/audit/verify-pack``;
    a body that is not a pack is a 422 naming the missing keys (PP3).
    """
    from services.proof_pack_request import pack_from_body, workspace_reader
    from services.signed_proof_pack import verify_signed_proof_pack

    pack = pack_from_body(body)
    may_use = workspace_reader(request)
    return await asyncio.to_thread(verify_signed_proof_pack, pack, may_use_workspace=may_use)


@router.get("/{job_id}/certificate")
@off_event_loop  # the job ACL check reads the shared control-plane store
def get_migration_certificate(job_id: str, request: Request, format: str = "json"):
    """Per-run Migration Certificate: row accounting, quarantine, verdict, signature.

    ``format=markdown`` returns the operator-facing page, ``format=pdf`` the
    audit deliverable; the JSON form is the signed artifact that
    ``/certificate/verify`` checks.
    """
    from services.audit_log import actor_from_request, append_audit_event
    from services.migration_certificate import (
        build_migration_certificate,
        render_certificate_markdown,
    )

    from ..services.mongodb_service import get_mongodb_service

    try:
        mongo = get_mongodb_service()
        job = mongo.get_job(job_id)
    except Exception as e:
        raise safe_http_exception(
            e,
            event="transfer.job_lookup.errored",
            public_message="Could not load job.",
            status_code=500,
        ) from e
    if not job or not _can_access_job(request, job):
        raise HTTPException(status_code=404, detail="Job not found")

    actor = actor_from_request(request)
    cert = build_migration_certificate({**job, "id": job_id}, actor=actor)
    try:
        append_audit_event(
            action="migration_certificate.export",
            resource=f"job:{job_id}",
            actor=actor,
            level="info",
            workspace_id=str(job.get("workspace_id") or "") or None,
            details={
                "content_sha256": cert.get("content_sha256"),
                "verdict": (cert.get("verdict") or {}).get("headline"),
            },
        )
    except Exception as exc:
        logging.getLogger(__name__).warning(
            "certificate audit failed: %s", exc, exc_info=exc
        )
    if format == "markdown":
        return PlainTextResponse(
            render_certificate_markdown(cert), media_type="text/markdown"
        )
    if format == "pdf":
        from services.certificate_pdf import render_certificate_pdf

        return Response(
            content=render_certificate_pdf(cert),
            media_type="application/pdf",
            headers={
                "Content-Disposition": (
                    f'attachment; filename="migration-certificate-{job_id}.pdf"'
                )
            },
        )
    return cert


class CertificateVerifyBody(BaseModel):
    certificate: dict = Field(default_factory=dict)


@router.post("/certificate/verify")
async def verify_migration_certificate_endpoint(request: Request, body: CertificateVerifyBody):
    """Verify a Migration Certificate's hash, signature, and claim legitimacy.

    A read (``job.read``), against the evidence key the certificate names.
    """
    from services.migration_certificate import verify_migration_certificate
    from services.proof_pack_request import workspace_reader

    may_use = workspace_reader(request)
    return await asyncio.to_thread(
        verify_migration_certificate,
        body.certificate if isinstance(body.certificate, dict) else {},
        may_use_workspace=may_use,
    )


class RollbackExecuteBody(BaseModel):
    approved_by: str = ""
    reason: str = ""
    # Optional override — defaults to job destination_summary.rollback_plan
    plan: dict | None = None


@router.post("/{job_id}/rollback/execute")
@off_event_loop  # the job ACL check reads the shared control-plane store
def execute_job_rollback(job_id: str, body: RollbackExecuteBody, request: Request):
    """Execute a signed rollback plan — DISCARD_STAGING only.

    Warehouse restore / population undo are never executed here (fail closed).
    """
    from services.audit_log import actor_from_request, append_audit_event
    from services.migration_rollback import (
        RollbackContractError,
        RollbackRefuseError,
        execute_rollback,
    )

    from ..services.mongodb_service import get_mongodb_service
    from ..transfer.models import EndpointConfig

    try:
        mongo = get_mongodb_service()
        job = mongo.get_job(job_id)
    except Exception as e:
        raise safe_http_exception(
            e,
            event="transfer.job_lookup.errored",
            public_message="Could not load job.",
            status_code=500,
        ) from e
    if not job or not _can_access_job(request, job):
        raise HTTPException(status_code=404, detail="Job not found")

    actor = (body.approved_by or actor_from_request(request) or "").strip()
    reason = (body.reason or "").strip()
    if not actor or not reason:
        raise HTTPException(
            status_code=400,
            detail="approved_by and reason are required for rollback execution",
        )

    dest = job.get("destination_summary") if isinstance(job.get("destination_summary"), dict) else {}
    plan = body.plan if isinstance(body.plan, dict) else dest.get("rollback_plan")
    if not isinstance(plan, dict) or not plan:
        raise HTTPException(
            status_code=400,
            detail="No signed rollback_plan on job — refuse execution",
        )
    # Fail closed: never execute a plan bound to a different job (cross-job drop).
    plan_job = str(plan.get("job_id") or "").strip()
    if body.plan is not None and not plan_job:
        raise HTTPException(
            status_code=400,
            detail="rollback_plan.job_id required when supplying an explicit plan",
        )
    if plan_job and plan_job != str(job_id):
        raise HTTPException(
            status_code=400,
            detail=(
                f"rollback_plan.job_id {plan_job!r} does not match path job "
                f"{job_id!r} — refuse execution"
            ),
        )

    dest_ep = None
    # The run is stored under ``transfer_request`` (job_submission). Reading
    # only ``request`` rebuilt an endpoint with no engine or connector, so the
    # drop failed closed on every job (QA: 409 "Failed to discard staging").
    from services.staging_discard import job_destination_config

    raw_dest = job_destination_config(job)

    def _drop(staging: str) -> bool:
        nonlocal dest_ep
        from services.staging_discard import StagingDiscardError, drop_staging_table

        if dest_ep is None:
            dest_ep = EndpointConfig.from_dict(
                str(raw_dest.get("kind") or "database"),
                {**raw_dest, "table": staging},
            )
        try:
            drop_staging_table(dest_ep, staging)
        except StagingDiscardError as exc:
            raise RollbackRefuseError(
                f"Failed to discard staging table `{staging}` — {exc}"
            ) from exc
        return True

    try:
        result = execute_rollback(
            plan,
            approved_by=actor,
            reason=reason,
            drop_staging_fn=_drop,
        )
    except RollbackContractError as exc:
        raise HTTPException(
            status_code=400, detail=redact_log_text(str(exc))
        ) from exc
    except RollbackRefuseError as exc:
        raise HTTPException(
            status_code=409, detail=redact_log_text(str(exc))
        ) from exc

    try:
        append_audit_event(
            action="migration_rollback.executed",
            resource=f"job:{job_id}",
            actor=actor,
            level="warn",
            details={
                "rollback_id": result.get("rollback_id"),
                "strategy": result.get("strategy"),
                "staging_table": result.get("staging_table"),
                "reason": reason,
                "population_undo_claimed": False,
            },
        )
    except Exception as exc:
        logging.getLogger(__name__).warning("rollback audit failed: %s", exc, exc_info=exc)

    try:
        mongo.update_job_status(
            job_id,
            job.get("status") or "completed",
            rollback_execution=result,
        )
    except Exception as exc:
        logging.getLogger(__name__).warning(
            "rollback result persist failed: %s", exc, exc_info=exc
        )

    return result


class JobCdcSnapshotBody(BaseModel):
    table: str = ""
    primary_key: str = ""
    chunk_size: int = 1000
    # Structured filter spec (services/cdc_snapshot_filter.py), never raw SQL.
    row_filter: dict | list | None = None


@router.get("/{job_id}/cdc/snapshots")
@off_event_loop  # the job ACL check reads the shared control-plane store
def list_job_cdc_snapshots(job_id: str, request: Request, status: str = ""):
    """List incremental snapshot signals for this job's CDC source fingerprint."""
    from services.cdc_job_snapshots import (
        list_signals_for_job,
        resolve_job_cdc_snapshot_context,
    )

    from ..services.mongodb_service import get_mongodb_service

    try:
        mongo = get_mongodb_service()
        job = mongo.get_job(job_id)
    except Exception as e:
        raise safe_http_exception(
            e,
            event="transfer.job_lookup.errored",
            public_message="Could not load job.",
            status_code=500,
        ) from e
    if not job or not _can_access_job(request, job):
        raise HTTPException(status_code=404, detail="Job not found")
    try:
        ctx = resolve_job_cdc_snapshot_context(job)
        signals = list_signals_for_job(job, status=status)
    except ValueError as e:
        raise safe_http_exception(
            e,
            event="transfer.cdc_snapshot.list.invalid",
            public_message="Could not list CDC snapshots for this job.",
            status_code=400,
        ) from e
    return {
        "job_id": job_id,
        "signals": signals,
        "context": {
            "source_key": ctx["source_key"],
            "source_keys": ctx["source_keys"],
            "table": ctx["table"],
            "primary_key": ctx["primary_key"],
            "driver": ctx["driver"],
            "honesty": ctx["honesty"],
        },
    }


@router.post("/{job_id}/cdc/snapshots")
@off_event_loop  # the job ACL check reads the shared control-plane store
def request_job_cdc_snapshot(job_id: str, body: JobCdcSnapshotBody, request: Request):
    """Enqueue a Debezium-style incremental snapshot using the job's source_key."""
    from services.cdc_job_snapshots import request_snapshot_for_job

    from ..services.mongodb_service import get_mongodb_service

    try:
        mongo = get_mongodb_service()
        job = mongo.get_job(job_id)
    except Exception as e:
        raise safe_http_exception(
            e,
            event="transfer.job_lookup.errored",
            public_message="Could not load job.",
            status_code=500,
        ) from e
    if not job or not _can_access_job(request, job):
        raise HTTPException(status_code=404, detail="Job not found")
    try:
        return request_snapshot_for_job(
            job,
            table=body.table,
            primary_key=body.primary_key,
            chunk_size=body.chunk_size,
            row_filter=body.row_filter,
        )
    except ValueError as e:
        raise safe_http_exception(
            e,
            event="transfer.cdc_snapshot.request.invalid",
            public_message="Could not request a CDC snapshot.",
            status_code=400,
        ) from e


@router.post("/{job_id}/cdc/snapshots/{signal_id}/cancel")
@off_event_loop  # the job ACL check reads the shared control-plane store
def cancel_job_cdc_snapshot(job_id: str, signal_id: str, request: Request):
    """Cancel a pending/running incremental snapshot signal for this job."""
    from services.cdc_incremental_snapshot import cancel_signal, get_signal
    from services.cdc_job_snapshots import resolve_job_cdc_snapshot_context

    from ..services.mongodb_service import get_mongodb_service

    try:
        mongo = get_mongodb_service()
        job = mongo.get_job(job_id)
    except Exception as e:
        raise safe_http_exception(
            e,
            event="transfer.job_lookup.errored",
            public_message="Could not load job.",
            status_code=500,
        ) from e
    if not job or not _can_access_job(request, job):
        raise HTTPException(status_code=404, detail="Job not found")
    try:
        ctx = resolve_job_cdc_snapshot_context(job)
    except ValueError as e:
        raise safe_http_exception(
            e,
            event="transfer.cdc_snapshot.cancel.invalid",
            public_message="Could not resolve CDC snapshot context for this job.",
            status_code=400,
        ) from e
    sig = get_signal(signal_id)
    if sig is None:
        raise HTTPException(status_code=404, detail="Snapshot signal not found")
    if sig.source_key not in ctx["source_keys"]:
        # Another job's (possibly another workspace's) signal answers exactly
        # like one that does not exist; a 403 here confirmed the id (D222).
        raise HTTPException(status_code=404, detail="Snapshot signal not found")
    cancelled = cancel_signal(signal_id)
    if cancelled is None:
        raise HTTPException(status_code=404, detail="Snapshot signal not found")
    return cancelled.to_dict()


@router.get("/download/{filename}")
async def download_export(filename: str, request: Request):
    """Serve an export of the caller's own workspace.

    Looked up in the caller's workspace folder(s) under the exports folder
    (``export_paths``, which honours ``DATAFLOW_EXPORTS_DIR``); a file left in
    the flat folder by an earlier release is served only to its job's
    workspace. Another workspace's export, a name that leaves the folder and a
    name that does not exist all answer the same 404 (audit H-2).
    """
    from services.export_paths import downloadable_export
    from services.workspace_access import tenant_scope

    file_path = downloadable_export(filename, tenant_scope(request))
    if file_path is None:
        raise HTTPException(status_code=404, detail="Export not found")
    return FileResponse(file_path, filename=filename)


class ContinuityRebaselineBody(BaseModel):
    destination: EndpointDTO
    reason: str = Field("", max_length=2000)

    @field_validator("destination")
    @classmethod
    def _destination_writer_options(cls, value: EndpointDTO) -> EndpointDTO:
        return _checked_destination_dto(value)


@router.post("/continuity/rebaseline")
async def rebaseline_append_continuity(
    body: ContinuityRebaselineBody,
    request: Request,
    workspace_id: str = Header(default="", alias="X-Workspace-Id"),
):
    """Accept the current destination as the X-97 append baseline (audited).

    Only after an operator has investigated a continuity mismatch. Never
    automatic: requires a reason, writes an audit event before the baseline
    moves, and does not touch destination data.
    """
    from services.append_continuity import RebaselineError, rebaseline

    from ..transfer.adapters import resolve_endpoint
    from ..transfer.models import EndpointConfig

    write_ws = resolve_write_workspace(request, workspace_id)
    _assert_endpoint_connectors(request, write=(body.destination,))
    reason = (body.reason or "").strip()
    if not reason:
        raise HTTPException(
            status_code=422,
            detail="A reason is required to accept the current destination.",
        )
    dst = resolve_endpoint(
        EndpointConfig.from_dict(
            body.destination.kind, body.destination.model_dump(by_alias=True)
        )
    )
    try:
        return await asyncio.to_thread(
            rebaseline, dst, actor=_actor_email(request), reason=reason,
            # Only this caller's schedules are released (QA C9 review).
            workspace_id=str(write_ws or ""),
        )
    except RebaselineError as exc:
        raise HTTPException(
            status_code=409, detail=redact_log_text(str(exc))
        ) from exc
