"""Preflight API — 8-gate validation before transfer."""

from __future__ import annotations

import logging
from typing import Any

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, Field, field_validator, model_validator

from services.transfer_policy_values import PolicyFieldsModel

from services.acknowledgment_contract import (
    AcknowledgmentRefused,
    audit_acknowledgments,
    resolve_acknowledgments,
)
from services.duplicate_policy import with_duplicate_route_option
from services.kafka_field_names import with_kafka_name_options
from services.fk_parent_preflight import with_fk_route_option
from services.preflight_cursor_gate import resolve_read_scope
from services.shape_preflight import (
    ShapePreflightRefused,
    shaped_population_rows,
    shaped_preflight_image,
)

from ..services.preflight_service import (
    apply_policy_gates,
    confidence_threshold_for_mode,
    inspect_destination_for_preflight,
    resolve_preflight_source_kind,
    run_file_preflight,
    run_transfer_policy_gates,
)
from ..transfer.connector_registry import run_probe
from services.safe_errors import safe_http_exception

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/preflight", tags=["Preflight"])


class MappingItem(BaseModel):
    source: str
    target: str
    confidence: float = 0.9
    reason: str = ""
    transform: str | None = None
    target_type: str | None = None
    source_type: str | None = None

    @field_validator("target_type")
    @classmethod
    def _type_stamp_is_a_type(cls, value: str | None) -> str | None:
        from services.type_stamp_grammar import validate_mapping_type_stamps

        if value is not None and value.strip():
            validate_mapping_type_stamps([{"target_type": value}], context="Map")
        return value
    requires_review: bool = False
    score_gap: float = 1.0
    user_override: bool = False
    # Must survive Validate → Execute; stripping these caused create_new maps to
    # look like missing columns (or operators remapped onto incompatible DECIMAL id).
    create_new: bool = False
    assignment_strategy: str | None = None
    semantic_role: str | None = None
    # STRUCT/JSON Map choice — write path materializes flatten_top_level_keys.
    struct_policy: str | None = None
    struct_derived: bool = False
    struct_parent: str | None = None
    # Array normalize/hybrid — must survive Validate → Execute.
    structural_class: str | None = None
    child_table_spec: dict[str, Any] | None = None
    # Map Accept risk must survive /preflight/run — stripping these left G3/G4/G9
    # blocking after the operator already acknowledged lossy TEXT→INTEGER (etc.).
    fidelity: str | None = None
    type_narrowing: bool = False
    risk_acknowledged: bool = False
    intentional_omit: bool = False
    # Field Reduction Ledger (G16) evidence for an omitted column. Dropping these
    # on the wire would leave every UI-declared reduction unexplained.
    omit_reason: str | None = None
    omit_reason_text: str | None = None
    archive_reference: str | None = None
    retention_until: str | None = None
    omit_approved_by: str | None = None
    omit_approved_at: str | None = None
    # Migration Risk Contract draft/signed — Execute-approve authority.
    risk_contract: dict[str, Any] | None = None
    # Signed "Oracle '' lands as NULL" approval (services.oracle_empty_not_null).
    empty_as_null_contract: dict[str, Any] | None = None
    # "Check this column now" (services.oracle_empty_not_null.CHECK_KEY).
    empty_check_now: dict[str, Any] | None = None
    # G20 — operator-declared source→target code map. Extra=ignore would
    # drop this on Validate, so Execute would be the first place an unmapped
    # population code is seen. Empty dict is still a declaration.
    code_crosswalk: dict[str, str] | None = None
    code_crosswalk_system: str | None = None
    # Execute-enforced business-rule contracts attached to this write.
    rule_contracts: list[dict[str, Any]] | None = None
    # Compiled-rule evidence (rule_id, report_fingerprint) — must survive
    # Validate → Execute so the job can link back to the compiled audit event.
    business_rule: dict[str, Any] | None = None
    # G21 — opt-in independent SUM of this monetary column after write.
    # Must survive Validate → Execute; extra=ignore would drop it.
    control_total: bool | None = None


class PreflightRequest(PolicyFieldsModel):
    columns: list[str]
    column_types: dict[str, str] = Field(default_factory=dict)
    row_count: int = 0
    mappings: list[MappingItem]
    connector_id: str | None = None
    source_connector_id: str | None = None
    # Ad-hoc / inline source endpoint when no saved connector — uniqueness + orphan probes.
    source_config: dict[str, Any] | None = None
    source_kind: str = "file"
    source_type: str | None = None
    source_table: str | None = None
    source_collection: str | None = None
    dest_kind: str = "database"
    dest_type: str | None = None
    dest_host: str | None = None
    dest_port: int | None = None
    dest_database: str | None = None
    dest_username: str | None = None
    dest_password: str | None = None
    dest_connection_string: str | None = None
    sample_rows: list[dict[str, Any]] | None = None
    estimated_bytes: int = 0
    sync_mode: str = "full_refresh_overwrite"
    schema_policy: str = "manual_review"
    validation_mode: str = "strict"
    backfill_new_fields: bool = False
    stream_contracts: list[dict[str, Any]] = Field(default_factory=list)
    destination_column_types: dict[str, str] = Field(default_factory=dict)
    # Locale for ambiguous day/month dates: 'DMY' (European/Indian/Australian), 'MDY' (US), or ''.
    date_locale: str = ""
    # Locale for ambiguous grouping: 'US' (1,234.56), 'EU' (1.234,56), or ''.
    number_locale: str = ""
    dest_schema: str | None = None
    dest_warehouse: str | None = None
    dest_auth_source: str | None = None
    dest_auth_mode: str | None = None
    dest_auth_role: str | None = None
    dest_api_key: str | None = None
    dest_service_account: str | None = None
    dest_table: str | None = None
    dest_collection: str | None = None
    # Operator attested governance policy allows moving detected PII columns.
    compliance_acknowledged: bool = False
    # Operator acknowledged schema drift under manual_review (keep mappings / ignore new cols).
    schema_drift_acknowledged: bool = False
    # Operator acknowledged destination FK mapping risk (schema coverage only).
    fk_risk_acknowledged: bool = False
    # Operator approved destination DDL the plan discloses for this run —
    # e.g. the unique index an upsert needs on an existing table (D101).
    ddl_changes_acknowledged: bool = False
    # Module 11 — opt-in full-table population orphan scan (only path to RI proven).
    run_population_orphan_scan: bool = False
    # Optional acknowledgment trail (who / why). Timestamp is stamped server-side.
    acknowledgment_actor: str = ""
    acknowledgment_reason: str = ""
    # Pre-ingestion staging (SQL destinations only) — Validate must fail closed.
    write_via_staging: bool = False
    # The run must be reversible: Validate adds g24_reversibility, as plan preflight and Execute do.
    require_reversibility: bool = False
    # Execute-applied sort + cap. Validate names the cap (G17); type-fit stays uncapped.
    priority_column: str = ""
    priority_direction: str = "desc"
    row_limit: int = 0
    # Connector-specific dest settings (Redshift staging_bucket / iam_role, etc.).
    dest_extra: dict[str, Any] | None = None
    # CDC delivery — auto selects dest-owned exactly-once on an eligible route.
    delivery_guarantee: str = "auto"
    # Approved pre-load transform recipe. Execute shapes rows on the read, so the
    # gates must judge the transformed image, not the raw source.
    shape_recipe: dict[str, Any] | None = None
    # A saved library recipe (D400). Validate compiles it into shape_recipe so
    # the gates judge what Execute runs; a recipe that cannot compile is refused.
    transform_recipe_id: str = ""
    transform_recipe_version: int = 0
    transform_recipe_version_mode: str = "pin"
    transform_recipe_params: dict[str, Any] | None = None
    # Persisted upload from /connectors/upload. Studio posts a preview; when
    # this id is set, Validate scans the stored population (same bytes Execute
    # will stream). Browser-local CSV fallback has no file_id — stay sampled.
    source_file_id: str | None = None

    @model_validator(mode="after")
    def _object_url_source(self) -> "PreflightRequest":
        """``s3://bucket/key`` is a bucket and a key, as on Execute (QA demo 1030)."""
        from ..transfer.object_path import split_object_url

        for attr in ("source_table", "source_collection"):
            split = split_object_url(getattr(self, attr) or "")
            if split is None:
                continue
            bucket, key = split
            cfg = dict(self.source_config or {})
            current = str(cfg.get("database") or "").strip()
            if current and current != bucket:
                continue
            cfg.setdefault("database", bucket)
            cfg["database"] = cfg["database"] or bucket
            self.source_config = cfg
            setattr(self, attr, key)
        return self

    @field_validator("dest_extra")
    @classmethod
    def _dest_writer_options(cls, value: Any) -> Any:
        """An unknown formula_protection / tsv_null is a 422 at request time (G7)."""
        from services.dest_writer_options import checked_dest_payload

        return checked_dest_payload(value)


def _schema_default(db_type: str) -> str:
    from services.dialect_profiles import default_schema_for

    return default_schema_for(db_type) or ""


def _default_port(db_type: str) -> int:
    from ..transfer.connector_capabilities import default_port

    return default_port(db_type)


def _probe_inline_destination(body: PreflightRequest) -> tuple[bool, str]:
    """Probe destination using inline connection settings when no saved connector is selected."""
    db_type = (body.dest_type or "mongodb").lower()
    cfg = {
        "host": body.dest_host or "localhost",
        "port": body.dest_port or _default_port(db_type),
        "database": body.dest_database or "",
        "username": body.dest_username or "",
        "password": body.dest_password or "",
        "connection_string": body.dest_connection_string or "",
        "schema": body.dest_schema or _schema_default(db_type),
        "ssl": False,
        "warehouse": body.dest_warehouse or "",
        "type": db_type,
        "auth_source": body.dest_auth_source or "",
        "auth_mode": body.dest_auth_mode or "",
        "auth_role": body.dest_auth_role or "",
        "api_key": body.dest_api_key or "",
        "service_account": body.dest_service_account or "",
    }
    return run_probe(db_type, cfg)


def _probe_saved_connector(connector_id: str) -> tuple[bool, str]:
    """Live connectivity probe for any saved connector type — same as Connectors Test."""
    from services.connector_probe import probe_saved_connector

    ok, msg, _cfg = probe_saved_connector(connector_id)
    return ok, msg


def _validate_reversibility(body: Any, source_types: dict[str, str], dest_types: dict[str, str],
                            result: dict[str, Any]) -> list[dict[str, Any]]:
    """``g24_reversibility`` for a direct Validate that requires reversibility (else ``[]``).

    The same report Execute builds (``services.reversibility_sources``): the
    Studio's sample checks conditional columns, which Execute then enforces on
    every row. ``row_count`` is the caller's figure, never a measured one, so
    the sample is not said to cover the table (review 3, M4). The report is
    also returned as ``reversibility``.
    """
    if not getattr(body, "require_reversibility", False):
        return []
    from types import SimpleNamespace

    from services.reversibility import AT_EXECUTE
    from services.reversibility_sources import preflight_gate, request_report

    mappings = [m.model_dump() if hasattr(m, "model_dump") else dict(m) for m in body.mappings or []]
    request = SimpleNamespace(
        source={**dict(body.source_config or {}), "format": body.source_type or "",
                "table": body.source_table or body.source_collection or ""},
        destination={"kind": body.dest_kind or "", "format": body.dest_type or "",
                     "table": body.dest_table or body.dest_collection or ""},
        mappings=mappings, shape_recipe=body.shape_recipe, limit=int(body.row_limit or 0),
        stream_contracts=list(body.stream_contracts or []), source_filter=None, job_id="",
        read_options=dict((body.source_config or {}).get("read_options") or {}),
    )
    report = request_report(request, mappings, dict(source_types or body.column_types or {}),
                            {**dict(dest_types or {}), **dict(body.destination_column_types or {})},
                            sample_rows=[r for r in body.sample_rows or [] if isinstance(r, dict)],
                            population_rows=None, enforce=AT_EXECUTE)
    result["reversibility"] = report
    return [preflight_gate(report)]


def _with_reference(result: Any) -> Any:
    """A blocked Validate carries a support reference (ERR-40)."""
    if isinstance(result, dict) and result.get("blockers") and not result.get("reference"):
        from services.error_taxonomy import new_reference

        result["reference"] = new_reference()
    return result


@router.post("/run")
async def run_preflight(body: PreflightRequest, http_request: Request):
    """
    Run core G1–G9 preflight gates before a transfer.
    Blocks transfer if any gate fails — no mocked pass when connectors or samples are missing.

    The gates dial customer systems with blocking drivers. They run off the
    event loop, under the preflight deadline (QA round 11: an Ensembl MySQL
    Validate held the loop for more than five minutes). Past the deadline the
    answer is a blocked preflight that names what was still waiting.

    They run on the connector lane (D321), never on the thread pool the
    middlewares and metadata routes share: a Validate stuck on a silent host
    used to keep its pool thread past the deadline, and 45 of them stalled
    every route, ``/health`` included, for 17 s. At the deadline the lane
    interrupts the Validate's connections and stops counting it against the
    workspace; a full lane is a 503 with Retry-After at once.
    """
    from starlette.concurrency import run_in_threadpool

    from services.connector_lane import run_connector_route

    from ..ai.copilot.tool_deadline import ANSWER_RESERVE_SECONDS, preflight_deadline_seconds

    seconds = preflight_deadline_seconds()

    def _bounded() -> Any:
        from services.catalog_statement_cap import (
            attach_budget_findings,
            collect_budget_findings,
        )

        from ..ai.copilot.tool_deadline import begin_commit, end_commit

        result: Any = None
        try:
            with collect_budget_findings() as found:
                result = _with_reference(
                    attach_budget_findings(_run_preflight_blocking(body, http_request), found)
                )
            # Past the deadline the route already answered a blocked run: a
            # late pass must not record an approval Execute would honour
            # (D321 r2). The run save (_run_preflight_blocking) opened the
            # commit, or it opens here; a route at its deadline waits for it
            # to end below, so the answer, the stored run and the approval
            # agree (D321 r3).
            if begin_commit():
                _record_validate_approval(body, result)
            return result
        finally:
            if not end_commit():
                # The grace ran out while this run was being saved: the route
                # answered "blocked" without it. Withdraw what was stored, so
                # no passing run or approval outlives that answer (D321 r4).
                _withdraw_late_validate(result, seconds)

    async def _refused(message: str) -> Any:
        # It records the refused run in the shared store: off the event loop.
        return await run_in_threadpool(_preflight_deadline_refusal, body, message, seconds)

    return await run_connector_route(
        "preflight", _bounded, seconds=seconds, reserve=ANSWER_RESERVE_SECONDS,
        on_timeout=_refused, what="Validate",
    )


def _withdraw_late_validate(result: Any, seconds: float) -> None:
    run_id = str(result.get("run_id") or "") if isinstance(result, dict) else ""
    if not run_id:
        return
    from services.preflight_run_store import withdraw_preflight_run
    from services.validate_approvals import revoke_validate_run

    message = (
        f"Validate answered at its {seconds:g}s deadline before this run was saved; "
        "the run does not count. Run Validate again."
    )
    try:
        revoke_validate_run(run_id)
        withdraw_preflight_run(run_id, message)
    except Exception:  # noqa: BLE001 - logged; Execute re-checks the binding
        logger.error("Could not withdraw a Validate run saved after its deadline", exc_info=True)


def _record_validate_approval(body: PreflightRequest, result: Any) -> None:
    """SEC-APPROVAL-1: record what this Validate approved (destination included)."""
    if not isinstance(result, dict):
        return
    from services.validate_approvals import binding_of, record_validate, validated_filter
    from services.workspace_filter import current_workspace_stamp

    record_validate(
        result,
        workspace_id=current_workspace_stamp(for_write=False) or "",
        binding=binding_of({}, body.stream_contracts, table=str(body.dest_table or ""),
                           connector_id=str(body.connector_id or ""),
                           # DW-D442: the row filter this Validate read the source with.
                           source_filter=validated_filter(body.source_config)),
    )


def _preflight_deadline_refusal(body: PreflightRequest, message: str, seconds: float) -> dict:
    """A blocked preflight the operator can read, never a hung request."""
    from services.preflight_run_store import save_preflight_run

    gate = {
        "id": "preflight_deadline",
        "status": "block",
        "message": message,
        "duration_ms": int(seconds * 1000),
        "details": {"deadline_seconds": seconds},
    }
    gated = {
        "passed": False,
        "gates": [gate],
        "blockers": [{"id": "preflight_deadline", "message": message, "details": gate["details"]}],
        "warnings": [],
        "passed_count": 0,
        "total_gates": 1,
        "readiness_score": 0.0,
    }
    return save_preflight_run(
        gated,
        source_label=body.source_type or body.source_kind or "source",
        dest_label=str(body.dest_table or body.dest_type or body.dest_kind or "destination"),
        validation_mode=body.validation_mode,
        route={
            "source_kind": body.source_kind,
            "source_type": body.source_type,
            "source_connector_id": body.source_connector_id,
            "dest_type": body.dest_type,
            "dest_connector_id": body.connector_id,
            "dest_table": body.dest_table,
        },
    )


def _apply_callable_intake(body: PreflightRequest) -> None:
    """QA C3: Validate reads the source the way Execute will run it.

    This is the same intake as /transfer/execute, the form run and schedules.
    One stream contract's CALL/SELECT moves onto ``source_config``, and an
    unknown mode word, or a callable word with no statement, is a 422 rather
    than a gate run against the table.
    """
    from services.callable_intake import apply_callable_intake
    from services.procedure_source import ProcedureSourceError

    cfg = dict(body.source_config or {})
    if isinstance(cfg.get("extra"), dict):
        cfg["extra"] = dict(cfg["extra"])
    try:
        contracts = apply_callable_intake(
            cfg,
            list(body.stream_contracts or []),
            source_kind=resolve_preflight_source_kind(
                body.source_kind,
                source_connector_id=body.source_connector_id,
                source_file_id=str(body.source_file_id or ""),
            ),
        )
    except ProcedureSourceError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    if cfg != dict(body.source_config or {}):
        body.source_config = cfg
    body.stream_contracts = list(contracts or [])


def _run_preflight_blocking(body: PreflightRequest, http_request: Request):
    """The gates themselves: blocking I/O, run by :func:`run_preflight` off the loop."""
    from services.workspace_access import assert_connector_accessible

    # Preflight probes and introspects saved connectors with their stored
    # credentials: authorize each against its own workspace first (404).
    assert_connector_accessible(http_request, body.connector_id)
    assert_connector_accessible(http_request, body.source_connector_id)
    from services.transform_binding import compile_preflight_recipe

    try:
        compile_preflight_recipe(body)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    from services.local_file_policy import endpoint_local_destination_refusal

    # D276: a local-disk destination on the hosted cloud (SQLite, a DuckDB file,
    # a local Iceberg warehouse/catalog, a file export) is refused before any gate.
    refusal = endpoint_local_destination_refusal(
        {
            "kind": body.dest_kind,
            "format": body.dest_type,
            "connector_id": body.connector_id,
            "connection_string": body.dest_connection_string,
            "database": body.dest_database,
            "warehouse": body.dest_warehouse,
            "extra": body.dest_extra or {},
        }
    )
    if refusal:
        raise HTTPException(status_code=422, detail=refusal)
    _apply_callable_intake(body)
    if not body.columns:
        raise HTTPException(status_code=400, detail="No columns provided for preflight")
    if not body.mappings:
        raise HTTPException(status_code=400, detail="No column mappings provided")

    # Refuse an unattributed attestation before any gate consumes it.
    try:
        ack = resolve_acknowledgments(
            compliance=body.compliance_acknowledged,
            schema_drift=body.schema_drift_acknowledged,
            fk_risk=body.fk_risk_acknowledged,
            ddl_changes=body.ddl_changes_acknowledged,
            actor=body.acknowledgment_actor,
            reason=body.acknowledgment_reason,
        )
    except AcknowledgmentRefused as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    destination_connected = False
    dest_error: str | None = None
    dest_meta: dict = {}

    dest_probe_kwargs: dict[str, Any] = {
        "connector_id": body.connector_id,
        "dest_type": body.dest_type,
        "dest_host": body.dest_host,
        "dest_port": body.dest_port,
        "dest_database": body.dest_database,
        "dest_table": body.dest_table,
        "dest_collection": body.dest_collection,
        "dest_schema": body.dest_schema,
        "dest_username": body.dest_username,
        "dest_password": body.dest_password,
        "dest_connection_string": body.dest_connection_string,
        "dest_warehouse": body.dest_warehouse,
        "dest_auth_source": body.dest_auth_source,
        "dest_auth_mode": body.dest_auth_mode,
        "dest_auth_role": body.dest_auth_role,
        "dest_api_key": body.dest_api_key,
        "dest_service_account": body.dest_service_account,
        "dest_kind": body.dest_kind,
        "dest_extra": dict(body.dest_extra or {}),
    }
    dest_meta = inspect_destination_for_preflight(**dest_probe_kwargs)

    if body.dest_kind == "file_export" or dest_meta.get("connected"):
        destination_connected = True
    elif body.connector_id or body.dest_host or body.dest_connection_string:
        destination_connected = False
        dest_error = dest_meta.get("message") or "Destination unreachable"
    else:
        dest_error = "Destination not configured — select a saved connector or enter connection settings"

    source_connected = True
    source_error: str | None = None
    if body.source_connector_id:
        source_connected, msg = _probe_saved_connector(body.source_connector_id)
        if not source_connected:
            source_error = msg

    # Validate must score the mappings against the schema Execute will read.
    # Live source introspection wins over the browser's Map stamps; anything it
    # cannot answer keeps the posted declaration.
    from services.source_schema_authority import (
        live_source_column_types,
        reconcile_source_types,
        restamp_mapping_source_types,
    )

    source_column_types, source_type_drift = reconcile_source_types(
        body.column_types,
        live_source_column_types(
            source_connector_id=body.source_connector_id or "",
            source_table=body.source_table or "",
            source_collection=body.source_collection or "",
            source_config=body.source_config if isinstance(body.source_config, dict) else None,
        ),
    )
    # The write never sees the raw source when a recipe is approved: shape the
    # image first so a gate cannot block on a value the transform removes.
    from services.preflight_source_kind import shape_typed_values

    # Same value model as Execute's runner: a database's '' is a value.
    shape_typed = shape_typed_values(
        body.source_kind,
        body.source_type,
        source_connector_id=body.source_connector_id,
    )
    from services.preflight_sample import source_flatten_record

    try:
        shaped_image = shaped_preflight_image(
            body.shape_recipe,
            columns=body.columns,
            column_types=source_column_types,
            sample_rows=body.sample_rows,
            typed_values=shape_typed,
            # A dropped document field drops its flattened columns, from the
            # source's own reader and connector config, as Execute does (D443).
            flatten_record=source_flatten_record(
                body.shape_recipe,
                source_format=body.source_type or "",
                source_connector_id=body.source_connector_id or "",
                source_config=body.source_config if isinstance(body.source_config, dict) else None,
                source_table=body.source_table or body.source_collection or "",
            ),
        )
    except ShapePreflightRefused as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    preflight_columns = shaped_image.columns
    source_column_types = shaped_image.column_types
    preflight_sample_rows = shaped_image.sample_rows
    if int(body.row_limit or 0) > 0 or str(body.priority_column or "").strip():
        try:
            from src.transfer.engine import _apply_priority_and_limit
        except ImportError:
            from transfer.engine import _apply_priority_and_limit

        preflight_sample_rows = _apply_priority_and_limit(
            list(preflight_sample_rows or []),
            str(body.priority_column or "").strip(),
            str(body.priority_direction or "desc"),
            int(body.row_limit or 0),
        )

    from services.file_parser import iter_stored_upload_rows

    source_file_id = str(body.source_file_id or "").strip()
    stored_population = iter_stored_upload_rows(source_file_id) if source_file_id else None
    if stored_population is not None and shaped_image.applied:
        # The recipe reads the upload's own columns, not its shaped image.
        stored_population = shaped_population_rows(
            body.shape_recipe,
            stored_population,
            source_columns=body.columns,
            typed_values=shape_typed,
        )

    preflight_mappings = restamp_mapping_source_types(
        [m.model_dump() for m in body.mappings],
        source_column_types,
    )

    dest_column_types = dest_meta.get("column_types") or {}
    # Prefer live introspect. Never fall back to Studio Map stamps when the
    # table exists but live schema is empty — that greens empties as VARCHAR.
    if not dest_column_types and dest_meta.get("table_exists") is None:
        # Unknown existence: accept Studio types only as a hint for G6 width checks
        # when non-empty; drift path still treats unknown as non-live.
        dest_column_types = body.destination_column_types or {}
    # table_exists True + empty live → keep {} (fail-closed Validate probe)

    from services.db_type_utils import dest_schema_is_recreated_on_overwrite
    from services.sync_cursor import is_overwrite_sync

    dest_db_for_recreate = (
        dest_meta.get("db_type") or body.dest_type or "postgresql"
    ).lower()
    dest_recreated = is_overwrite_sync(body.sync_mode) and dest_schema_is_recreated_on_overwrite(
        dest_db_for_recreate
    )
    # G19 is the one gate that must see the doomed live carrier. Execute already
    # passes this separately after clearing destination_column_types; Validate
    # must do the same so a later G3/G6 hygiene clear cannot hide the replacement.
    destination_live_column_types = (
        dict(dest_column_types) if dest_recreated and dest_column_types else None
    )

    from services.primary_key import extract_contract_primary_key_columns

    # Full composite — never truncate to first column (source probe + G9 SSOT).
    # Exact stream match; single-contract Studio may omit matching names.
    _stream_name = body.dest_table or body.dest_collection or ""
    contract_pk_cols = extract_contract_primary_key_columns(
        body.stream_contracts,
        stream_name=_stream_name,
        fallback_first=False,
    )
    if not contract_pk_cols:
        selected = [
            c
            for c in (body.stream_contracts or [])
            if isinstance(c, dict) and c.get("selected", True)
        ]
        if len(selected) == 1:
            contract_pk_cols = extract_contract_primary_key_columns(selected)
    contract_pk = ",".join(contract_pk_cols) if contract_pk_cols else None

    try:
        from services.tracing import get_correlation_id, start_span
    except Exception:
        start_span = None  # type: ignore[assignment]
        def get_correlation_id() -> str:  # type: ignore[misc]
            return ""

    span_attrs = {
        "dataflow.phase": "validate",
        "dataflow.column_count": len(body.columns or []),
        "dataflow.mapping_count": len(body.mappings or []),
        "dataflow.validation_mode": body.validation_mode or "",
        "dataflow.dest_type": (body.dest_type or ""),
        "dataflow.correlation_id": get_correlation_id(),
    }
    from services.schema_drift import strip_client_widen_stamps

    with (
        start_span("studio.validate", attributes=span_attrs, kind="internal")
        if start_span is not None
        else __import__("contextlib").nullcontext()
    ):
        result = run_file_preflight(
            columns=preflight_columns,
            column_types=source_column_types,
            row_count=body.row_count,
            # Approved-widen stamps are planning's to set, never a client's.
            mappings=strip_client_widen_stamps(preflight_mappings),
            destination_connected=destination_connected,
            destination_error=dest_error,
            source_connected=source_connected,
            source_error=source_error,
            source_kind=resolve_preflight_source_kind(
                body.source_kind,
                source_connector_id=body.source_connector_id,
                source_file_id=source_file_id,
            ),
            source_format=body.source_type or body.source_kind,
            sync_mode=body.sync_mode,
            sample_rows=preflight_sample_rows,
            estimated_bytes=body.estimated_bytes,
            confidence_threshold=confidence_threshold_for_mode(body.validation_mode),
            # Execute passes the request's mode here too (engine.py); without it
            # every Validate judged as strict and disagreed with Execute (QA r12).
            validation_mode=body.validation_mode,
            destination_column_types=dest_column_types,
            destination_live_column_types=destination_live_column_types,
            destination_column_nullability=dest_meta.get("column_nullability") or {},
            destination_column_defaults=dest_meta.get("column_defaults") or {},
            destination_identity_columns=dest_meta.get("identity_columns") or [],
            destination_generated_columns=dest_meta.get("generated_columns") or [],
            destination_table_exists=dest_meta.get("table_exists"),
            destination_can_create=dest_meta.get("can_create_table"),
            destination_can_write=dest_meta.get("can_write"),
            privilege_probe=dest_meta.get("privilege_probe"),
            redshift_staging_probe=dest_meta.get("redshift_staging_probe"),
            destination_db_type=(dest_meta.get("db_type") or body.dest_type or "postgresql").lower(),
            source_connector_id=body.source_connector_id or "",
            source_config=body.source_config,
            source_table=(body.source_table or body.source_collection or ""),
            destination_table=(body.dest_table or body.dest_collection or ""),
            destination_connector_id=str(body.connector_id or ""),
            source_filename="",
            source_file_id=source_file_id,
            population_rows=stored_population,
            rows_are_population=stored_population is not None,
            shape_recipe=body.shape_recipe,
            schema_policy=body.schema_policy,
            schema_policy_explicit="schema_policy" in body.model_fields_set,
            backfill_new_fields=body.backfill_new_fields,
            contract_primary_key=contract_pk,
            destination_pk_columns=dest_meta.get("primary_key_columns") or dest_meta.get("pk_columns"),
            destination_dynamo_key_schema=dest_meta.get("dynamo_key_schema") or [],
            destination_dynamo_index_attributes=dest_meta.get("dynamo_index_attributes") or {},
            destination_unique_keys=dest_meta.get("unique_keys") or [],
            destination_indexes_meta=dest_meta.get("indexes_meta"),
            destination_foreign_keys=dest_meta.get("foreign_keys") or [],
            destination_check_constraints=dest_meta.get("check_constraints") or [],
            destination_config=with_kafka_name_options(with_duplicate_route_option(
                with_fk_route_option(
                    dest_meta.get("_probe_cfg"), (body.dest_extra or {}).get("foreign_keys_mode")
                ),
                dict(body.dest_extra or {}),
            ), dict(body.dest_extra or {})),
            stream_contracts=list(body.stream_contracts or []),
            date_locale=body.date_locale,
            number_locale=body.number_locale,
            compliance_acknowledged=ack.compliance,
            schema_drift_acknowledged=ack.schema_drift,
            fk_risk_acknowledged=ack.fk_risk,
            ddl_changes_acknowledged=ack.ddl_changes,
            run_population_orphan_scan=bool(body.run_population_orphan_scan),
            acknowledgment_actor=ack.actor,
            acknowledgment_reason=ack.reason,
        )
    # Each table of a multi-table request is judged with the map it writes with
    # (Execute applies the same verdict per table before writing it).
    from services.stream_coverage_gates import apply_per_stream_coverage, per_stream_coverage_gates

    def _stream_dest_types(table: str) -> dict[str, str]:
        meta = inspect_destination_for_preflight(
            **{**dest_probe_kwargs, "dest_table": table, "dest_collection": None}
        )
        return meta.get("column_types") or {}

    apply_per_stream_coverage(result, per_stream_coverage_gates(
        stream_contracts=list(body.stream_contracts or []),
        request_mappings=list(preflight_mappings or []),
        source_connector_id=body.source_connector_id or "",
        source_type=body.source_type or body.source_kind or "",
        source_config=body.source_config,
        dest_type=(dest_meta.get("db_type") or body.dest_type or "").lower(),
        dest_column_types=_stream_dest_types,
        schema_policy=body.schema_policy,
        backfill_new_fields=bool(body.backfill_new_fields),
        acknowledged=bool(ack.schema_drift),
    ))
    try:
        audit_acknowledgments(
            ack,
            resource="preflight",
            details={
                "source_type": body.source_type,
                "dest_type": body.dest_type,
                "schema_policy": body.schema_policy,
                "validation_mode": body.validation_mode,
            },
        )
    except Exception as exc:
        raise HTTPException(
            status_code=500,
            detail="Could not record acknowledgment audit event — acknowledgment not accepted",
        ) from exc
    dest_identity = dest_meta.get("destination_identity")
    if isinstance(dest_identity, dict) and dest_identity.get("database"):
        # Show the effective destination before Execute — the write must never be
        # the first place the operator learns which value won.
        result["destination_identity"] = dest_identity
        if dest_identity.get("conflict") and dest_identity.get("note"):
            bucket = result.setdefault("warnings", [])
            note = str(dest_identity["note"])
            if note not in bucket:
                bucket.append(note)
    if shaped_image.applied:
        # Say which image the gates judged. A verdict on transformed rows that
        # reads as a verdict on the source is how an operator loses the thread.
        result["transform_image"] = {
            "recipe_hash": shaped_image.recipe_hash,
            "columns": shaped_image.columns,
            # The carriers the gates judged — the ones Execute's writer uses.
            "column_types": shaped_image.column_types,
            "sample_rows_in": shaped_image.rows_in,
            "sample_rows_out": shaped_image.rows_out,
            "sample_rows_removed": shaped_image.rows_removed,
            "sample_rows_diverted": shaped_image.rows_diverted,
            "retyped_columns": shaped_image.retyped_columns,
        }
        note = shaped_image.note()
        bucket = result.setdefault("warnings", [])
        if note and note not in bucket:
            bucket.append(note)
    if source_type_drift:
        # The operator's Map rows disagreed with the live source. Gates already
        # ran on the live truth — say so instead of silently rescoring.
        result["source_schema_drift"] = source_type_drift
        bucket = result.setdefault("warnings", [])
        for d in source_type_drift:
            note = (
                f"Source type re-read from live connector: {d['column']} "
                f"{d['declared']} → {d['live']} (Map stamp was stale)"
            )
            if note not in bucket:
                bucket.append(note)
    # Advisory catalog honesty from destination introspect (warn-only).
    for w in dest_meta.get("warnings") or dest_meta.get("schema_warnings") or []:
        note = str(w).strip()
        if not note:
            continue
        bucket = result.setdefault("warnings", [])
        if note not in bucket:
            bucket.append(note)
    catalog_pk: list[str] | None = None
    try:
        from services.preflight_cursor_gate import (
            MODES_REQUIRING_PRIMARY_KEY,
            contract_declares_primary_key,
        )
        from services.sync_cursor import normalize_sync_mode

        sync_norm = normalize_sync_mode(body.sync_mode or "", default="")
    except (OSError, RuntimeError, ValueError, TypeError, ImportError):
        sync_norm = ""
    if sync_norm in MODES_REQUIRING_PRIMARY_KEY:
        selected_contracts = [
            c
            for c in (body.stream_contracts or [])
            if isinstance(c, dict) and c.get("selected", True)
        ]
        needs_catalog = (not selected_contracts) or any(
            not contract_declares_primary_key(c) for c in selected_contracts
        )
        if needs_catalog and (body.source_connector_id or "").strip():
            from services.source_schema_authority import live_source_primary_key_columns

            src_cfg = body.source_config if isinstance(body.source_config, dict) else {}
            catalog_pk = live_source_primary_key_columns(
                source_connector_id=body.source_connector_id or "",
                source_table=body.source_table or "",
                source_collection=body.source_collection or "",
                source_schema=str(src_cfg.get("schema") or ""),
                source_database=str(src_cfg.get("database") or ""),
                source_config=src_cfg or None,
            )
    reversibility_gates = _validate_reversibility(body, source_column_types, dest_column_types, result)
    gated = apply_policy_gates(
        result,
        reversibility_gates + run_transfer_policy_gates(
            sync_mode=body.sync_mode,
            schema_policy=body.schema_policy,
            validation_mode=body.validation_mode,
            stream_contracts=body.stream_contracts,
            backfill_new_fields=body.backfill_new_fields,
            source_columns=preflight_columns,
            dest_type=body.dest_type
            or (dest_meta.get("db_type") if isinstance(dest_meta, dict) else None),
            source_type=body.source_type,
            source_kind=resolve_preflight_source_kind(
                body.source_kind,
                source_connector_id=body.source_connector_id,
                source_file_id=str(body.source_file_id or ""),
            ),
            write_via_staging=bool(body.write_via_staging),
            priority_column=str(body.priority_column or ""),
            priority_direction=str(body.priority_direction or "desc"),
            row_limit=int(body.row_limit or 0),
            source_read_mode=str(
                ((body.source_config or {}).get("source_read_mode")
                 or ((body.source_config or {}).get("extra") or {}).get("source_read_mode")
                 or "")
            ),
            # A stored watermark belongs to the column it was measured on;
            # Validate refuses a repointed cursor rather than letting Run
            # apply one column's value to another.
            catalog_primary_key_columns=catalog_pk,
            mappings=list(body.mappings or []),
            source_table=str(body.source_table or body.source_collection or ""),
            source_config=body.source_config if isinstance(body.source_config, dict) else None,
            destination_table=str(body.dest_table or body.dest_collection or ""),
            read_scope=resolve_read_scope(
                sync_mode=body.sync_mode,
                stream_contracts=body.stream_contracts,
                source_format=body.source_type or "",
                source_config=body.source_config,
                source_connector_id=body.source_connector_id or "",
                source_table=(body.source_table or body.source_collection or ""),
                destination_db_type=str(
                    body.dest_type
                    or (dest_meta.get("db_type") if isinstance(dest_meta, dict) else "")
                    or ""
                ),
                destination_config=dest_meta.get("_probe_cfg") or None,
                destination_table=(body.dest_table or body.dest_collection or ""),
            ),
            delivery_guarantee=body.delivery_guarantee or "auto",
            allow_append_only=bool((body.dest_extra or {}).get("allow_append_only")),
            source_endpoint=body.source_config,
            destination_endpoint={
                "format": body.dest_type or "",
                **dict(body.dest_extra or {}),
            },
            # G11: an existing table's columns / collection's fields.
            destination_columns=list((dest_meta.get("column_types") or {}).keys()),
            destination_config=(dest_meta.get("_probe_cfg") or None) if dest_meta.get("connected") else None,
        ),
        validation_mode=body.validation_mode,
    )
    from ..ai.copilot.tool_deadline import begin_commit

    if not begin_commit():
        # The route already answered (a blocked run at the deadline) and saved
        # that run: this late result is nobody's, never a second run (D321 r2).
        # Otherwise the commit stays open until the approval is recorded
        # (run_preflight's _bounded ends it).
        return gated
    from services.preflight_run_store import save_preflight_run

    dest_label = (
        body.dest_table
        or body.dest_collection
        or body.dest_database
        or body.dest_type
        or body.dest_kind
        or "destination"
    )
    return save_preflight_run(
        gated,
        source_label=body.source_type or body.source_kind or "source",
        dest_label=str(dest_label),
        validation_mode=body.validation_mode,
        route={
            "source_kind": body.source_kind,
            "source_type": body.source_type,
            "source_connector_id": body.source_connector_id,
            "dest_kind": body.dest_kind,
            "dest_type": body.dest_type,
            "dest_connector_id": body.connector_id,
            "dest_table": body.dest_table,
            "dest_collection": body.dest_collection,
            "row_count": body.row_count,
        },
    )


@router.get("/runs")
def list_preflight_runs(limit: int = 20):
    """List recent validation runs (IDs Datawrap Pilot / Jobs can reference)."""
    from services.preflight_run_store import list_preflight_runs as _list

    return {"runs": _list(limit=limit), "count": min(limit, 100)}


@router.get("/runs/{run_id}")
def get_preflight_run(run_id: str):
    """Fetch a stored validation run by ID for Pilot triage and audit."""
    from services.preflight_run_store import get_preflight_run as _get

    record = _get(run_id)
    if not record:
        raise HTTPException(status_code=404, detail=f"Preflight run '{run_id}' not found")
    return record


class ExplainRequest(PolicyFieldsModel):
    """A preflight result to explain (as returned by POST /preflight/run).

    Prefer ``run_id`` plus a slimed payload. The full Validate result is not
    required and must not be posted after a 1M-row scan (nginx client_temp warn).
    """

    preflight: dict[str, Any] = Field(default_factory=dict, description="Slimed preflight result dict")
    run_id: str | None = None
    dest_type: str | None = None
    validation_mode: str = "strict"
    use_llm: bool = Field(True, description="Reuse Datawrap Pilot LLM for a natural-language narrative when available")


@router.post("/explain")
def explain_preflight(body: ExplainRequest):
    """AI-assisted 'explain & suggest fix' for a preflight/validation result.

    Returns a structured, actionable explanation — what failed, which
    column/row/value/type, why, and concrete fixes plus machine-readable
    ``suggested_actions``. Works deterministically offline; reuses the Data
    Pilot LLM only to add a friendlier narrative when a provider is configured.
    """
    from services.validation_assistant import explain_validation, slim_preflight_for_explain

    payload = body.preflight if isinstance(body.preflight, dict) else {}
    run_id = str(body.run_id or payload.get("run_id") or "").strip()
    if run_id and not payload.get("blockers") and "passed" not in payload:
        from services.preflight_run_store import get_preflight_run as _get

        record = _get(run_id)
        if not isinstance(record, dict):
            # Another workspace's run answers like a missing one (review 3, body routes).
            raise HTTPException(status_code=404, detail="Preflight run not found")
        payload = record.get("result") or record.get("preflight") or record
    try:
        return explain_validation(
            slim_preflight_for_explain(payload),
            dest_kind=(body.dest_type or "").lower(),
            validation_mode=body.validation_mode,
            use_llm=body.use_llm,
        )
    except Exception as e:  # noqa: BLE001
        raise safe_http_exception(e, event="preflight.explain_preflight.failed", public_message="Couldn't explain the validation result.", status_code=500)


class OracleEmptySignRequest(BaseModel):
    """Studio's way to take an Oracle '' gate action (services.oracle_empty_not_null)."""

    #: The mapping pairs to sign on (``source``, ``target``, ``target_type``, ``transform``).
    mappings: list[dict[str, Any]] = Field(default_factory=list)
    #: ``{"option": "oracle_empty_as_null" | "oracle_empty_check_now", "columns": [...], "reason"?}``
    risk_acceptance: dict[str, Any] = Field(default_factory=dict)
    #: The destination table the contract or the Check now request is bound to.
    dest_table: str = ""
    #: The destination binding (connector, schema, table) the gate listed in its
    #: action's ``risk_acceptance.destination``; Studio sends it back as given.
    destination: dict[str, str] | None = None


_SIGN_FIELDS = ("source", "target", "target_type", "source_type", "transform")


@router.post("/oracle-empty/sign")
def sign_oracle_empty_action(body: OracleEmptySignRequest):
    """Sign "Create NULL-able" or issue "Check now" for the named columns; return what was added.

    The same signing ``risk_acceptance`` performs over MCP and the REST run
    form, for Studio, which keeps the returned ``empty_as_null_contract`` /
    ``empty_check_now`` on its mappings and sends them with the next
    ``/preflight/run``. With a signed-in user, the approval names that user;
    the body's ``approved_by`` is used only when authentication is off.
    """
    from services import oracle_empty_not_null as oe
    from services.workspace_filter import current_actor

    acceptance = dict(body.risk_acceptance or {})
    option = str(acceptance.get("option") or "").strip()
    if option not in {oe.OPTION, oe.CHECK_OPTION}:
        raise HTTPException(status_code=400, detail=(
            f"risk_acceptance.option must be {oe.OPTION} or {oe.CHECK_OPTION}. Nothing was signed."))
    from src.services.auth_service import auth_required

    actor = str(current_actor() or "").strip()
    if actor:
        acceptance["approved_by"] = actor
    elif auth_required():
        raise HTTPException(status_code=401, detail="Sign in to approve or check a column. Nothing was signed.")
    elif not str(acceptance.get("approved_by") or "").strip():
        acceptance["approved_by"] = "local operator (authentication is off)"
    maps = [{k: m.get(k) for k in _SIGN_FIELDS if m.get(k) is not None}
            for m in body.mappings if isinstance(m, dict)]
    if not maps:
        raise HTTPException(status_code=400, detail="Send the mappings to sign. Nothing was signed.")
    key = oe.CONTRACT_KEY if option == oe.OPTION else oe.CHECK_KEY
    if body.destination and not acceptance.get("destination"):
        acceptance["destination"] = dict(body.destination)
    try:
        signed = (oe.sign_empty_as_null(maps, acceptance, table=body.dest_table) if option == oe.OPTION
                  else oe.stamp_check_now(maps, acceptance, table=body.dest_table))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"option": option, "key": key, "signed": [
        {"source": m.get("source"), "target": m.get("target"), key: m[key]} for m in signed if m.get(key)
    ]}


class SchemaDriftRequest(PolicyFieldsModel):
    old_schema: dict[str, Any] = Field(default_factory=dict)
    new_schema: dict[str, Any] = Field(default_factory=dict)
    dest_db: str = ""
    schema_policy: str = "manual_review"


@router.post("/schema-drift")
async def classify_schema_drift(body: SchemaDriftRequest):
    """Classify schema evolution and stamp compatibility + pause/propagate/review."""
    from services.schema_drift import classify_schema_evolution_report

    try:
        return classify_schema_evolution_report(
            body.old_schema,
            body.new_schema,
            dest_db=body.dest_db or "",
            schema_policy=body.schema_policy or "manual_review",
        )
    except Exception as e:  # noqa: BLE001
        raise safe_http_exception(e, event="preflight.classify_schema_drift.failed", public_message="Couldn't classify the schema change.", status_code=500)


class CellPreviewRequest(BaseModel):
    headers: list[str] = Field(default_factory=list)
    sample_rows: list[list[Any]] = Field(default_factory=list)
    mappings: list[dict[str, Any]] = Field(default_factory=list)
    column_types: dict[str, str] = Field(default_factory=dict)
    sample_size: int = Field(25, ge=1, le=200)
    date_locale: str = ""
    number_locale: str = ""
    shape_recipe: dict[str, Any] | None = None
    # Same owner as /preflight/run and Execute: a typed source's numbers read
    # canonically (WIRE) when the operator declared no locale.
    source_kind: str = "file"
    source_type: str | None = None
    # The source a document recipe's drop lineage is read from (D443), when sent.
    source_connector_id: str | None = None
    source_table: str | None = None
    source_config: dict[str, Any] | None = None
    # Destination engine, so a VARCHAR(n) width counts units the way its writer does.
    dest_db: str = ""


@router.post("/preview-cells")
async def preview_quarantine_cells(body: CellPreviewRequest, http_request: Request):
    """Cell-level quarantine/coerce preview before transfer run.

    The recipe travels with the request for the same reason it travels with
    ``/preflight/run``: Execute transforms on the read, so a cell preview that
    scans raw values reports findings on values no writer will ever bind —
    ``Invalid integer: '22.43'`` on a column the approved recipe rounds to 22.
    A saved source connector is read with its stored credentials (the drop
    lineage, D443): authorized against its own workspace first, as Validate.
    """
    from fastapi.concurrency import run_in_threadpool

    from services.preflight_sample import source_flatten_record
    from services.transform_engine import preview_quarantine_cells as _preview
    from services.workspace_access import assert_connector_accessible

    assert_connector_accessible(http_request, body.source_connector_id)
    flatten_record = await run_in_threadpool(
        source_flatten_record,
        body.shape_recipe,
        source_format=body.source_type or "",
        source_connector_id=body.source_connector_id or "",
        source_config=body.source_config,
        source_table=body.source_table or "",
    )

    try:
        from services.transform_engine import (
            reset_active_date_locale,
            reset_active_number_locale,
            set_active_date_locale,
            set_active_number_locale,
        )

        from ..transfer.connector_capabilities import typed_wire_number_locale

        number_locale = body.number_locale or typed_wire_number_locale(
            body.source_kind, body.source_type or ""
        )
        locale_token = set_active_date_locale(body.date_locale)
        number_token = set_active_number_locale(number_locale)
        try:
            rows = [[("" if c is None else str(c)) for c in row] for row in body.sample_rows]
            headers = list(body.headers)
            column_types = dict(body.column_types)
            try:
                image = shaped_preflight_image(
                    body.shape_recipe,
                    columns=headers,
                    column_types=column_types,
                    sample_rows=[dict(zip(headers, row)) for row in rows],
                    flatten_record=flatten_record,
                )
            except ShapePreflightRefused as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc
            if image.applied:
                headers = image.columns
                column_types = image.column_types
                rows = [
                    [("" if row.get(h) is None else str(row.get(h))) for h in headers]
                    for row in (image.sample_rows or [])
                ]
            resolved_kind = resolve_preflight_source_kind(
                body.source_kind,
                source_connector_id=getattr(body, "source_connector_id", None),
                source_file_id=getattr(body, "source_file_id", None),
            )
            file_source = resolved_kind == "file"
            result = _preview(
                dest_db=body.dest_db,
                headers=headers,
                sample_rows=rows,
                mappings=body.mappings,
                column_types=column_types,
                sample_size=body.sample_size,
                empty_cells_as_null=file_source,
                database_extract=resolved_kind == "database",
            )
            if image.applied:
                result["transform_image"] = {
                    "recipe_hash": image.recipe_hash,
                    "sample_rows_in": image.rows_in,
                    "sample_rows_out": image.rows_out,
                    "sample_rows_removed": image.rows_removed,
                    "retyped_columns": image.retyped_columns,
                }
            return result
        finally:
            reset_active_number_locale(number_token)
            reset_active_date_locale(locale_token)
    except HTTPException:
        raise
    except Exception as e:  # noqa: BLE001
        raise safe_http_exception(e, event="preflight.preview_quarantine_cells.failed", public_message="Couldn't preview quarantined cells.", status_code=500)
