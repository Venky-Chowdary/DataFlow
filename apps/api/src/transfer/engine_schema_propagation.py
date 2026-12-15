"""Destination schema propagation, backfill and primary-key resolution (re-exported by src.transfer.engine)."""

from __future__ import annotations

from .models import EndpointConfig
from typing import Any
import logging

logger = logging.getLogger("src.transfer.engine")


class SchemaPropagationRefused(ValueError):
    """Datawrap's own refusal to evolve the destination (a breaking drift, an
    unapproved key widen). A product exception, so the job keeps its words
    whole instead of "cause not identified" (services.error_handling)."""


def _destination_schema_types(
    destination: EndpointConfig, sync_mode: str = ""
) -> dict[str, str]:
    """Introspect destination column types for schema-aware preflight and transforms.

    Relational overwrite keeps an existing table, so its live types stay in
    force. Engines that still drop and recreate return an empty type map.
    """
    from src.transfer.engine import (  # lazy: honours monkeypatches on the original module
        _engine_module,
    )
    schema, _exists = _engine_module._destination_schema_probe(
        destination, sync_mode=sync_mode
    )
    return schema


def _record_schema_propagation(
    mongo: Any,
    job_id: str,
    columns: list[str],
    mappings: list[dict[str, Any]],
    dest_schema_types: dict[str, str] | None,
    request: Any = None,
    sample_rows: list[dict[str, Any]] | None = None,
) -> None:
    """Say on the job which source columns the run added, and which it left out.

    A column added to an existing destination is applied silently otherwise,
    and a live source column no mapping covers simply never moves: the operator
    found out by reading the destination (D165). Both are named here, with the
    columns the operator declared omitted, so Gate-8 and the Trust Report can
    say which source columns the verified rows do not carry.

    A run that skips Validate never reaches G13, so the same predicate refuses
    it here, before the first write (``source_column_coverage``).
    """
    from services.mapping_constraints import write_mappings

    from .source_column_coverage import (
        refuse_unaccounted_without_validate,
        refuse_unapproved_add_without_validate,
        source_column_coverage,
        stamp_mid_run_column_policy,
    )

    if request is not None:
        stamp_mid_run_column_policy(request, dest_schema_types)

    live = {str(c).lower() for c in (dest_schema_types or {})}
    added = (
        [
            str(m.get("source") or "")
            for m in write_mappings(mappings)
            if str(m.get("target") or "").lower() not in live
        ]
        if live
        else []
    )
    if added and request is not None:
        # D438: an added column already holding values on rows earlier runs copied.
        from services.added_column_stale_rows import judge_added_columns

        judge_added_columns(
            request, added,
            record=lambda found: mongo.update_job_status(
                job_id, "running", added_column_stale_rows=found
            ),
            job_id=job_id,
        )
    from services.flatten_protection import coverage_lineage

    source = getattr(request, "source", None)
    lineage = coverage_lineage(
        str(getattr(source, "format", "") or ""), getattr(source, "extra", None),
        sample_rows, mappings,
    )
    coverage = source_column_coverage(columns, mappings, lineage)
    skipped = [str(c) for c in coverage["unaccounted"]]
    present = {str(c).strip().lower() for c in columns or []}
    omitted = list(
        dict.fromkeys(str(c) for c in coverage["omitted"] if str(c).strip().lower() in present)
    )
    carried = list(coverage.get("carried") or [])
    if not added and not skipped and not omitted and not carried:
        return
    if skipped:
        logger.warning(
            "Job %s: source column(s) %s are neither mapped nor declared omitted "
            "and will not be written",
            job_id,
            ", ".join(skipped),
        )
    mongo.update_job_status(
        job_id,
        "running",
        schema_propagation={
            "added_columns": added,
            "skipped_columns": skipped,
            "omitted_columns": omitted,
            "carried_columns": carried,
            "source_column_count": len(columns or []),
        },
    )
    refuse_unaccounted_without_validate(request, columns, mappings, lineage)
    refuse_unapproved_add_without_validate(request, columns, mappings, dest_schema_types)


def _forget_cached_table_shapes(*endpoints: Any) -> None:
    """A run reads the tables as they are now, not as an earlier run cached them."""
    from services.reflection_cache import invalidate_named_tables

    invalidate_named_tables(
        *(
            name
            for endpoint in endpoints
            for name in (
                getattr(endpoint, "table", None),
                getattr(endpoint, "collection", None),
            )
        )
    )


def _run_backfill_new_fields(
    request: Any,
    mappings: list[dict[str, Any]],
    dest_schema_types: dict[str, str] | None,
    dest_table_exists: bool | None,
) -> bool:
    """Whether the writer must evolve an existing destination (ADD COLUMN / widen).

    Asked of the evolved plan (what ``_apply_schema_auto_propagate`` stamped),
    not the request's pre-evolution copy. A destination that does not exist is
    created whole: the ``create_new`` stamps then describe CREATE TABLE, not an
    ADD COLUMN, so they must not arm the backfill lane (it would also forfeit
    the engine-copy fast path for every plain first run).
    """
    from src.transfer.engine import (  # lazy: honours monkeypatches on the original module
        effective_backfill_new_fields,
    )
    return effective_backfill_new_fields(
        backfill_new_fields=request.backfill_new_fields,
        schema_policy=request.schema_policy,
        mappings=None if dest_table_exists is False else mappings,
        dest_columns=list(dest_schema_types or {}) if dest_table_exists is True else None,
    )


def _mapping_review_waits_for_evolution(request: Any) -> bool:
    """Whether Execute's mapping review is decided after destination evolution.

    Map graded each pair against the destination as it stands, so a widened
    source column carries a lossy review raised against the narrower live
    carrier. Validate clears it by applying the approved evolution
    (``plan_destination_evolution``) before G4. Execute's review ran on the
    request's mappings before anything was planned and refused the run
    Validate had passed (D200). With evolution approved (the same
    ``destination_evolution_approved`` Validate asks), the review runs on the
    evolved plan in :func:`_apply_schema_auto_propagate`, which every write
    path goes through before it writes.
    """
    from services.schema_drift import (
        destination_evolution_approved,
        effective_schema_policy,
    )

    if not getattr(request, "mappings", None):
        return False
    policy = effective_schema_policy(
        getattr(request, "schema_policy", None),
        backfill_new_fields=bool(getattr(request, "backfill_new_fields", False)),
    )
    return destination_evolution_approved(
        policy, acknowledged=bool(getattr(request, "schema_drift_acknowledged", False))
    )


def _destination_is_managed(request: Any) -> bool:
    """True when the destination table carries Datawrap's ownership comment."""
    dest = getattr(request, "destination", None)
    if dest is None:
        return False
    table = str(getattr(dest, "table", "") or getattr(dest, "collection", "") or "")
    if not table:
        return False
    cfg = {
        "host": getattr(dest, "host", "") or "",
        "port": getattr(dest, "port", None),
        "database": getattr(dest, "database", "") or "",
        "username": getattr(dest, "username", "") or "",
        "password": getattr(dest, "password", "") or "",
        "schema": getattr(dest, "schema", "") or "",
        "connection_string": getattr(dest, "connection_string", "") or "",
        "ssl": bool(getattr(dest, "ssl", False)),
    }
    try:
        from services.managed_table import destination_table_is_managed

        return destination_table_is_managed(
            str(getattr(dest, "format", "") or ""),
            cfg,
            schema=str(cfg["schema"] or ""),
            table=table,
        )
    except Exception:
        return False


def destination_evolution_approved_for(request: Any) -> bool:
    """Whether this request's policy alone would apply destination evolution (propagate_*)."""
    from services.schema_drift import destination_evolution_approved, effective_schema_policy

    policy = effective_schema_policy(
        getattr(request, "schema_policy", None),
        backfill_new_fields=bool(getattr(request, "backfill_new_fields", False)),
    )
    return destination_evolution_approved(policy, acknowledged=False)


def _apply_schema_auto_propagate(
    *,
    request: Any,
    columns: list[str],
    schema: dict[str, str],
    mappings: list[dict[str, Any]],
    dest_schema_types: dict[str, str] | None,
) -> list[dict[str, Any]]:
    """Validate≡Execute schema auto-propagate — pause on hard-break, extend maps."""
    from services.schema_drift import strip_client_widen_stamps

    # Approved-widen stamps are planning's to set for this run, never a client's.
    mappings = strip_client_widen_stamps(mappings)
    planned = _plan_schema_auto_propagate(
        request=request,
        columns=columns,
        schema=schema,
        mappings=mappings,
        dest_schema_types=dest_schema_types,
    )
    if _mapping_review_waits_for_evolution(request):
        from services.mapping_pipeline import assert_mappings_executable

        assert_mappings_executable(planned)
    return planned


def _with_request_destination_ownership(fn: Any) -> Any:
    """Answer ``managed_table.destination_is_owned`` for ``request`` (probed on demand)."""
    import functools

    @functools.wraps(fn)
    def wrapped(*args: Any, **kwargs: Any) -> Any:
        from services.managed_table import destination_ownership

        request = kwargs.get("request")
        with destination_ownership(lambda: _destination_is_managed(request)):
            return fn(*args, **kwargs)

    return wrapped


@_with_request_destination_ownership
def _plan_schema_auto_propagate(
    *,
    request: Any,
    columns: list[str],
    schema: dict[str, str],
    mappings: list[dict[str, Any]],
    dest_schema_types: dict[str, str] | None,
) -> list[dict[str, Any]]:
    from src.transfer.engine import (  # lazy: honours monkeypatches on the original module
        _enrich_mappings_with_types,
        resolve_sync_contract,
        should_drop_destination_for_sync,
    )
    from services.schema_drift import (
        apply_propagate_mappings,
        detect_schema_drift,
        effective_schema_policy,
    )

    # Validate's policy, not the raw field: a backfill request is propagate.
    schema_policy = effective_schema_policy(
        getattr(request, "schema_policy", None),
        backfill_new_fields=bool(getattr(request, "backfill_new_fields", False)),
    )
    contract = resolve_sync_contract(getattr(request, "stream_contracts", None))
    from services.db_type_utils import dest_schema_is_recreated_on_overwrite

    clears_rows = should_drop_destination_for_sync(
        request_sync_mode=getattr(request, "sync_mode", None),
        contract_sync_mode=contract.sync_mode if contract else None,
    )
    dest_recreated = clears_rows and dest_schema_is_recreated_on_overwrite(
        str(getattr(getattr(request, "destination", None), "format", "") or "")
    )
    drift = detect_schema_drift(
        source_columns=columns,
        source_schema=schema,
        target_columns=list((dest_schema_types or {}).keys()),
        target_schema=dest_schema_types or {},
        mappings=mappings,
        destination_db_type=(getattr(request.destination, "format", "") or "").lower(),
        schema_policy=schema_policy,
        dest_recreated=dest_recreated,
    )
    evolution = drift.get("schema_evolution") or {}
    from services.schema_drift import (
        dest_key_charsets,
        dest_key_groups,
        dest_key_limit,
        execute_must_pause,
        propose_dest_widens,
    )

    # D107: detect_schema_drift ran without table_exists above, so its
    # live-contract lane never emitted destination-widen proposals. Emit them
    # here against the introspected destination types — additive widen_type
    # entries propagate/acknowledgement flows already understand.
    # One key-group source with Validate: the catalog PK, unique keys and
    # every index engine_preflight stamped on the destination, plus the key.
    _dest_extra = getattr(request.destination, "extra", None) or {}
    _key_groups = dest_key_groups(
        list(_dest_extra.get("primary_key_columns") or []),
        list(_dest_extra.get("unique_keys") or []),
        contract.primary_key if contract else None,
        _dest_extra.get("indexes_meta"),
    )
    _widen_props = propose_dest_widens(
        mappings,
        source_schema=schema,
        target_schema=dest_schema_types or {},
        dest_db=(getattr(request.destination, "format", "") or "").lower(),
        key_groups=_key_groups,
        max_part_bytes=dest_key_limit(_dest_extra.get("indexes_meta")),
        key_charsets=dest_key_charsets(_dest_extra.get("indexes_meta")),
    )
    if _widen_props:
        _additive = list(evolution.get("additive") or [])
        _have = {str(a.get("column") or "").lower() for a in _additive}
        _additive.extend(
            p for p in _widen_props
            if str(p.get("column") or "").lower() not in _have
        )
        evolution["additive"] = _additive

    acknowledged = bool(getattr(request, "schema_drift_acknowledged", False))
    if execute_must_pause(evolution, schema_drift_acknowledged=acknowledged):
        raise SchemaPropagationRefused(
            (drift.get("issues") or ["Breaking schema change — sync paused"])[0]
        )
    _key_props = [p for p in _widen_props or [] if p.get("key")]
    if _key_props and not acknowledged and destination_evolution_approved_for(request):
        # propagate_* approves additive evolution, never a key rewrite.
        from services.schema_drift import key_widen_approval_message

        raise SchemaPropagationRefused(key_widen_approval_message(_key_props))
    from services.db_type_utils import dest_declares_column_ddl
    from services.schema_drift import (
        PROPAGATE_POLICIES,
        adopt_unmapped_columns,
        destination_evolution_approved,
        plan_destination_evolution,
    )

    # The decision Validate made, from the same function and the same plan:
    # propagate (or a backfill request) evolves the destination automatically,
    # manual_review only after the acknowledgement; type_locked / pause_on_change
    # / block_all never ALTER. A document sink has no DDL, and a propagate
    # policy still carries a source column the stored map does not name (D462).
    dest_format = str(getattr(request.destination, "format", "") or "")
    declares_ddl = dest_declares_column_ddl(dest_format)
    # A document collection that exists can still come back with an empty
    # profile: the first sample raced and saw no documents (D462). table_exists
    # is already true in that probe. An empty profile on a sink that does not
    # exist yet stays a create from the stored map.
    from src.transfer.source_column_coverage import DEST_EXISTED_PROBE_KEY

    existed = (
        (getattr(request.destination, "extra", None) or {}).get(DEST_EXISTED_PROBE_KEY)
        is True
    )
    if (
        not declares_ddl
        and schema_policy in PROPAGATE_POLICIES
        and (dest_schema_types or existed)
    ):
        mappings, _adopted = adopt_unmapped_columns(
            mappings, source_columns=columns, source_schema=schema
        )
    elif (
        dest_schema_types
        and declares_ddl
        and destination_evolution_approved(schema_policy, acknowledged=acknowledged)
    ):
        mappings, _evolved_types, _ = plan_destination_evolution(
            mappings,
            source_columns=columns,
            source_schema=schema,
            dest_types=dest_schema_types,
            dest_db=(getattr(request.destination, "format", "") or "").lower(),
            adopt_unmapped=schema_policy in PROPAGATE_POLICIES,
            key_groups=_key_groups,
            max_part_bytes=dest_key_limit(_dest_extra.get("indexes_meta")),
            key_charsets=dest_key_charsets(_dest_extra.get("indexes_meta")),
            key_widens_approved=acknowledged,
        )
    if not evolution.get("should_propagate"):
        return mappings
    mappings, applied = apply_propagate_mappings(
        mappings,
        source_columns=columns,
        source_schema=schema,
        evolution=evolution,
        schema_policy=schema_policy,
    )
    if not applied:
        return mappings
    return _enrich_mappings_with_types(
        mappings,
        column_types=schema,
        dest_types=dest_schema_types,
    )


def _infer_primary_key(columns: list[str], mappings: list[dict[str, Any]]) -> str:
    """Infer the primary key target column for mirror/upsert/key-addressed transfers.

    Prefers ``id`` / ``*_id`` / ``uuid``, then natural keys (``code``, ``iso``,
    ``name``, ``sku``, …). Never invents a weak attribute like ``capital`` when
    no strong candidate exists — that caused Redis keys such as
    ``countries:Abu_Dhabi`` when column order put ``capital`` first.
    """
    if not columns:
        return ""
    from services.primary_key import infer_redis_conflict_columns

    target_cols = [
        str(m.get("target") or m.get("source") or "")
        for m in (mappings or [])
        if (m.get("target") or m.get("source"))
    ]
    if not target_cols:
        target_cols = list(columns)
    inferred = infer_redis_conflict_columns(target_cols, mappings or [], None)
    if inferred:
        return inferred[0]
    # Refuse first-column fallback — weak attrs must be set explicitly on Map.
    return ""


def _declared_destination_key(
    destination: EndpointConfig,
    mappings: list[dict[str, Any]],
) -> list[str]:
    """The destination table's declared primary key, when the write covers it.

    Read from the destination catalog probe, so this is evidence rather than the
    name-shape inference used for key-addressed sinks. Returns ``[]`` when the
    table declares no key or when any key column is unmapped — an upsert keyed on
    a column this write never supplies would silently insert duplicates.
    """
    declared = [
        str(col).strip()
        for col in ((destination.extra or {}).get("primary_key_columns") or [])
        if str(col or "").strip()
    ]
    if not declared:
        return []
    written = {
        str(m.get("target") or "").strip().lower()
        for m in (mappings or [])
        if str(m.get("target") or "").strip() and not m.get("intentional_omit")
    }
    if any(col.lower() not in written for col in declared):
        return []
    return declared
