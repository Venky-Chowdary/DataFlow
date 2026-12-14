"""Whether a declared ``source_filter`` can be honoured on this run.

A source filter is how an operator keeps rows out of a destination (a tenant,
a region, a PII subset). A filter that is declared and then not applied is
over-delivery with a green result, so every surface asks the same question
before anything is read or written: the preflight gate that Validate / Plan
show, and Execute's own refusal (a programmatic run may skip preflight).

Two ways a filter cannot be honoured:

* its shape is not one :mod:`services.row_filter` can evaluate;
* the route does not apply row filters. ``mirror`` and ``scd2`` stage the
  whole source and merge it against the history stored at the destination: a
  filtered stage would read every row the filter leaves out as deleted at the
  source. They refuse a filter the way they refuse a pre-load transform recipe
  (:mod:`services.history_route_recipe`), rather than ignore it. ``cdc``
  replays the change log, which this evaluator never sees; its row filter is
  the source's ``cdc_row_filter``.
"""

from __future__ import annotations

from typing import Any, Iterable, Mapping

GATE_ID = "g_source_filter"
#: Sync modes whose streaming route stages the whole source and never applies
#: ``source_filter``.
UNFILTERED_SYNCS = frozenset({"full_refresh_mirror", "mirror", "scd2"})
#: Sync modes that replay the change log and never apply ``source_filter``.
CHANGE_LOG_SYNCS = frozenset({"cdc"})


def filter_shape_refusal(source_filter: Any) -> str:
    """Why this filter spec cannot be evaluated, or ``""``."""
    if not source_filter:
        return ""
    from services.row_filter import canonical_filter_spec

    try:
        canonical_filter_spec(source_filter)  # type: ignore[arg-type]
    except ValueError as exc:
        return (
            f"source_filter is refused: {exc} Nothing was read or written. A "
            "filter that cannot be evaluated is never treated as 'keep every row'."
        )
    return ""


def _sync_modes(sync_mode: str | None, stream_contracts: Iterable[Any] | None) -> set[str]:
    from services.sync_cursor import resolve_effective_sync_mode

    selected = [
        c for c in (stream_contracts or [])
        if isinstance(c, Mapping) and c.get("selected", True)
    ]
    if not selected:
        return {resolve_effective_sync_mode(sync_mode).lower()}
    return {
        resolve_effective_sync_mode(sync_mode, str(c.get("sync_mode") or "")).lower()
        for c in selected
    }


def filter_route_refusal(
    source_filter: Any, sync_mode: str | None, stream_contracts: Iterable[Any] | None = None
) -> str:
    """Why this route cannot apply a (valid) filter, or ``""``."""
    if not source_filter:
        return ""
    modes = _sync_modes(sync_mode, stream_contracts)
    if modes & CHANGE_LOG_SYNCS:
        return (
            "source_filter is not applied on the cdc route: the change-log reader "
            "replays every committed change, so the filter would be ignored. "
            "Nothing was read or written. Remove source_filter, set cdc_row_filter "
            "on the source, or pick a batch sync mode."
        )
    hit = sorted(modes & UNFILTERED_SYNCS)
    if not hit:
        return ""
    return (
        f"source_filter is not applied on the {hit[0]} route: it stages the whole "
        "source and merges it against the history stored on the destination, so "
        "a filtered read would treat every row the filter leaves out as deleted "
        "at the source. Nothing was read or written. Remove the filter for this "
        "sync mode (filter in a source view instead), or use full refresh / "
        "incremental append / upsert, which filter on the read."
    )


def assert_schedule_source_filter(
    payload: dict[str, Any], sync_mode: str, *, check_route: bool = True
) -> None:
    """D442: a schedule's row filter is stored canonical, or the save is refused.

    POST /schedules used to drop ``source_filter`` silently (the body model did
    not carry it), so every scheduled run wrote the rows the operator filtered
    out and reported verified. The schedule store calls this for every route
    (REST, MCP, GitOps). A route that cannot apply the filter (CDC, mirror,
    scd2 — Execute's own rule, per stream) is refused 422, never saved with the
    filter quietly ignored (AC-3).

    ``check_route`` is off for an edit that changes neither the filter, the
    sync mode nor the stream contracts, so pausing a stored row never trips.
    """
    from services.row_filter import canonical_filter_spec

    payload["source_filter"] = canonical_filter_spec(payload.get("source_filter"))
    refusal = check_route and filter_route_refusal(
        payload["source_filter"], sync_mode, payload.get("stream_contracts")
    )
    if refusal:
        from services.api_errors import ApiError

        raise ApiError(422, "SOURCE_FILTER_UNSUPPORTED_SYNC_MODE", refusal)


def schedule_filter_review_notice(review: str) -> str:
    """What an owner must check on a schedule stored before filters were kept, or ``""``."""
    if review != "required":
        return ""
    return (
        "This pipeline was saved before schedules kept their row filter. If it was "
        "planned with one, its runs did not apply it: check the destination for rows "
        "the filter should have left out, then save source_filter (an empty filter "
        "if none applies) to clear this notice."
    )


def source_filter_refusal(
    source_filter: Any, sync_mode: str | None, stream_contracts: Iterable[Any] | None = None
) -> str:
    """Execute's refusal for this filter on this route, or ``""``."""
    return filter_shape_refusal(source_filter) or filter_route_refusal(
        source_filter, sync_mode, stream_contracts
    )


def source_filter_gate(source_filter: Any, sync_mode: str | None) -> dict[str, Any] | None:
    """Preflight gate: the same refusal text Execute raises."""
    refusal = source_filter_refusal(source_filter, sync_mode)
    if not refusal:
        return None
    return {
        "id": GATE_ID,
        "status": "block",
        "message": refusal,
        "duration_ms": 0,
        "details": {"sync_mode": sync_mode, "kind": "source_filter"},
    }


def route_request_gate(
    shape_recipe: Any, sync_mode: str | None, source_filter: Any = None,
    stream_contracts: Iterable[Any] | None = None,
) -> dict[str, Any] | None:
    """The route gate preflight shows: a refused filter, else a refused recipe."""
    from services.multi_stream_plan import history_shape_route_gate

    return source_filter_gate(source_filter, sync_mode) or history_shape_route_gate(
        shape_recipe, sync_mode or "", stream_contracts
    )


def route_request_gates(
    shape_recipe: Any, sync_mode: str | None, source_filter: Any = None,
    stream_contracts: Iterable[Any] | None = None, mappings: Iterable[Any] | None = None,
    destination_config: Mapping[str, Any] | None = None,
    destination_table_exists: bool | None = None, destination_table: str = "",
    destination_db_type: str = "",
) -> list[dict[str, Any]]:
    """Every up-front plan blocker Execute re-checks in :func:`request_refusal` (R8)."""
    from services.dest_namespace import dest_namespace_gate
    from services.plan_execute_blockers import dest_schema_unread_gate, omitted_key_gate

    gates = [
        route_request_gate(shape_recipe, sync_mode, source_filter, stream_contracts),
        dest_schema_unread_gate(mappings),
        # D418: a key / cursor column the Map omits.
        omitted_key_gate(mappings, stream_contracts, sync_mode, destination_db_type),
        # D431 AC-3: a configured schema the server does not have (Oracle owner).
        dest_namespace_gate(destination_config, destination_table_exists, destination_table),
    ]
    return [g for g in gates if g]


def _key_mapping_refusal(request: Any) -> str:
    """Rule 4 on every route: a replayed mapper proposal onto ``_id`` or a key (D369)."""
    from services.key_column_guard import refuse_unapproved_key_mappings

    dest_extra = getattr(request.destination, "extra", None) or {}
    sets = [getattr(request, "mappings", None)]
    sets += [c.get("mappings") for c in getattr(request, "stream_contracts", None) or [] if isinstance(c, dict)]
    try:
        for mappings in sets:
            refuse_unapproved_key_mappings(mappings, dest_extra)
    except ValueError as exc:
        return str(exc)
    return ""


def request_refusal(request: Any) -> str:
    """Why Execute must not start this request, or ``""`` (checked before any write).

    One ordered list of the up-front refusals: a local-disk destination this
    deployment does not allow (D276), an unsafe destination identifier, a
    mapped target name the destination would rename or cut (G11), a source
    filter that cannot be honoured, and the plan blockers of
    :mod:`services.plan_execute_blockers` (a recipe on a history route, a
    Kafka column cursor, Map rows waiting on an unread destination schema).
    """
    from connectors.destination_naming import target_names_refusal
    from connectors.sql_identifiers import unsafe_destination_identifier_reason
    from services.local_file_policy import local_destination_refusal
    from services.plan_execute_blockers import execute_plan_refusal
    from services.target_name_legacy import (
        AdoptionUnverified,
        adopt_for_request,
        adopted_collision_refusal,
        legacy_field_policy_refusal,
        legacy_fields_refusal,
        selected_streams,
        streams_refusal,
    )

    dest = request.destination
    # map_target is the server's own record: an inbound one is dropped here,
    # first, for every route (security re-check F1a).
    from services.target_name_legacy import strip_request_map_targets

    strip_request_map_targets(request)
    from services.multi_stream_plan import repeated_stream_name_refusal

    # One contract per stream name: a twin decided which rows a stream wrote (B1).
    repeated = repeated_stream_name_refusal(getattr(request, "stream_contracts", None))
    if repeated:
        return repeated
    # G11: an existing table keeps the columns an earlier run named; the
    # mapping is retargeted before any read, write or Gate-8 digest.
    try:
        adopt_for_request(request)
    except AdoptionUnverified as exc:  # fail closed (re-review L2)
        return str(exc)
    refusal = (
        local_destination_refusal(dest)
        or legacy_field_policy_refusal(dest)
        or unsafe_destination_identifier_reason(
            str(dest.format or ""), str(dest.table or dest.collection or "")
        )
        or (
            # Multi-stream: each stream against its own object and Map rows.
            streams_refusal(request)
            if selected_streams(request)
            else target_names_refusal(str(dest.format or ""), getattr(request, "mappings", None))
            or adopted_collision_refusal(str(dest.format or ""), getattr(request, "mappings", None))
            or legacy_fields_refusal(request)
        )
        or source_filter_refusal(
            getattr(request, "source_filter", None),
            getattr(request, "sync_mode", None),
            getattr(request, "stream_contracts", None),
        )
        # The plan's g_shape_route / g9 Kafka cursor / g_dest_schema_unread (D417, D431, D422).
        or execute_plan_refusal(request)
        or _key_mapping_refusal(request)
        or ""
    )
    if not refusal and not selected_streams(request):
        # G11: this run's naming decision on its job (multi-stream: per stream).
        from services.naming_history import record_request_naming
        from services.target_name_legacy import writer_object_name

        record_request_naming(
            request, writer_object_name(dest, getattr(request, "source", None)))
    return refusal
