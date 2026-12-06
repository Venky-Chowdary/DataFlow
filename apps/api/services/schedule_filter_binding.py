"""A schedule's row filter, bound to the source's own columns at save (DW-D442 round 3).

A filter saved as typed — ``{"column": "ID", "op": "!="}`` against a column
``id`` — was stored with 201 and then failed every run (the run's proof read
the filter column under the wrong name and reported a fidelity collapse). The
Pilot bound its filter through the plan (``_ground_data_rules``); REST did not.

Here every filter column is resolved to the source's spelling: an exact name
among the schedule's mapping sources and its recorded source schema is kept;
any other name is judged against the live source catalog alone (read within
the key door's ``PROBE_SECONDS``): its exact column, else a case-insensitive
match only when exactly one catalog column matches. Two catalog columns that
differ only in case (PostgreSQL ``code`` and ``"CODE"``) are refused as
ambiguous, by name and with both candidates; a column the catalog does not
have is refused with the columns it has, unless the catalog is a sample of a
document source's fields (MongoDB, DynamoDB …), where it is kept as sent;
the run then warns that the field was absent. A
source that did not answer leaves the name as sent: the run matches it as it
reads (exact, else a unique fold). Operators and keys are
written in their canonical form (:func:`filter_identity_spec`).

A multi-stream schedule's one filter applies to every selected stream
(round 7), so each other selected stream's catalog is judged the same way and
a stream without the column is refused by name. Whether a catalog lists every
column is the run's own rule (:func:`columns_are_complete`): a JSON / JSONL /
XML object's keys are a sample, as a document source's are.

Save latency is bounded (round 8): every catalog probe of one save shares one
deadline, :func:`save_probe_seconds` (one key-door ``PROBE_SECONDS``), so a
save waits no longer than a single probe did, however many streams it
selects, and leaves at most one abandoned probe behind (the one in flight at
the deadline; D447 caps those per workspace). Probes run one after another
and stop when the source table's own catalog did not answer or the budget is
spent; query / procedure streams have no catalog and are not probed. What a
save leaves unchecked the run checks fail-closed, by name, before any stream
writes and again at each stream's own read
(:mod:`services.filter_column_presence`).
"""

from __future__ import annotations

import time
from typing import Any, Mapping

from services.schedule_mapping_contract import SchedulePlanBlocked
from services.schedule_request_fields import SOURCE_FILTER_REFUSED_CODE


def save_probe_seconds() -> float:
    """One deadline for every catalog probe of one save: one key-door
    ``PROBE_SECONDS`` (round 8; see the module doc)."""
    from services import upsert_key_door

    return float(upsert_key_door.PROBE_SECONDS)


def _left(deadline: float) -> float:
    return max(0.0, deadline - time.monotonic())


def _refuse(message: str) -> SchedulePlanBlocked:
    return SchedulePlanBlocked(422, SOURCE_FILTER_REFUSED_CODE, message, extra={"field": "source_filter"})


def _resolve(name: str, universe: list[str]) -> tuple[str, list[str]]:
    """``(column, [])`` for an exact name or a case-fold unique in ``universe``;
    ``("", candidates)`` otherwise (none, or two columns that differ only in case)."""
    if name in universe:
        return name, []
    folded = sorted({n for n in universe if n.lower() == name.lower()})
    return (folded[0], []) if len(folded) == 1 else ("", folded)


def _known_columns(payload: Mapping[str, Any]) -> list[str]:
    from services.schedule_mapping_contract import persisted_mapping_rows

    names = [str(m.get("source") or "").strip() for m in persisted_mapping_rows(payload.get("mappings"))]
    schema = payload.get("source_schema")  # {column: declared type}, recorded by an earlier run
    if isinstance(schema, Mapping):
        names.extend(str(col).strip() for col in schema)
    return [n for n in dict.fromkeys(names) if n]


def _catalog_columns(payload: Mapping[str, Any], table: str = "", *,
                     seconds: float | None = None) -> tuple[list[str], bool] | None:
    """``(columns, sampled)`` of the source table (or of stream ``table``), or None when it did not answer.

    ``sampled`` when the names are not every column the object has: a page of
    documents (MongoDB's first 100) or the keys of a JSON / JSONL / XML
    object's first records. A field missing from it may still exist.
    """
    from services.schedule_source_probe import _callable_source

    if _callable_source(dict(payload)):
        return None  # a query / procedure result has no catalog to bind against
    connector_id = str(payload.get("source_connector_id") or "").strip()
    table = table or str(payload.get("source_table") or "").strip()
    if not connector_id or not table:
        return None
    from services.upsert_key_door import read_source_catalog

    info = read_source_catalog(connector_id, table, seconds=seconds)
    if not isinstance(info, Mapping):
        return None
    out = []
    for col in info.get("columns") or []:
        name = str(col.get("name") if isinstance(col, Mapping) else col or "").strip()
        if name:
            out.append(name)
    if not out:
        return None
    # The object's name rides on the catalog: ``_catalog_is_sampled(info, connector_id)``.
    return out, _catalog_is_sampled({**info, "catalog_table": table}, connector_id)


def _catalog_is_sampled(info: Mapping[str, Any], connector_id: str) -> bool:
    """True when the catalog may not list every column (round 7: the run's own rule).

    Completeness is :func:`services.filter_column_presence.columns_are_complete`,
    the rule the run refuses by: a SQL catalog and a header file (CSV, Parquet,
    Avro, Excel …) list every column, so a name they lack is refused at save. A
    document source (MongoDB, DynamoDB …) and a JSON / JSONL / XML object list
    the fields of the records they sampled, so a sparse field the sample missed
    is kept as sent, as the run keeps it. The probe's ``sampled`` stamp decides
    only when the engine is unknown. The object is ``info["catalog_table"]``
    (the name read), else the catalog's own ``table``.
    """
    from services.dest_schema_authority import CARRIER_SAMPLED
    from services.filter_column_presence import catalog_is_complete

    engine = str(info.get("db_type") or info.get("format") or "")
    if not engine:
        try:
            from services.connector_store import get_connector

            saved = get_connector(connector_id)
            engine = str(getattr(saved, "type", "") or "") if saved is not None else ""
        except Exception:  # noqa: BLE001 - an unknown engine is judged by its catalog
            engine = ""
    if engine:
        table = str(info.get("catalog_table") or info.get("table") or "")
        return not catalog_is_complete(engine, table)
    authority = info.get("schema_authority")
    return isinstance(authority, Mapping) and any(
        str(v or "").strip().lower() == CARRIER_SAMPLED for v in authority.values()
    )


def bind_schedule_filter(payload: Mapping[str, Any]) -> dict[str, Any] | None:
    """The payload's ``source_filter`` bound to the source's columns, or None when it has none.

    Raises a 422 naming the column when the source's catalog was read and has
    no such column, and naming the operator when it is not one the filter knows.
    """
    spec = payload.get("source_filter")
    if not isinstance(spec, Mapping) or not spec:
        return None
    from services.filter_destination_audit import rename_filter_columns
    from services.row_filter import canonical_filter_spec, filter_columns

    try:
        canonical = canonical_filter_spec(dict(spec))
    except (TypeError, ValueError) as exc:
        raise _refuse(f"source_filter: {exc} Nothing was saved.") from None
    wanted = [c for c in dict.fromkeys(filter_columns(canonical)) if c]
    if not wanted:
        return canonical
    deadline = time.monotonic() + save_probe_seconds()
    known = _known_columns(payload)
    # A name that is exactly a mapped or recorded source column is that column.
    # Any other name is judged against the catalog, never folded onto a mapped
    # column alone: on PostgreSQL the mapped ``code`` and an unmapped ``"CODE"``
    # are different columns.
    pending = [name for name in wanted if name not in known]
    found = _catalog_columns(payload, seconds=_left(deadline)) if pending else None
    if found is None:
        # The source did not answer (or every name is exact): names keep their
        # spelling, and the run matches them as it reads (exact, else a unique fold).
        # When the source table itself did not answer, the other streams are
        # not probed either: the run checks them (round 8, save latency).
        if not pending:
            _refuse_stream_without_columns(payload, wanted, deadline)
        return _normalised(canonical)
    catalog, sampled = found
    resolved: dict[str, str] = {name: name for name in wanted if name in known}
    unknown: list[str] = []
    ambiguous: list[str] = []
    for name in pending:
        # Twins are judged within the catalog alone (round 5): the mapping's
        # ``code`` and Oracle's introspected ``CODE`` are one column spelled
        # twice, not two columns that make ``Code`` ambiguous.
        actual, candidates = _resolve(name, catalog)
        if actual:
            resolved[name] = actual
        elif candidates:
            ambiguous.append(f"{name} (matches {', '.join(candidates)})")
        elif sampled:
            # A document source's catalog is a sample of its fields: a field
            # the first documents lack may still exist. Kept as sent; the run
            # reads it where it is, and the audit cannot measure what it was
            # not shown.
            resolved[name] = name
        else:
            unknown.append(name)
    if ambiguous:
        raise _refuse(
            f"source_filter names {'; '.join(ambiguous)} in source table {payload.get('source_table')!r}: "
            "those columns differ only in letter case, so the filter could apply to either. Nothing "
            "was saved. Name the column exactly as the source spells it."
        )
    if unknown:
        listed = ", ".join(catalog[:20]) + (" …" if len(catalog) > 20 else "")
        raise _refuse(
            f"source_filter names column(s) {', '.join(unknown)} that source table "
            f"{payload.get('source_table')!r} does not have, so no run could apply it. "
            f"Nothing was saved. Columns it has: {listed}."
        )
    _refuse_stream_without_columns(payload, list(resolved.values()), deadline)
    bound, _ = rename_filter_columns(canonical, resolved)
    return _normalised(bound if bound is not None else canonical)


def _other_selected_streams(payload: Mapping[str, Any]) -> list[str]:
    """Selected ``stream_contracts`` names other than ``source_table`` (each read with the run's filter)."""
    from services.sync_cursor import resolve_selected_sync_contracts

    contracts = payload.get("stream_contracts")
    if not isinstance(contracts, list) or not contracts:
        return []
    primary = str(payload.get("source_table") or "").strip()
    try:
        selected = resolve_selected_sync_contracts([c for c in contracts if isinstance(c, Mapping)])
    except Exception:  # noqa: BLE001 - a malformed contract is refused by its own check
        return []
    from services.multi_stream_plan import contract_for_stream, patches_for_stream

    names = [str(c.name or "").strip() for c in selected]
    # A query / procedure stream has no catalog: its own SELECT's header is
    # judged at the run (round 8), not probed here.
    return [n for n in dict.fromkeys(names) if n and n != primary
            and patches_for_stream(contract_for_stream(contracts, n))[0] is None]


def _refuse_stream_without_columns(payload: Mapping[str, Any], columns: list[str], deadline: float) -> None:
    """422 naming each selected stream whose catalog lacks a filter column (round 7).

    A schedule's one ``source_filter`` applies to every selected stream, so
    every selected stream must have its column: on a stream without it the
    predicate compared NULL (``city is_null`` copied the stream whole). Each
    other stream's catalog is judged as the source table's is: exact, else a
    unique case fold; two columns that differ only in case are ambiguous; a
    sampled catalog keeps a name it did not list; a stream that does not answer
    is left to the run, which refuses it by name before any stream writes.
    The probes share the save's ``deadline``: once it is spent the rest are
    left to the run (round 8).
    """
    from services.row_filter import filter_read_column

    wanted = [c for c in dict.fromkeys(columns) if c]
    if not wanted:
        return
    problems: list[str] = []
    for stream in _other_selected_streams(payload):
        if _left(deadline) <= 0:
            break
        found = _catalog_columns(payload, stream, seconds=_left(deadline))
        if found is None:
            continue
        catalog, sampled = found
        for name in wanted:
            if filter_read_column(catalog, name):
                continue
            _actual, candidates = _resolve(name, catalog)
            if candidates:
                problems.append(f"{name!r} matches {', '.join(candidates)} in stream {stream!r} (they differ "
                                "only in letter case)")
            elif not sampled:
                listed = ", ".join(catalog[:20]) + (" …" if len(catalog) > 20 else "")
                problems.append(f"stream {stream!r} has no column {name!r} (columns it has: {listed})")
    if problems:
        raise _refuse(
            f"source_filter applies to every selected stream, and {'; '.join(problems)}. A run would "
            "compare those rows against NULL. Nothing was saved. Fix the filter's column name, or "
            "deselect the stream that lacks it."
        )


def _normalised(spec: dict[str, Any]) -> dict[str, Any]:
    from services.schedule_request_fields import filter_identity_spec

    return filter_identity_spec(spec)


__all__ = ["bind_schedule_filter"]
