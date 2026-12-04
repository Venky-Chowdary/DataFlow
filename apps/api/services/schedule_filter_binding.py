"""A schedule's row filter, bound to the source's own columns at save (DW-D442 round 3).

A filter saved as typed — ``{"column": "ID", "op": "!="}`` against a column
``id`` — was stored with 201 and then failed every run (the run's proof read
the filter column under the wrong name and reported a fidelity collapse). The
Pilot bound its filter through the plan (``_ground_data_rules``); REST did not.

Here every filter column is resolved to the source's spelling: an exact name
among the schedule's mapping sources, its recorded source schema and the live
source catalog (read, within the key door's ``PROBE_SECONDS``, whenever a name
is not an exact hit), else a case-insensitive match only when exactly one
column across all of them matches. Two columns that differ only in case
(PostgreSQL ``code`` and ``"CODE"``) are refused as ambiguous, by name and
with both candidates; a column the catalog does not have is refused with the
columns it has. A source that did not answer leaves the name as sent: the run
matches it as it reads (exact, else a unique fold). Operators and keys are
written in their canonical form (:func:`filter_identity_spec`).
"""

from __future__ import annotations

from typing import Any, Mapping

from services.schedule_mapping_contract import SchedulePlanBlocked
from services.schedule_request_fields import SOURCE_FILTER_REFUSED_CODE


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


def _catalog_columns(payload: Mapping[str, Any]) -> list[str] | None:
    from services.schedule_source_probe import _callable_source

    if _callable_source(dict(payload)):
        return None  # a query / procedure result has no catalog to bind against
    connector_id = str(payload.get("source_connector_id") or "").strip()
    table = str(payload.get("source_table") or "").strip()
    if not connector_id or not table:
        return None
    from services.upsert_key_door import read_source_catalog

    info = read_source_catalog(connector_id, table)
    if not isinstance(info, Mapping):
        return None
    out = []
    for col in info.get("columns") or []:
        name = str(col.get("name") if isinstance(col, Mapping) else col or "").strip()
        if name:
            out.append(name)
    return out or None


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
    known = _known_columns(payload)
    # A name that is not an exact source column is resolved against the
    # catalog too, never folded onto a mapped column alone: on PostgreSQL the
    # mapped ``code`` and an unmapped ``"CODE"`` are different columns.
    catalog = _catalog_columns(payload) if any(name not in known for name in wanted) else None
    if catalog is None:
        # The source did not answer (or every name is exact): names keep their
        # spelling, and the run matches them as it reads (exact, else a unique fold).
        return _normalised(canonical)
    universe = list(dict.fromkeys([*known, *catalog]))
    resolved: dict[str, str] = {}
    unknown: list[str] = []
    ambiguous: list[str] = []
    for name in wanted:
        actual, candidates = _resolve(name, universe)
        if actual:
            resolved[name] = actual
        elif candidates:
            ambiguous.append(f"{name} (matches {', '.join(candidates)})")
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
    bound, _ = rename_filter_columns(canonical, resolved)
    return _normalised(bound if bound is not None else canonical)


def _normalised(spec: dict[str, Any]) -> dict[str, Any]:
    from services.schedule_request_fields import filter_identity_spec

    return filter_identity_spec(spec)


__all__ = ["bind_schedule_filter"]
