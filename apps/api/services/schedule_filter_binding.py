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


def _catalog_columns(payload: Mapping[str, Any]) -> tuple[list[str], bool] | None:
    """``(columns, sampled)`` of the source table, or None when it did not answer.

    ``sampled`` when the names come from a page of documents rather than a
    catalog (MongoDB's first 100 documents): a field missing from it may
    still exist.
    """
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
    if not out:
        return None
    return out, _catalog_is_sampled(info, connector_id)


def _catalog_is_sampled(info: Mapping[str, Any], connector_id: str) -> bool:
    """True for a document source (MongoDB, DynamoDB … ``SCHEMALESS_SOURCE_TYPES``).

    Only there is a field the catalog did not list legitimately possible. A
    CSV / Parquet / Avro / Excel object lists every column in its header, so a
    name it lacks is refused as on a SQL source (round 6), even though its
    types are sampled. The probe's ``sampled`` stamp decides only when the
    engine is unknown.
    """
    from services.dest_schema_authority import CARRIER_SAMPLED
    from services.filter_column_presence import is_document_engine

    engine = str(info.get("db_type") or info.get("format") or "")
    if not engine:
        try:
            from services.connector_store import get_connector

            saved = get_connector(connector_id)
            engine = str(getattr(saved, "type", "") or "") if saved is not None else ""
        except Exception:  # noqa: BLE001 - an unknown engine is judged by its catalog
            engine = ""
    if engine:
        return is_document_engine(engine)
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
    known = _known_columns(payload)
    # A name that is exactly a mapped or recorded source column is that column.
    # Any other name is judged against the catalog, never folded onto a mapped
    # column alone: on PostgreSQL the mapped ``code`` and an unmapped ``"CODE"``
    # are different columns.
    pending = [name for name in wanted if name not in known]
    found = _catalog_columns(payload) if pending else None
    if found is None:
        # The source did not answer (or every name is exact): names keep their
        # spelling, and the run matches them as it reads (exact, else a unique fold).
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
    bound, _ = rename_filter_columns(canonical, resolved)
    return _normalised(bound if bound is not None else canonical)


def _normalised(spec: dict[str, Any]) -> dict[str, Any]:
    from services.schedule_request_fields import filter_identity_spec

    return filter_identity_spec(spec)


__all__ = ["bind_schedule_filter"]
