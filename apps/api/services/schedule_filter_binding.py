"""A schedule's row filter, bound to the source's own columns at save (DW-D442 round 3).

A filter saved as typed — ``{"column": "ID", "op": "!="}`` against a column
``id`` — was stored with 201 and then failed every run (the run's proof read
the filter column under the wrong name and reported a fidelity collapse). The
Pilot bound its filter through the plan (``_ground_data_rules``); REST did not.

Here every filter column is resolved to the source's spelling — exactly, then
by a unique case-insensitive match — against the schedule's mapping sources,
its recorded source schema and, for a name neither holds, the live source
catalog (read within the key door's ``PROBE_SECONDS``). Operators are written
in their canonical form. A column the catalog was read without is refused by
name with the columns it has; a source that did not answer leaves the name to
the run, which matches it the same way.
"""

from __future__ import annotations

from typing import Any, Mapping

from services.schedule_mapping_contract import SchedulePlanBlocked
from services.schedule_request_fields import SOURCE_FILTER_REFUSED_CODE


def _refuse(message: str) -> SchedulePlanBlocked:
    return SchedulePlanBlocked(422, SOURCE_FILTER_REFUSED_CODE, message, extra={"field": "source_filter"})


def _index(names: list[str]) -> dict[str, str]:
    """``{name: name, lower: name}``, leaving out lower-case names two columns share."""
    out = {n: n for n in names}
    lowered: dict[str, set[str]] = {}
    for n in names:
        lowered.setdefault(n.lower(), set()).add(n)
    for low, spellings in lowered.items():
        if len(spellings) == 1:
            out.setdefault(low, next(iter(spellings)))
    return out


def _resolve(wanted: list[str], index: Mapping[str, str]) -> tuple[dict[str, str], list[str]]:
    resolved: dict[str, str] = {}
    missing: list[str] = []
    for name in wanted:
        actual = index.get(name) or index.get(name.lower())
        if actual:
            resolved[name] = actual
        else:
            missing.append(name)
    return resolved, missing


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
    resolved, missing = _resolve(wanted, _index(_known_columns(payload)))
    if missing:
        catalog = _catalog_columns(payload)
        if catalog is not None:
            more, missing = _resolve(missing, _index(catalog))
            resolved.update(more)
            if missing:
                listed = ", ".join(catalog[:20]) + (" …" if len(catalog) > 20 else "")
                raise _refuse(
                    f"source_filter names column(s) {', '.join(missing)} that source table "
                    f"{payload.get('source_table')!r} does not have, so no run could apply it. "
                    f"Nothing was saved. Columns it has: {listed}."
                )
    # Columns the source did not answer for keep their spelling; the run matches
    # them the same way (a unique case-insensitive match).
    bound, _ = rename_filter_columns(canonical, {**{m: m for m in missing}, **resolved})
    return bound if bound is not None else canonical


__all__ = ["bind_schedule_filter"]
