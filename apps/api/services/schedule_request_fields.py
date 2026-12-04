"""What a schedule body may carry, and the row filter every run applies (DW-D442).

POST /schedules accepted ``source_filter`` with 200 and dropped it: the request
model did not declare it, Pydantic ignored the unknown key, and every run
copied the rows the plan had filtered out under a green "Row fidelity
verified". Two rules close that class of defect:

* A schedule body names only fields the schedule keeps and its runs apply.
  Any other key is a 422 naming it (:func:`unknown_field_refusal`) — never
  accepted and discarded.
* The row filter is stored, returned and replayed on every run, and a route
  that cannot apply one refuses it at save time (:func:`schedule_filter_refusal`)
  — the same refusal Execute raises, plus CDC, whose change stream never
  evaluates ``source_filter``.

A schedule saved before filters were kept carries ``source_filter_recorded``
False: whatever filter its create body sent was discarded and cannot be
recovered (the create audit records the stored schedule, not the body), so it
is flagged (:data:`SOURCE_FILTER_NOT_RECORDED_NOTE`) until an owner states its
filter with a PATCH — ``{}`` for "no filter".
"""

from __future__ import annotations

import hashlib
import json
from typing import Any, Iterable, Mapping

#: The 422 code for a row filter a schedule cannot apply on every run.
SOURCE_FILTER_REFUSED_CODE = "SCHEDULE_SOURCE_FILTER_REFUSED"

SOURCE_FILTER_NOT_RECORDED_NOTE = (
    "This pipeline was saved before Datawrap kept a schedule's row filter. A row "
    "filter sent when it was created was discarded, so its runs copied every row. "
    "If it was meant to filter rows, set source_filter on the pipeline (PATCH) and "
    "remove the rows that should not be at the destination. Send source_filter {} "
    "to record that it has no filter."
)


def unknown_field_refusal(unknown: Iterable[str]) -> str:
    names = ", ".join(sorted(str(k) for k in unknown))
    return (
        f"Unknown schedule field(s): {names}. A schedule refuses a setting it would "
        "not keep and apply on every run, so nothing was saved. Remove the field(s), "
        "or use the names GET /schedules/{id} returns."
    )


def refuse_unknown_fields(data: Any, known: Iterable[str]) -> Any:
    """``data`` unchanged, or ValueError naming every key the model does not declare."""
    if isinstance(data, Mapping):
        allowed = set(known)
        unknown = [str(k) for k in data if str(k) not in allowed]
        if unknown:
            raise ValueError(unknown_field_refusal(unknown))
    return data


def schedule_filter_refusal(
    source_filter: Any, sync_mode: str | None, stream_contracts: Iterable[Any] | None = None
) -> str:
    """Why a schedule with this filter would not apply it on every run, or ``""`` (AC-3)."""
    if not source_filter:
        return ""
    if not isinstance(source_filter, Mapping):
        return "source_filter must be a filter object, for example {\"column\": \"id\", \"op\": \"ne\", \"value\": 7}."
    from services.source_filter_gate import source_filter_refusal

    return source_filter_refusal(dict(source_filter), sync_mode, stream_contracts)


def source_filter_digest(source_filter: Any) -> str:
    """A stable identity of a row filter ("" for none), for approval bindings."""
    if not source_filter:
        return ""
    try:
        from services.row_filter import canonical_filter_spec

        spec: Any = canonical_filter_spec(dict(source_filter))
    except (TypeError, ValueError):
        spec = source_filter
    text = json.dumps(spec, sort_keys=True, default=str, separators=(",", ":"))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def stored_filter_recorded(data: Mapping[str, Any]) -> bool:
    """Whether a stored schedule document states its row filter.

    A document written before filters were kept has neither key; one written
    since always has ``source_filter_recorded``.
    """
    if "source_filter_recorded" in data:
        return bool(data.get("source_filter_recorded"))
    return "source_filter" in data


def stored_source_filter(data: Mapping[str, Any]) -> dict[str, Any]:
    raw = data.get("source_filter")
    return dict(raw) if isinstance(raw, Mapping) else {}


__all__ = [
    "SOURCE_FILTER_NOT_RECORDED_NOTE",
    "SOURCE_FILTER_REFUSED_CODE",
    "refuse_unknown_fields",
    "schedule_filter_refusal",
    "source_filter_digest",
    "stored_filter_recorded",
    "stored_source_filter",
    "unknown_field_refusal",
]
