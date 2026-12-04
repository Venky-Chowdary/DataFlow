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
    "This pipeline was saved before Datawrap kept a schedule's row filter. If a row "
    "filter was sent when it was created, it was not kept, and its runs copied every "
    "row. Most pipelines never sent one (the Schedules form, Transfer Studio and the "
    "Pilot had no way to). If this one was meant to filter rows, set source_filter on "
    "the pipeline (PATCH) and remove the rows that should not be at the destination. "
    "Send source_filter {} to record that it has no filter; this note then goes away."
)

#: Response fields a client cannot change. Sent back with a different value
#: they are refused by name; with the stored value they are ignored. Every
#: other field a schedule read returns and a write does not take is runtime
#: state or derived from fields the write does take, and is ignored with a
#: warning (it can move between a GET and the write that echoes it).
IDENTITY_READ_ONLY = frozenset({"id", "created_at", "acknowledgment_at", "source_filter_recorded"})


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


def _blank(value: Any) -> bool:
    return value is None or value == "" or value == [] or value == {}


def split_read_only_fields(data: Any, read_only: Iterable[str]) -> tuple[Any, dict[str, Any]]:
    """``(data without read-only keys, the read-only keys it carried)``.

    A schedule read (GET /schedules/{id}, a list row) returns fields a write
    does not take: its id, run counters, derived labels. Sending the read back
    with one field edited is a common automation pattern, so those keys are
    taken out before the unknown-field check (DW-D442 review).
    """
    if not isinstance(data, Mapping):
        return data, {}
    names = set(read_only)
    echoed = {str(k): v for k, v in data.items() if str(k) in names}
    if not echoed:
        return data, {}
    return {k: v for k, v in data.items() if str(k) not in names}, echoed


#: Identity fields that hold a timestamp: compared as instants, not spellings.
_IDENTITY_TIMESTAMPS = frozenset({"created_at", "acknowledgment_at"})


def _instant_ms(value: Any) -> Any:
    """``value`` as a UTC instant truncated to the millisecond, or None.

    A client echoes ``2026-12-04T06:00:00.123456+00:00`` back as JavaScript's
    ``2026-12-04T06:00:00.123Z`` (or drops the fraction's zeros, or writes
    ``Z``): the same instant, a different string (DW-D442 review round 3).
    A naive value is UTC, the zone the store writes.
    """
    from datetime import datetime, timezone

    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str) and value.strip():
        text = value.strip()
        if text[-1:] in {"Z", "z"}:
            text = text[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return None
    else:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    parsed = parsed.astimezone(timezone.utc)
    return parsed.replace(microsecond=parsed.microsecond // 1000 * 1000)


def _same_identity_value(key: str, sent: Any, stored: Any) -> bool:
    if sent == stored or (_blank(sent) and _blank(stored)):
        return True
    if key in _IDENTITY_TIMESTAMPS:
        a, b = _instant_ms(sent), _instant_ms(stored)
        return a is not None and a == b
    return False


def read_only_change_refusal(echoed: Mapping[str, Any], current: Mapping[str, Any] | None) -> str:
    """Why this write tries to change a field the server owns, or ``""``.

    Only :data:`IDENTITY_READ_ONLY` fields are judged, and only against a stored
    schedule: a create has nothing stored to change.
    """
    if current is None:
        return ""
    changed = []
    for key in sorted(IDENTITY_READ_ONLY & set(echoed)):
        sent, stored = echoed[key], current.get(key)
        if _same_identity_value(key, sent, stored):
            continue
        changed.append(f"{key} (stored {stored!r}, sent {sent!r})")
    if not changed:
        return ""
    hint = (
        " To record this pipeline's row filter, send source_filter (send {} for none)."
        if "source_filter_recorded" in echoed else ""
    )
    return (
        "Read-only schedule field(s) cannot be changed: " + "; ".join(changed)
        + ". Nothing was saved. Send them back as GET returned them, or leave them out." + hint
    )


def read_only_ignored_warning(echoed: Mapping[str, Any]) -> str:
    """The warning a write that carried read-only fields returns ("" for none)."""
    if not echoed:
        return ""
    return (
        "Ignored read-only field(s) the server sets: " + ", ".join(sorted(echoed))
        + ". They were not saved; GET returns their current values."
    )


def schedule_filter_shape_refusal(source_filter: Any) -> str:
    """Why ``source_filter`` is not a filter object a schedule can store, or ``""``."""
    if source_filter is None or isinstance(source_filter, Mapping):
        return ""
    return (
        f"source_filter must be a filter object, not {type(source_filter).__name__} "
        f"{source_filter!r}: for example {{\"column\": \"id\", \"op\": \"ne\", \"value\": 7}}, "
        "or {} for no filter. Nothing was saved."
    )


FILTER_CHANGE_FULL_PASS = (
    "The row filter changed, so the next run is a full pass: it re-reads the whole "
    "filtered source and upserts every row on the key. The incremental watermark is "
    "neither used nor moved by that run, so rows the new filter admits land even when "
    "they are older than the watermark."
)
FILTER_CHANGE_APPEND_NO_BACKFILL = (
    "The row filter changed. An incremental append reads only rows past its watermark, "
    "so rows the new filter admits that are older than the watermark are not copied "
    "(re-reading them would append rows that are already there a second time). To copy "
    "them, run a full_refresh_overwrite once, or use incremental_upsert with a key."
)


def filter_change_keeps_rows_note(sync_mode: str) -> str:
    return (
        f"If the new filter excludes rows an earlier run copied, they stay at the destination: "
        f"{sync_mode} inserts and updates rows but never deletes them. Each filtered run "
        "measures the destination rows outside the filter and reports how many there are. "
        "Remove them with one full_refresh_overwrite run, or delete them by hand."
    )


def filter_edit_warnings(
    previous: Any, new: Any, sync_mode: str | None, stream_contracts: Iterable[Any] | None = None,
) -> list[str]:
    """What a changed row filter means for this schedule's next run (DW-D442 review).

    The watermark of an incremental route was measured under the old filter, and
    upsert / append / incremental modes never delete, so the PATCH says what the
    next run does about rows the filter newly admits or newly excludes.
    """
    before = dict(previous) if isinstance(previous, Mapping) else {}
    after = dict(new) if isinstance(new, Mapping) else {}
    if source_filter_digest(before) == source_filter_digest(after):
        return []
    from services.sync_cursor import (
        is_overwrite_sync,
        normalize_sync_mode,
        requires_incremental,
        resolve_effective_sync_mode,
        resolve_sync_contract,
    )

    contract = resolve_sync_contract(list(stream_contracts or []))
    mode = normalize_sync_mode(
        resolve_effective_sync_mode(sync_mode or "", contract.sync_mode if contract else None),
        default="",
    )
    notes: list[str] = []
    if requires_incremental(mode):
        notes.append(FILTER_CHANGE_FULL_PASS if mode == "incremental_deduped" else FILTER_CHANGE_APPEND_NO_BACKFILL)
    if not is_overwrite_sync(mode):
        notes.append(filter_change_keeps_rows_note(str(sync_mode or mode)))
    return notes


def schedule_filter_refusal(
    source_filter: Any, sync_mode: str | None, stream_contracts: Iterable[Any] | None = None
) -> str:
    """Why a schedule with this filter would not apply it on every run, or ``""`` (AC-3)."""
    if not source_filter:
        return ""
    if not isinstance(source_filter, Mapping):
        return schedule_filter_shape_refusal(source_filter)
    from services.source_filter_gate import source_filter_refusal

    return source_filter_refusal(dict(source_filter), sync_mode, stream_contracts)


def _identity_node(node: Mapping[str, Any]) -> dict[str, Any]:
    for joiner in ("and", "or"):
        if joiner in node:
            children = [_identity_node(child) for child in node[joiner]]
            return children[0] if len(children) == 1 else {joiner: children}
    out: dict[str, Any] = {
        "column": node.get("column") or node.get("field"),
        # The evaluator reads ``operator`` first (row_filter._matches).
        "op": node.get("operator") or node.get("op") or "eq",
    }
    if "value" in node:
        out["value"] = node["value"]
    return out


def filter_identity_spec(source_filter: Any) -> dict[str, Any]:
    """One spelling of a row filter: ``column`` / ``op`` keys, word operators, and an
    ``and`` / ``or`` of one predicate written as that predicate.

    ``{"field": "id", "operator": "!=", "value": 7}``, ``{"and": [{"column": "id",
    "op": "ne", "value": 7}]}`` and ``{"column": "id", "op": "ne", "value": 7}`` keep
    the same rows, so they are one filter to an approval and a schedule (DW-D442).
    ValueError when the filter is not one the row filter can evaluate.
    """
    if not source_filter:
        return {}
    from services.row_filter import canonical_filter_spec

    return _identity_node(canonical_filter_spec(dict(source_filter)))


def source_filter_digest(source_filter: Any) -> str:
    """A stable identity of a row filter ("" for none), for approval bindings."""
    if not source_filter:
        return ""
    try:
        spec: Any = filter_identity_spec(source_filter)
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
    "filter_identity_spec",
    "FILTER_CHANGE_APPEND_NO_BACKFILL",
    "FILTER_CHANGE_FULL_PASS",
    "IDENTITY_READ_ONLY",
    "SOURCE_FILTER_NOT_RECORDED_NOTE",
    "SOURCE_FILTER_REFUSED_CODE",
    "filter_change_keeps_rows_note",
    "filter_edit_warnings",
    "read_only_change_refusal",
    "read_only_ignored_warning",
    "refuse_unknown_fields",
    "schedule_filter_shape_refusal",
    "split_read_only_fields",
    "schedule_filter_refusal",
    "source_filter_digest",
    "stored_filter_recorded",
    "stored_source_filter",
    "unknown_field_refusal",
]
