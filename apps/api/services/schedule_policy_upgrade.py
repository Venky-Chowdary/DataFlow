"""R6 grandfathering: existing keyed incremental_append schedules keep upsert, now explicit.

Before R6 a keyed schedule with no ``duplicate_policy`` ran as an upsert
whatever its sync mode, so a keyed incremental_append schedule merged changed
keys in place. R6 (owner decision) gives schedules created from now on the
mode's own default: an append keeps every version and refuses a repeated key.

Existing schedules must not change behaviour, and must not go red: one that
relied on the implicit upsert is stamped, once, with an explicit
``duplicate_policy = "upsert"`` when the store first reads it. The stamp is
recorded on the schedule (``policy_history``) and in the audit log
(``schedule.duplicate_policy.grandfathered``), so the behaviour is unchanged
and now visible. A schedule created after the change carries
``duplicate_policy_origin = "mode_default"`` and is never stamped.
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)

#: Created after R6: an empty policy means the sync mode's own default.
ORIGIN_MODE_DEFAULT = "mode_default"
#: An existing schedule stamped with the upsert it already ran with.
ORIGIN_GRANDFATHERED = "grandfathered_upsert"
AUDIT_ACTION = "schedule.duplicate_policy.grandfathered"
POLICY_HISTORY_LIMIT = 50

STAMP_REASON = (
    "Kept as upsert: this keyed incremental_append schedule was created before "
    "append schedules stopped defaulting to upsert, and ran as an upsert (one row "
    "per key). Its behaviour is unchanged; the policy is now explicit. Set "
    "duplicate_policy to append to keep every version instead."
)


def is_legacy(sched: Any) -> bool:
    """Created before R6 and not read since: no origin recorded."""
    return not str(getattr(sched, "duplicate_policy_origin", "") or "").strip()


def needs_stamp(sched: Any) -> bool:
    """A legacy keyed incremental_append schedule still relying on the implicit upsert."""
    from services.sync_cursor import normalize_sync_mode

    if not is_legacy(sched) or str(getattr(sched, "duplicate_policy", "") or "").strip():
        return False
    if not str(getattr(sched, "primary_key", "") or "").strip():
        return False
    return normalize_sync_mode(str(getattr(sched, "sync_mode", "") or ""), default="") == (
        "incremental_append"
    )


def _entry(frm: str, to: str, reason: str) -> dict[str, Any]:
    from services.schedule_clock import utc_now

    return {"at": utc_now().isoformat(), "field": "duplicate_policy", "from": frm, "to": to,
            "actor": "system", "reason": reason, "rule": "R6"}


def stamp(sched: Any) -> dict[str, Any] | None:
    """Give a schedule created before R6 its origin, once (in memory).

    Only one that is keyed incremental_append with no policy *at this moment*
    ran as an upsert: it is grandfathered with an explicit upsert and the
    history entry is returned. Every other one gets ``mode_default`` (its empty
    policy already followed its mode) and ``None`` is returned. A schedule that
    becomes keyed incremental_append later is never stamped "behaviour unchanged".
    """
    if needs_stamp(sched):
        entry = _entry("", "upsert", STAMP_REASON)
        sched.duplicate_policy = "upsert"
        sched.duplicate_policy_origin = ORIGIN_GRANDFATHERED
        history = [*list(getattr(sched, "policy_history", None) or []), entry]
        sched.policy_history = history[-POLICY_HISTORY_LIMIT:]
        return entry
    sched.duplicate_policy_origin = ORIGIN_MODE_DEFAULT
    return None


def mongo_conditional_stamp(coll: Any, sched: Any, before: dict[str, Any]) -> bool:
    """Write the stamp only if the stored document is still what it was judged on.

    ``sched`` carries the stamp (from :func:`stamp`); ``before`` the fields it
    was judged on. A concurrent edit that set a policy, changed the mode or the
    key, or stamped first, leaves the document alone; the next read judges again.
    Returns whether this call wrote it (the audit follows only then).
    """
    unset = {"$in": ["", None]}
    query: dict[str, Any] = {"_id": sched.id, "duplicate_policy_origin": unset}
    if sched.duplicate_policy_origin == ORIGIN_GRANDFATHERED:
        query.update(duplicate_policy=unset, sync_mode=before.get("sync_mode"),
                     primary_key=before.get("primary_key"))
    fields: dict[str, Any] = {"duplicate_policy_origin": sched.duplicate_policy_origin}
    if sched.duplicate_policy_origin == ORIGIN_GRANDFATHERED:
        fields.update(duplicate_policy=sched.duplicate_policy,
                      policy_history=list(sched.policy_history or []))
    result = coll.update_one(query, {"$set": fields, "$inc": {"version": 1}})
    return int(getattr(result, "modified_count", 0) or 0) == 1


RESET_REASON = (
    "Reset to the sync mode's own default: the {what} changed after this schedule's "
    "implicit upsert was made explicit (R6), so that stamp no longer describes it. "
    "Set duplicate_policy to upsert to keep one row per key."
)


def reset_on_edit(current: Any, merged: dict[str, Any], data: dict[str, Any]) -> None:
    """An edit of the sync mode or the key ends a grandfathered upsert (R6).

    Unless the same edit sets a policy, the schedule follows its new mode
    (``mode_default``), recorded in its history. A policy the user set is never
    touched.
    """
    if str(getattr(current, "duplicate_policy_origin", "") or "") != ORIGIN_GRANDFATHERED:
        return
    if "duplicate_policy" in data:
        merged["duplicate_policy_origin"] = "explicit"
        return
    changed = [k for k in ("sync_mode", "primary_key")
               if k in data and str(data.get(k) or "") != str(getattr(current, k, "") or "")]
    if not changed:
        return
    what = " and ".join("sync mode" if k == "sync_mode" else "key" for k in changed)
    merged["duplicate_policy"] = ""
    merged["duplicate_policy_origin"] = ORIGIN_MODE_DEFAULT
    merged["policy_history"] = [
        *list(merged.get("policy_history") or []),
        _entry(str(current.duplicate_policy or ""), "", RESET_REASON.format(what=what)),
    ][-POLICY_HISTORY_LIMIT:]


def audit(sched: Any, entry: dict[str, Any]) -> None:
    try:
        from services.audit_log import append_audit_event

        append_audit_event(
            action=AUDIT_ACTION,
            resource=f"schedule:{getattr(sched, 'id', '')}",
            actor="system",
            level="info",
            outcome="success",
            workspace_id=str(getattr(sched, "workspace_id", "") or "") or None,
            details={
                "schedule_id": getattr(sched, "id", ""),
                "schedule_name": getattr(sched, "name", ""),
                "sync_mode": getattr(sched, "sync_mode", ""),
                "primary_key": getattr(sched, "primary_key", ""),
                "duplicate_policy": {"from": entry["from"], "to": entry["to"]},
                "reason": entry["reason"],
            },
        )
    except Exception:  # noqa: BLE001 - the stamp itself is on the schedule
        logger.warning("grandfather audit for schedule %s not written", getattr(sched, "id", ""),
                       exc_info=True)
