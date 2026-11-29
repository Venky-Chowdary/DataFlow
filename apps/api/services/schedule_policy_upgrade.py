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
from datetime import datetime, timezone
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
    """Created before R6: no origin recorded."""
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


def stamp(sched: Any) -> dict[str, Any]:
    """Make the implicit upsert explicit on ``sched`` (in memory); returns the history entry."""
    entry = {
        "at": datetime.now(timezone.utc).isoformat(),
        "field": "duplicate_policy",
        "from": "",
        "to": "upsert",
        "actor": "system",
        "reason": STAMP_REASON,
        "rule": "R6",
    }
    sched.duplicate_policy = "upsert"
    sched.duplicate_policy_origin = ORIGIN_GRANDFATHERED
    history = [*list(getattr(sched, "policy_history", None) or []), entry]
    sched.policy_history = history[-POLICY_HISTORY_LIMIT:]
    return entry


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
