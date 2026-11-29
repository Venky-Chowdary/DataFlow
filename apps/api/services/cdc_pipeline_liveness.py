"""Which CDC pipelines are live: the one rule freshness and the Overview share (D411).

A CDC poll stamps an in-process heartbeat per (schedule, stream, job). The
heartbeat of a run that finished, was paused, or belongs to a paused or
deleted schedule keeps ageing, and counting it raised "CDC heartbeat stale"
for pipelines nobody runs any more. Liveness is decided here from the shared
records (the job store and the schedule store), never from the heartbeat:

* a run that is still running (pending, queued, running, retrying) is live,
  whatever its schedule says: a stalled run is a real stall to act on;
* a run that ended (finished, failed, cancelled) or is paused is live only as
  the newest run of an enabled schedule; that pipeline is due again at the
  schedule's ``next_run_at``, so its heartbeat is stale only once that run is
  overdue (a resumed schedule alarms only after it misses a poll);
* a paused or deleted schedule, an older run of a schedule, or a job id the
  job store does not know is inactive and never counts toward critical or
  stale;
* when the job store cannot be read, a heartbeat is kept as unverified, so a
  store outage never hides a stall.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

logger = logging.getLogger(__name__)

#: Job statuses of a run that is still going.
LIVE_RUN_STATUSES = frozenset({"pending", "queued", "running", "retrying"})

RUNNING = "running"
SCHEDULED = "scheduled"
UNVERIFIED = "unverified"
ACTIVE_STATES = frozenset({RUNNING, SCHEDULED, UNVERIFIED})


@dataclass(frozen=True)
class PipelineLiveness:
    state: str
    reason: str = ""
    schedule_id: str = ""
    schedule_name: str = ""
    job_status: str = ""
    #: Epoch seconds the schedule is next due (scheduled pipelines only).
    due_at: float | None = None

    @property
    def active(self) -> bool:
        return self.state in ACTIVE_STATES


def _epoch(value: Any) -> float | None:
    from datetime import datetime, timezone

    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, datetime):
        return (value if value.tzinfo else value.replace(tzinfo=timezone.utc)).timestamp()
    if isinstance(value, str) and value.strip():
        try:
            parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        except ValueError:
            return None
        return (parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)).timestamp()
    return None


def _blank(value: str | None) -> str:
    text = str(value or "").strip()
    return "" if text == "_" else text


def _read_jobs(job_ids: list[str]) -> dict[str, dict[str, Any]] | None:
    """{job_id: job} from the job store, or None when the store cannot be read."""
    if not job_ids:
        return {}
    try:
        from services.mongodb_service import get_mongodb_service

        store = get_mongodb_service()
        store.get_database()  # ConnectionError when the store is down (get_jobs would answer {})
        return store.get_jobs(job_ids)
    except Exception:  # noqa: BLE001 - an unread store keeps every heartbeat, never hides one
        logger.warning("CDC freshness: the job store could not be read", exc_info=True)
        return None


def _read_schedules() -> dict[str, Any] | None:
    try:
        from services.schedule_store import list_schedules

        return {s.id: s for s in list_schedules()}
    except Exception:  # noqa: BLE001 - schedule state unknown: a run that ended is then inactive
        logger.warning("CDC freshness: the schedule store could not be read", exc_info=True)
        return None


def _ended_run_reason(status: str) -> str:
    if status == "paused":
        return "The run is paused."
    if status in {"failed", "cancelled"}:
        return f"The run {status}."
    return "The run finished."


def classify_pipelines(
    parts_by_key: dict[str, dict[str, str]],
    heartbeat_at: dict[str, float],
) -> dict[str, PipelineLiveness]:
    """Liveness of every labelled CDC series (``parts_by_key``: key -> its labels)."""
    from services.job_list_view import schedule_id_from_job

    job_ids = sorted({_blank(p.get("job_id")) for p in parts_by_key.values()} - {""})
    jobs = _read_jobs(job_ids)
    schedules = _read_schedules()
    out: dict[str, PipelineLiveness] = {}
    for key, parts in parts_by_key.items():
        jid = _blank(parts.get("job_id"))
        sid = _blank(parts.get("schedule_id"))
        job = (jobs or {}).get(jid) if jid else None
        if not sid and job:
            sid = schedule_id_from_job(job)
        sched = (schedules or {}).get(sid) if sid else None
        name = str(getattr(sched, "name", "") or "") if sched is not None else ""
        status = str((job or {}).get("status") or "").strip().lower()
        base = {"schedule_id": sid, "schedule_name": name, "job_status": status}
        if jid and jobs is None:
            out[key] = PipelineLiveness(UNVERIFIED, "The job store could not be read.", **base)
        elif job and status in LIVE_RUN_STATUSES:
            out[key] = PipelineLiveness(RUNNING, **base)
        elif jid and not job:
            out[key] = PipelineLiveness("job_missing", "The job store has no record of this run.", **base)
        elif sched is not None and bool(getattr(sched, "enabled", False)):
            out[key] = PipelineLiveness(SCHEDULED, **base, due_at=_epoch(getattr(sched, "next_run_at", None)))
        elif sched is not None:
            out[key] = PipelineLiveness("schedule_paused", "Its schedule is paused.", **base)
        elif sid and schedules is not None:
            out[key] = PipelineLiveness("schedule_deleted", "Its schedule was deleted.", **base)
        elif job:
            state = "paused_run" if status == "paused" else "finished"
            out[key] = PipelineLiveness(state, _ended_run_reason(status), **base)
        else:
            # Neither a run nor a schedule names it (a legacy, unlabelled poll).
            out[key] = PipelineLiveness(UNVERIFIED, "No run or schedule names this poll.", **base)
    return _supersede_older_runs(out, parts_by_key, heartbeat_at)


def _supersede_older_runs(
    out: dict[str, PipelineLiveness],
    parts_by_key: dict[str, dict[str, str]],
    heartbeat_at: dict[str, float],
) -> dict[str, PipelineLiveness]:
    """A schedule's pipeline is its newest run per stream; an older ended run is history."""
    newest: dict[tuple[str, str], tuple[float, str]] = {}
    for key, live in out.items():
        if live.state not in {RUNNING, SCHEDULED} or not live.schedule_id:
            continue
        group = (live.schedule_id, _blank(parts_by_key[key].get("stream")))
        beat = float(heartbeat_at.get(key) or 0.0)
        if group not in newest or beat > newest[group][0]:
            newest[group] = (beat, key)
    for key, live in list(out.items()):
        if live.state != SCHEDULED:
            continue
        group = (live.schedule_id, _blank(parts_by_key[key].get("stream")))
        if newest.get(group, (0.0, key))[1] != key:
            out[key] = PipelineLiveness(
                "superseded", "A newer run of its schedule polled since.",
                schedule_id=live.schedule_id, schedule_name=live.schedule_name, job_status=live.job_status,
            )
    return out


def heartbeat_overdue(
    live: PipelineLiveness, heartbeat: float | None, *, now: float, stale_after: float
) -> bool:
    """Whether a live pipeline missed its heartbeat.

    A running run polls continuously: stale after ``stale_after`` seconds of
    silence. A scheduled pipeline between runs is silent by design: it is
    stale only when its due run is more than ``stale_after`` seconds late and
    has not polled since it was due. An unverified poll keeps the plain rule.
    """
    if heartbeat is None or not live.active:
        return False
    if live.state == SCHEDULED:
        due = live.due_at
        return due is not None and now - due > stale_after and float(heartbeat) < due
    return now - float(heartbeat) > stale_after
