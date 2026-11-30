"""Which CDC pipelines are live: the one rule freshness and the Overview share (D411).

A CDC poll stamps an in-process heartbeat per (schedule, stream, job). The
heartbeat of a run that finished, was paused, or belongs to a paused or
deleted schedule keeps ageing, and counting it raised "CDC heartbeat stale"
for pipelines nobody runs any more. Liveness is decided here from the shared
records (the job store and the schedule store), never from the heartbeat:

* a run that is still running (pending, queued, running, retrying) is live,
  whatever its schedule says: a stalled run is a real stall to act on;
* a run that ended (finished, failed, cancelled) or is paused is live only as
  the newest run of an enabled schedule, judged by the slot that should
  already have polled (:func:`heartbeat_overdue`): a source that is down fails
  every run before it polls while the scheduler keeps moving ``next_run_at``
  ahead, and that is a stall; a healthy schedule that polled on its last slot
  stays ok;
* a paused or deleted schedule, an older run of a schedule, or a job id the
  job store does not know is inactive and never counts toward critical or
  stale;
* when the job store or the schedule store cannot be read, a heartbeat that
  may belong to a live pipeline is kept as unverified, so a store outage
  never hides a stall;
* an enabled CDC schedule with no heartbeat at all (it never polled since it
  was created or resumed, or the API restarted) is seeded from the schedule
  store (:func:`unpolled_schedules`), so a route that fails before its first
  poll still alarms;
* a run that does not poll by design (a full resync, a non-CDC pass) keeps
  its slot: the next slot is measured from that run, not from the last poll.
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
    #: The first slot of the schedule's cadence after the last heartbeat: the run that should have polled.
    slot_after_beat: float | None = None
    #: The schedule's latest run failed (a run that fails before it polls leaves no heartbeat).
    failing: bool = False
    last_status: str = ""
    #: A run of the schedule started after this heartbeat's run (claimed now, or recorded since).
    dispatched_since: bool = False
    #: Seeded from the schedule store: no poll since ``SINCE_RESUME``, ``SINCE_CREATED`` or ``SINCE_START``.
    heartbeat_basis: str = ""
    #: Epoch seconds of that resume, creation or API start (seeded pipelines only).
    unpolled_since: float | None = None
    #: Seeded: a run of the schedule was recorded at or after ``unpolled_since``.
    ran_since: bool = False
    #: Seeded, a run in progress: its job's last sign of life (heartbeat, progress, else start), epoch seconds.
    run_seen_at: float | None = None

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


def read_jobs(job_ids: list[str]) -> dict[str, dict[str, Any]] | None:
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


def read_schedules() -> dict[str, Any] | None:
    """{schedule_id: schedule} from the schedule store, or None when it cannot be read."""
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


def _failed(status: Any) -> bool:
    text = str(status or "").strip().lower()
    return text in {"failed", "error"} or text.startswith("failed")


def _slot_after(sched: Any, heartbeat: float | None) -> float | None:
    """The first slot of the schedule's cadence after ``heartbeat`` (epoch), or None."""
    if heartbeat is None:
        return None
    from datetime import datetime, timezone

    try:
        from services.schedule_store import compute_next_run

        return _epoch(compute_next_run(
            str(getattr(sched, "interval", "") or ""), datetime.fromtimestamp(float(heartbeat), tz=timezone.utc),
            cron=str(getattr(sched, "cron", "") or ""), tz=str(getattr(sched, "timezone", "") or "UTC"),
        ))
    except Exception:  # noqa: BLE001 - an unreadable cadence falls back to next_run_at
        logger.info("CDC freshness: no cadence for schedule %s", getattr(sched, "id", ""), exc_info=True)
        return None


def _dispatched_since(sched: Any, job_id: str, heartbeat: float | None) -> bool:
    """Whether a run of ``sched`` started after the run that stamped this heartbeat."""
    running = str(getattr(sched, "running_job_id", "") or "").strip()
    if running and running != job_id:
        return True
    last_job = str(getattr(sched, "last_job_id", "") or "").strip()
    if not last_job or last_job == job_id:
        return False
    if job_id:
        return True
    last_run = _epoch(getattr(sched, "last_run_at", None))
    return heartbeat is None or last_run is None or last_run > float(heartbeat)


def is_cdc_schedule(sched: Any) -> bool:
    from src.transfer.source_column_coverage import is_cdc_route

    return is_cdc_route(sched)


def _polls_by_design(job: dict[str, Any] | None) -> bool | None:
    """Whether a run's request polls a CDC stream: False for a full resync or a non-CDC pass, None if unknown."""
    if not isinstance(job, dict):
        return None
    from types import SimpleNamespace

    req = job.get("transfer_request") if isinstance(job.get("transfer_request"), dict) else {}
    if req.get("historical_resync") or job.get("historical_resync"):
        return False
    mode = req.get("sync_mode") or job.get("sync_mode")
    if not mode and not req.get("stream_contracts"):
        return None
    from src.transfer.source_column_coverage import is_cdc_route

    return is_cdc_route(SimpleNamespace(sync_mode=mode, stream_contracts=req.get("stream_contracts")))


def _anchor(sched: Any, heartbeat: float | None, job_id: str, jobs: dict[str, dict[str, Any]] | None
            ) -> tuple[float | None, str]:
    """(instant, job) the next slot is measured from: the last poll, or a later run that keeps its slot.

    A run that does not poll by design and did not fail (a full resync) ran
    its slot; measuring from the last poll alarmed until the next CDC run
    polled.
    """
    last_job = str(getattr(sched, "last_job_id", "") or "").strip()
    last_run = _epoch(getattr(sched, "last_run_at", None))
    if (not last_job or last_job == job_id or last_run is None
            or _failed(getattr(sched, "last_status", ""))
            or (heartbeat is not None and last_run <= float(heartbeat))):
        return heartbeat, job_id
    if _polls_by_design((jobs or {}).get(last_job)) is False:
        return last_run, last_job
    return heartbeat, job_id


def _scheduled(sched: Any, heartbeat: float | None, base: dict[str, Any], job_id: str,
               jobs: dict[str, dict[str, Any]] | None = None) -> PipelineLiveness:
    last = str(getattr(sched, "last_status", "") or "").strip().lower()
    anchor, anchor_job = _anchor(sched, heartbeat, job_id, jobs)
    return PipelineLiveness(
        SCHEDULED, **base, due_at=_epoch(getattr(sched, "next_run_at", None)),
        slot_after_beat=_slot_after(sched, anchor),
        failing=_failed(last) or _failed(base.get("job_status")), last_status=last,
        dispatched_since=_dispatched_since(sched, anchor_job, anchor),
    )


_UNREAD: Any = object()


def job_ids_to_read(parts_by_key: dict[str, dict[str, str]], schedules: dict[str, Any] | None) -> list[str]:
    """Every job one freshness read needs, for a single job-store read.

    The run of each polled series; the newest run of each labelled schedule
    (a resync keeps its slot); and the newest and the in-progress run of
    each enabled CDC schedule (:func:`unpolled_schedules`).
    """
    ids = {_blank(p.get("job_id")) for p in parts_by_key.values()}
    for sid in {_blank(p.get("schedule_id")) for p in parts_by_key.values()} - {""}:
        ids.add(_blank(getattr((schedules or {}).get(sid), "last_job_id", "")))
    for sched in (schedules or {}).values():
        if bool(getattr(sched, "enabled", False)) and is_cdc_schedule(sched):
            ids.add(_blank(getattr(sched, "last_job_id", "")))
            ids.add(_blank(getattr(sched, "running_job_id", "")))
    return sorted(ids - {""})


def classify_pipelines(
    parts_by_key: dict[str, dict[str, str]],
    heartbeat_at: dict[str, float],
    *,
    schedules: dict[str, Any] | None = _UNREAD,
    jobs: dict[str, dict[str, Any]] | None = _UNREAD,
) -> dict[str, PipelineLiveness]:
    """Liveness of every labelled CDC series (``parts_by_key``: key -> its labels).

    ``schedules`` and ``jobs`` are :func:`read_schedules` and :func:`read_jobs`
    answers when the caller already has them (None: that store could not be
    read; ``jobs`` must cover :func:`job_ids_to_read`).
    """
    from services.job_list_view import schedule_id_from_job

    if schedules is _UNREAD:
        schedules = read_schedules()
    if jobs is _UNREAD:
        jobs = read_jobs(job_ids_to_read(parts_by_key, schedules))
    out: dict[str, PipelineLiveness] = {}
    for key, parts in parts_by_key.items():
        jid = _blank(parts.get("job_id"))
        sid = _blank(parts.get("schedule_id"))
        job = (jobs or {}).get(jid) if jid else None
        if not sid and job:
            sid = schedule_id_from_job(job)
        sched = (schedules or {}).get(sid) if sid else None
        enabled = sched is not None and bool(getattr(sched, "enabled", False))
        name = str(getattr(sched, "name", "") or "") if sched is not None else ""
        status = str((job or {}).get("status") or "").strip().lower()
        base = {"schedule_id": sid, "schedule_name": name, "job_status": status}
        beat = heartbeat_at.get(key)
        if jid and jobs is None:
            out[key] = PipelineLiveness(UNVERIFIED, "The job store could not be read.", **base)
        elif job and status in LIVE_RUN_STATUSES:
            out[key] = PipelineLiveness(RUNNING, **base)
        elif enabled:
            # The run ended, or retention purged its record: the enabled schedule is the pipeline.
            out[key] = _scheduled(sched, beat, base, jid, jobs)
        elif sid and schedules is None:
            out[key] = PipelineLiveness(UNVERIFIED, "The schedule store could not be read.", **base)
        elif jid and not job:
            out[key] = PipelineLiveness("job_missing", "The job store has no record of this run.", **base)
        elif sched is not None:
            out[key] = PipelineLiveness("schedule_paused", "Its schedule is paused.", **base)
        elif sid:
            out[key] = PipelineLiveness("schedule_deleted", "Its schedule was deleted.", **base)
        elif job:
            state = "paused_run" if status == "paused" else "finished"
            out[key] = PipelineLiveness(state, _ended_run_reason(status), **base)
        else:
            # Neither a run nor a schedule names it (a legacy, unlabelled poll).
            out[key] = PipelineLiveness(UNVERIFIED, "No run or schedule names this poll.", **base)
    return _supersede_older_runs(out, parts_by_key, heartbeat_at)


#: States whose heartbeat is history, never a pipeline that may still poll.
RETIRED_STATES = frozenset({"finished", "paused_run", "schedule_paused", "schedule_deleted", "superseded",
                            "job_missing"})


def _supersede_older_runs(
    out: dict[str, PipelineLiveness],
    parts_by_key: dict[str, dict[str, str]],
    heartbeat_at: dict[str, float],
) -> dict[str, PipelineLiveness]:
    """A schedule's pipeline is its newest run per stream; an older ended run is history."""
    newest: dict[tuple[str, str], tuple[float, str]] = {}
    for key, live in out.items():
        if live.state not in ACTIVE_STATES or not live.schedule_id:
            continue
        group = (live.schedule_id, _blank(parts_by_key[key].get("stream")))
        beat = float(heartbeat_at.get(key) or 0.0)
        if group not in newest or beat > newest[group][0]:
            newest[group] = (beat, key)
    for key, live in list(out.items()):
        if live.state not in {SCHEDULED, UNVERIFIED} or not live.schedule_id:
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
    silence. A scheduled pipeline between runs is silent by design, and its
    ``next_run_at`` is no measure (the scheduler moves it ahead on every claim
    and every back-off). It is stale when:

    * its latest run failed and the heartbeat is older than ``stale_after``
      (a source that is down fails every run before it polls);
    * a run started after the last poll, and the first slot of the cadence
      after that poll is more than ``stale_after`` late without a newer poll;
    * no run started since (the scheduler has not dispatched one) and the run
      it promised at ``next_run_at`` is more than ``stale_after`` late. A
      schedule resumed after a pause is due at its next slot, so it alarms
      only once it misses a poll there.

    An unverified poll keeps the plain rule.
    """
    if heartbeat is None or not live.active:
        return False
    age = now - float(heartbeat)
    if live.state != SCHEDULED:
        return age > stale_after
    if live.failing and age > stale_after:
        return True
    if live.dispatched_since and live.slot_after_beat is not None:
        return now - live.slot_after_beat > stale_after
    due = live.due_at
    return due is not None and now - due > stale_after and float(heartbeat) < due


# --- Enabled CDC schedules with no heartbeat at all --------------------------------------------

SINCE_RESUME = "since_resume"
SINCE_CREATED = "since_created"
SINCE_START = "since_start"


#: How long a schedule's run may go without a poll and without any sign of
#: life on its job record before it reads as hung (a first run that stops
#: before polling). The first poll of a CDC run waits for its initial
#: snapshot; a snapshot that keeps its job heartbeat never trips this.
#: No engine-wide snapshot or first-poll budget exists to reuse.
SNAPSHOT_ALLOWANCE_SECONDS = 2 * 3600.0


def _run_seen_at(sched: Any, jobs: dict[str, dict[str, Any]] | None) -> float | None:
    job = (jobs or {}).get(_blank(getattr(sched, "running_job_id", "")))
    for value in ((job or {}).get("heartbeat_at"), (job or {}).get("last_progress_at"),
                  (job or {}).get("started_at"), getattr(sched, "running_started_at", None)):
        seen = _epoch(value)
        if seen is not None:
            return seen
    return None


def unpolled_schedules(
    schedules: dict[str, Any] | None,
    polled: set[str],
    *,
    in_scope: Any,
    resumed_at: dict[str, float],
    started_at: float,
    jobs: dict[str, dict[str, Any]] | None = None,
) -> dict[str, PipelineLiveness]:
    """{schedule_id: liveness} of each enabled CDC schedule in scope that no heartbeat names.

    The heartbeat table is in-process and only a poll writes it, so a route
    that fails before its first poll since it was created, resumed or the
    API restarted had no row and freshness read n_a. Seeded from the
    schedules and jobs already read (``polled``: the schedule ids any
    heartbeat names; ``in_scope``: the caller's workspace test).
    ``resumed_at`` is when this process saw the schedule resumed;
    ``started_at`` when it started.
    """
    out: dict[str, PipelineLiveness] = {}
    for sid, sched in (schedules or {}).items():
        if (not sid or sid in polled or not bool(getattr(sched, "enabled", False))
                or not in_scope(str(getattr(sched, "workspace_id", "") or "")) or not is_cdc_schedule(sched)):
            continue
        created = _epoch(getattr(sched, "created_at", None))
        if sid in resumed_at:
            basis, since = SINCE_RESUME, resumed_at[sid]
        elif created is not None and created > started_at:
            basis, since = SINCE_CREATED, created
        else:
            basis, since = SINCE_START, started_at
        last = str(getattr(sched, "last_status", "") or "").strip().lower()
        last_run = _epoch(getattr(sched, "last_run_at", None))
        running = bool(_blank(getattr(sched, "running_job_id", "")) or getattr(sched, "running", False))
        # As the heartbeat path: no poll since ``since`` stands for the last poll; a resync keeps its slot.
        anchor, anchor_job = _anchor(sched, since, "", jobs)
        out[sid] = PipelineLiveness(
            SCHEDULED, schedule_id=sid, schedule_name=str(getattr(sched, "name", "") or ""),
            job_status="running" if running else "",
            due_at=_epoch(getattr(sched, "next_run_at", None)),
            slot_after_beat=_slot_after(sched, anchor),
            failing=_failed(last), last_status=last, heartbeat_basis=basis, unpolled_since=since,
            dispatched_since=_dispatched_since(sched, anchor_job, anchor),
            ran_since=last_run is not None and last_run >= since,
            run_seen_at=_run_seen_at(sched, jobs) if running else None,
        )
    return out


#: Why a seeded schedule is stale (:func:`unpolled_verdict`).
UNPOLLED_FAILED = "failed"
UNPOLLED_HUNG = "hung"
UNPOLLED_SLOT = "slot"
UNPOLLED_DUE = "due"


def unpolled_verdict(live: PipelineLiveness, *, now: float, stale_after: float) -> str | None:
    """Why a seeded schedule (no heartbeat since ``live.unpolled_since``) missed its poll, or None.

    * ``failed``: its latest run failed, and that run came after the resume,
      creation or start, or the first cadence slot since then is more than
      ``stale_after`` late. A failure from before a resume stays quiet for
      one slot; one from before a restart alarms at once.
    * ``hung``: a run is in progress and its job has shown no sign of life
      for more than ``max(stale_after, SNAPSHOT_ALLOWANCE_SECONDS)``.
    * ``slot``: a run that should have polled (not a resync) was recorded
      since, and the first slot since then is more than ``stale_after`` late.
      ``next_run_at`` is no measure here: the scheduler moves it on every claim.
    * ``due``: no run since, and the run promised at ``next_run_at`` is more
      than ``stale_after`` late (a scheduler that does not dispatch).

    A new schedule within its first slot and threshold stays ok.
    """
    slot_missed = live.slot_after_beat is not None and now - live.slot_after_beat > stale_after
    # After a restart the failure is still the route's current state: alarm at
    # once. Only a resume (a person's choice) or a new schedule waits one slot.
    if live.failing and (live.heartbeat_basis == SINCE_START or live.ran_since or slot_missed):
        return UNPOLLED_FAILED
    if live.job_status == "running":
        silent = live.run_seen_at is not None and now - live.run_seen_at > max(stale_after, SNAPSHOT_ALLOWANCE_SECONDS)
        return UNPOLLED_HUNG if silent else None
    if live.dispatched_since:
        return UNPOLLED_SLOT if slot_missed else None
    due = live.due_at if live.due_at is not None else live.slot_after_beat
    return UNPOLLED_DUE if due is not None and now - due > stale_after else None
