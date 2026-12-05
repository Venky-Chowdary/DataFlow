"""In-process Prometheus-compatible ops metrics for Datawrap transfers.

Exposes counters/gauges for job outcomes, quarantine, CDC lag, and reconcile
results without requiring an external APM dependency. Scrapable at ``GET /metrics``.
JSON snapshot + per-pipeline lag at ``GET /ops/freshness``.
"""

from __future__ import annotations

import threading
import time
from typing import Any

from services.workspace_filter import WorkspaceFilter

_lock = threading.Lock()

_counters: dict[str, float] = {  # nosec B105
    "dataflow_jobs_total": 0.0,
    "dataflow_jobs_completed_total": 0.0,
    "dataflow_jobs_failed_total": 0.0,
    "dataflow_jobs_quarantine_total": 0.0,
    "dataflow_rows_processed_total": 0.0,
    "dataflow_rows_quarantined_total": 0.0,
    "dataflow_reconcile_pass_total": 0.0,
    "dataflow_reconcile_fail_total": 0.0,
    "dataflow_cdc_polls_total": 0.0,
    "dataflow_cdc_fallback_query_total": 0.0,
}

_gauges: dict[str, float] = {
    "dataflow_cdc_lag_seconds": 0.0,
    "dataflow_cdc_lag_bytes": 0.0,
    "dataflow_jobs_running": 0.0,
}

# Labeled series: metric_name -> {label_key -> value}
_labeled_gauges: dict[str, dict[str, float]] = {
    "dataflow_pipeline_lag_seconds": {},
    "dataflow_pipeline_lag_bytes": {},
}
_labeled_counters: dict[str, dict[str, float]] = {
    "dataflow_pipeline_cdc_polls_total": {},
}
_pipeline_heartbeat: dict[str, float] = {}
# Label keys stay Prometheus-shaped (schedule/stream/job). Workspace is a
# parallel stamp so Overview / Pipelines can withhold another tenant's lag
# without rewriting the scrape series.
_pipeline_workspace: dict[str, str] = {}
#: When each series was first classified retired (D411); a poll or a live classification clears it.
_pipeline_retired_at: dict[str, float] = {}
#: CDC schedules this process saw paused, and when it then saw each resumed.
_schedule_paused_seen: set[str] = set()
_schedule_resumed_at: dict[str, float] = {}
#: The heartbeat table starts empty here: a schedule with no poll since is "no heartbeat since start".
_PROCESS_STARTED_AT = time.time()


def _inc(name: str, amount: float = 1.0) -> None:
    with _lock:
        _counters[name] = float(_counters.get(name, 0.0)) + amount


def _set_gauge(name: str, value: float) -> None:
    with _lock:
        _gauges[name] = float(value)


def _label_key(*, schedule_id: str = "", stream: str = "", job_id: str = "") -> str:
    sid = (schedule_id or "").strip() or "_"
    st = (stream or "").strip() or "_"
    jid = (job_id or "").strip() or "_"
    return f"schedule_id={sid},stream={st},job_id={jid}"


def record_job_outcome(
    *,
    status: str,
    records: int = 0,
    quarantined: int = 0,
    reconcile_ok: bool | None = None,
) -> None:
    """Record a finished job for scrapeable ops metrics."""
    _inc("dataflow_jobs_total")
    st = (status or "").lower()
    if st in {"completed", "completed_with_quarantine", "success"}:
        _inc("dataflow_jobs_completed_total")
    elif st in {"failed", "cancelled", "error"}:
        _inc("dataflow_jobs_failed_total")
    if quarantined > 0 or st == "completed_with_quarantine":
        _inc("dataflow_jobs_quarantine_total")
    if records:
        _inc("dataflow_rows_processed_total", float(records))
    if quarantined:
        _inc("dataflow_rows_quarantined_total", float(quarantined))
    if reconcile_ok is True:
        _inc("dataflow_reconcile_pass_total")
    elif reconcile_ok is False:
        _inc("dataflow_reconcile_fail_total")


def record_validate_execute(outcome: str) -> None:
    """Count one run of the Validate-vs-Execute ledger by outcome class."""
    safe = "".join(ch for ch in str(outcome or "unvalidated") if ch.isalnum() or ch == "_")[:30]
    _inc("dataflow_validate_execute_runs_total")
    _inc(f"dataflow_validate_execute_{safe or 'unvalidated'}_total")


def record_terminal_job_transition(
    *,
    previous_status: str | None,
    status: str,
    records: int = 0,
    quarantined: int = 0,
    reconcile_ok: bool | None = None,
) -> None:
    """Record metrics only when a job first enters a terminal status."""
    try:
        from services.job_status import is_terminal
    except ImportError:  # pragma: no cover
        from src.services.job_status import is_terminal

    if not is_terminal(status) or is_terminal(previous_status):
        return
    record_job_outcome(
        status=status,
        records=records,
        quarantined=quarantined,
        reconcile_ok=reconcile_ok,
    )


def record_cdc_poll(
    *,
    lag_seconds: float | None = None,
    lag_bytes: int | None = None,
    lag_basis: str | None = None,
    used_query_fallback: bool = False,
    schedule_id: str = "",
    stream: str = "",
    job_id: str = "",
    workspace_id: str = "",
) -> None:
    _inc("dataflow_cdc_polls_total")
    if used_query_fallback:
        _inc("dataflow_cdc_fallback_query_total")
    key = _label_key(schedule_id=schedule_id, stream=stream, job_id=job_id)
    ws = (workspace_id or "").strip()
    with _lock:
        _labeled_counters.setdefault("dataflow_pipeline_cdc_polls_total", {})
        _labeled_counters["dataflow_pipeline_cdc_polls_total"][key] = (
            float(_labeled_counters["dataflow_pipeline_cdc_polls_total"].get(key, 0.0)) + 1.0
        )
        _pipeline_heartbeat[key] = time.time()
        _pipeline_retired_at.pop(key, None)
        if ws:
            _pipeline_workspace[key] = ws
        # Only stamp second-lag gauge when proven (not heartbeat invent).
        if lag_seconds is not None and lag_seconds >= 0:
            _gauges["dataflow_cdc_lag_seconds"] = float(lag_seconds)
            _labeled_gauges.setdefault("dataflow_pipeline_lag_seconds", {})
            _labeled_gauges["dataflow_pipeline_lag_seconds"][key] = float(lag_seconds)
        elif lag_seconds is None:
            # Clear stale "0 from heartbeat" invent — unknown until proven.
            _labeled_gauges.setdefault("dataflow_pipeline_lag_seconds", {})
            _labeled_gauges["dataflow_pipeline_lag_seconds"].pop(key, None)
        if lag_bytes is not None and int(lag_bytes) >= 0:
            _gauges["dataflow_cdc_lag_bytes"] = float(int(lag_bytes))
            _labeled_gauges.setdefault("dataflow_pipeline_lag_bytes", {})
            _labeled_gauges["dataflow_pipeline_lag_bytes"][key] = float(int(lag_bytes))
        if lag_basis:
            _labeled_gauges.setdefault("dataflow_pipeline_lag_basis_code", {})
            # Encode basis as small int for scrape; UI uses job fields.
            _basis_code = {"commit_ts": 1, "wal_bytes": 2, "unknown": 0}.get(
                str(lag_basis), 0
            )
            _labeled_gauges["dataflow_pipeline_lag_basis_code"][key] = float(_basis_code)


def set_running_jobs(count: int) -> None:
    _set_gauge("dataflow_jobs_running", float(max(0, count)))


def snapshot(workspace_filter: WorkspaceFilter | None = None) -> dict[str, Any]:
    """Every in-process metric, or — with ``workspace_filter`` — only the
    per-pipeline series whose proven workspace the filter allows. Process-wide
    counters and gauges have no workspace, so a filtered view omits them."""
    with _lock:
        snap = {
            "counters": dict(_counters),
            "gauges": dict(_gauges),
            "pipeline_lag_seconds": dict(_labeled_gauges.get("dataflow_pipeline_lag_seconds", {})),
            "pipeline_lag_bytes": dict(_labeled_gauges.get("dataflow_pipeline_lag_bytes", {})),
            "pipeline_polls_total": dict(_labeled_counters.get("dataflow_pipeline_cdc_polls_total", {})),
            "pipeline_heartbeat_at": dict(_pipeline_heartbeat),
            "scraped_at": time.time(),
        }
    if workspace_filter is None or workspace_filter.is_everything:
        return snap
    snap["counters"] = {}
    snap["gauges"] = {}
    for series in ("pipeline_lag_seconds", "pipeline_lag_bytes", "pipeline_polls_total", "pipeline_heartbeat_at"):
        snap[series] = {
            key: value
            for key, value in snap[series].items()
            if _pipeline_in_freshness_scope(key, _series_parts(key), workspace_filter)
        }
    return snap


def _series_parts(key: str) -> dict[str, str]:
    return dict(p.split("=", 1) for p in key.split(",") if "=" in p)


def _workspace_of_pipeline(key: str, parts: dict[str, str]) -> str:
    """Proven workspace for a labeled CDC sample, or empty if unproven.

    Stamp from ``record_cdc_poll`` wins. An unstamped (legacy in-process)
    sample may still belong to this workspace when the schedule or job says
    so; unknown ownership stays empty so a scoped read withholds it.
    """
    stamped = (_pipeline_workspace.get(key) or "").strip()
    if stamped:
        return stamped
    sid = (parts.get("schedule_id") or "").strip()
    if sid and sid != "_":
        try:
            from services.schedule_store import get_schedule

            sched = get_schedule(sid)
            if sched is not None:
                return str(getattr(sched, "workspace_id", "") or "").strip()
        except Exception:
            pass
    jid = (parts.get("job_id") or "").strip()
    if jid and jid != "_":
        try:
            from services.mongodb_service import get_mongodb_service

            job = get_mongodb_service().get_job(jid)
            if isinstance(job, dict):
                return str(job.get("workspace_id") or "").strip()
        except Exception:
            pass
    return ""


def _pipeline_in_freshness_scope(
    key: str, parts: dict[str, str], workspace_filter: WorkspaceFilter
) -> bool:
    if workspace_filter.is_everything:
        return True
    return workspace_filter.matches(_workspace_of_pipeline(key, parts))


def reset_pipeline_metrics() -> None:
    """Forget every CDC pipeline series and the process CDC lag gauges.

    The supported reset for tests (``tests/conftest.py`` calls it around each
    test): the per-pipeline state is process-global, so one test's polls
    otherwise age into another test's freshness view. Job, row and HTTP
    counters are kept.
    """
    with _lock:
        for series in _labeled_gauges.values():
            series.clear()
        for series in _labeled_counters.values():
            series.clear()
        _pipeline_heartbeat.clear()
        _pipeline_workspace.clear()
        _pipeline_retired_at.clear()
        _schedule_paused_seen.clear()
        _schedule_resumed_at.clear()
        _gauges["dataflow_cdc_lag_seconds"] = 0.0
        _gauges["dataflow_cdc_lag_bytes"] = 0.0


#: A retired pipeline's series (a finished or paused run, a paused or deleted
#: schedule, an older run, a purged record) is forgotten once it has been
#: classified retired on every read for this long, timed from the first read
#: that found it retired, never from its heartbeat's age: a brief pause of a
#: schedule that has been failing for days, or one read that missed the
#: schedule, must not drop it from freshness for good. The newest heartbeat
#: of an enabled schedule, a running run and an unverified poll never retire.
RETIRE_AFTER_SECONDS = 24 * 3600.0


def _retire(liveness: dict[str, Any], beats: dict[str, float], now: float) -> None:
    from services.cdc_pipeline_liveness import RETIRED_STATES

    with _lock:
        old = []
        for key, live in liveness.items():
            if live.state not in RETIRED_STATES or _pipeline_heartbeat.get(key) != beats.get(key):
                # Live again, or it polled since this read: retired continuously no more.
                _pipeline_retired_at.pop(key, None)
            elif now - _pipeline_retired_at.setdefault(key, now) > RETIRE_AFTER_SECONDS:
                old.append(key)
        for key in old:
            for table in (_labeled_gauges, _labeled_counters):
                for series in table.values():
                    series.pop(key, None)
            _pipeline_heartbeat.pop(key, None)
            _pipeline_workspace.pop(key, None)
            _pipeline_retired_at.pop(key, None)


def _observe_resumes(schedules: dict[str, Any] | None, polled: set[str], now: float) -> dict[str, float]:
    """Note schedules seen paused and then enabled; {schedule_id: resumed at} of those not polled since."""
    if schedules is None:
        return {}
    with _lock:
        for sid in set(_schedule_resumed_at) - set(schedules):
            _schedule_resumed_at.pop(sid, None)
        _schedule_paused_seen.intersection_update(schedules)
        for sid, sched in schedules.items():
            if not bool(getattr(sched, "enabled", False)):
                _schedule_paused_seen.add(sid)
                _schedule_resumed_at.pop(sid, None)
            elif sid in _schedule_paused_seen:
                _schedule_paused_seen.discard(sid)
                _schedule_resumed_at[sid] = now
            if sid in polled:
                _schedule_resumed_at.pop(sid, None)
        return dict(_schedule_resumed_at)


def _unpolled_rows(
    schedules: dict[str, Any] | None, jobs: dict[str, dict[str, Any]] | None, keys: set[str],
    liveness: dict[str, Any], workspace_filter: WorkspaceFilter, *, now: float, stale_after: float,
) -> list[dict[str, Any]]:
    """Rows for enabled CDC schedules no heartbeat names that missed their poll (D411).

    Seeded from the schedules and jobs this read already loaded. A schedule within its
    first slot and the threshold is not listed: nothing is late yet.
    """
    from services.cdc_lag_honesty import BYTE_CRITICAL, BYTE_WARN
    from services.cdc_pipeline_liveness import unpolled_schedules, unpolled_verdict

    polled = {live.schedule_id for live in liveness.values() if live.schedule_id}
    polled |= {_series_parts(key).get("schedule_id", "") for key in keys} - {"", "_"}
    resumed = _observe_resumes(schedules, polled, now)
    seeds = unpolled_schedules(
        schedules, polled, resumed_at=resumed, started_at=_PROCESS_STARTED_AT, jobs=jobs,
        in_scope=lambda ws: workspace_filter.is_everything or workspace_filter.matches(ws),
    )
    rows = []
    for sid, live in seeds.items():
        verdict = unpolled_verdict(live, now=now, stale_after=stale_after)
        if verdict is None:
            continue
        sched = schedules[sid]
        rows.append({
            "schedule_id": sid, "schedule_name": live.schedule_name or None, "stream": "_",
            "job_id": str(getattr(sched, "last_job_id", "") or "") or "_",
            "workspace_id": str(getattr(sched, "workspace_id", "") or "") or None,
            "active": True, "liveness": live.state, "inactive_reason": None,
            "due_at": live.due_at, "missed_slot_at": live.slot_after_beat,
            "schedule_failing": live.failing, "schedule_last_status": live.last_status or None,
            "heartbeat_basis": live.heartbeat_basis, "no_heartbeat_since": live.unpolled_since,
            "unpolled_reason": verdict, "run_seen_at": live.run_seen_at,
            "lag_seconds": None, "lag_bytes": None, "lag_basis": None, "polls_total": 0.0,
            "heartbeat_at": None, "heartbeat_age_seconds": None, "heartbeat_stale": True,
            "stale": True, "severity": "critical",
            "byte_warn_threshold": BYTE_WARN, "byte_critical_threshold": BYTE_CRITICAL,
        })
    return rows


_UNPOLLED_TITLE = {
    "since_resume": ("No CDC heartbeat since resume", "the schedule was resumed"),
    "since_created": ("No CDC heartbeat since the schedule was created", "the schedule was created"),
    "since_start": ("No CDC heartbeat since start", "Datawrap started"),
}


def _unpolled_alert_text(p: dict[str, Any], *, stale_after: float, now: float) -> tuple[str, str]:
    from services.cdc_pipeline_liveness import SNAPSHOT_ALLOWANCE_SECONDS

    title, since = _UNPOLLED_TITLE[p["heartbeat_basis"]]
    reason = p.get("unpolled_reason")
    if reason == "failed":
        why = f"the schedule's latest run {p.get('schedule_last_status') or 'failed'}."
    elif reason == "hung":
        silent = max(0.0, now - float(p.get("run_seen_at") or now))
        allowance = max(stale_after, SNAPSHOT_ALLOWANCE_SECONDS)
        why = (f"its run in progress has shown no sign of life for {silent:.0f}s and has not polled "
               f"(allowance {allowance:.0f}s).")
    else:
        slot = p.get("missed_slot_at") if reason == "slot" else (p.get("due_at") or p.get("missed_slot_at"))
        late = max(0.0, now - float(slot or now))
        why = f"a run was due {late:.0f}s ago and has not polled (threshold {stale_after:.0f}s)."
    return title, f"No CDC poll heartbeat since {since}: {why}"


#: Labels of the one figure an alert's headline and detail both name (D411 AC-3).
HEARTBEAT_AGE = "heartbeat age"
MEASURED_LAG = "measured lag"


def _pipeline_severity(
    lag_f: float | None, byte_f: int | None, *, warn: float, critical: float, heartbeat_stale: bool
) -> tuple[str, Any]:
    """(severity, the lag observation) from proven lag evidence and a missed heartbeat."""
    from services.cdc_lag_honesty import fold_evidence_severity, observe_cdc_lag, severity_from_byte_lag

    # Re-derive severity — never treat missing seconds + fresh heartbeat as ok.
    obs = observe_cdc_lag(
        last_event_commit_at=None,
        last_heartbeat_at=None,
        replication_lag_bytes=byte_f,
        max_lag_warn_seconds=warn,
        max_lag_critical_seconds=critical,
    )
    if lag_f is not None:
        sec_sev = "critical" if lag_f > critical else "warn" if lag_f > warn else "ok"
        severity = fold_evidence_severity(obs.get("freshness_severity"), sec_sev)
    else:
        severity = str(obs.get("freshness_severity") or "unknown")
        byte_sev = severity_from_byte_lag(byte_f)
        if byte_sev:
            severity = fold_evidence_severity(severity, byte_sev)
    if heartbeat_stale:
        severity = fold_evidence_severity(severity, "critical")
    return severity, obs


def _freshness_alert(
    p: dict[str, Any], *, warn: float, critical: float, stale_after: float, now: float
) -> dict[str, Any]:
    """One alert; ``lag_figure_seconds`` is the number its detail names, labelled (D411 AC-3)."""
    from services.cdc_lag_honesty import BYTE_CRITICAL, BYTE_WARN

    stream = p["stream"]
    on = f" on {stream}" if stream not in {"", "_"} else ""
    figure: float | None = None
    label: str | None = None
    if p.get("heartbeat_basis") in _UNPOLLED_TITLE:
        title, detail = _unpolled_alert_text(p, stale_after=stale_after, now=now)
    elif p["severity"] == "unknown":
        title = "CDC lag unknown"
        detail = (
            f"No proven commit lag or WAL/binlog byte probe{on} — "
            "Freshness SLO not met (heartbeat alone is not catch-up)."
        )
    elif p.get("heartbeat_stale"):
        figure, label = float(p["heartbeat_age_seconds"]), HEARTBEAT_AGE
        title = "CDC heartbeat stale"
        if p.get("liveness") == "scheduled" and p.get("schedule_failing"):
            detail = (
                f"No CDC poll heartbeat for {figure:.0f}s{on}: the schedule's latest run "
                f"{p.get('schedule_last_status') or 'failed'} before it polled (threshold {stale_after:.0f}s)."
            )
        elif p.get("liveness") == "scheduled" and (p.get("missed_slot_at") or p.get("due_at")) is not None:
            late = max(0.0, now - float(p.get("missed_slot_at") or p["due_at"]))
            detail = (
                f"No CDC poll heartbeat for {figure:.0f}s{on}: its scheduled run was due "
                f"{late:.0f}s ago and has not polled (threshold {stale_after:.0f}s)."
            )
        else:
            detail = f"No CDC poll heartbeat for {figure:.0f}s{on} (threshold {stale_after:.0f}s)."
    elif p["severity"] == "critical" and (p.get("lag_bytes") or 0) >= BYTE_CRITICAL:
        title = "CDC WAL/binlog lag critical"
        detail = f"Replication lag {int(p['lag_bytes']):,} bytes exceeds critical ({BYTE_CRITICAL:,} B){on}."
    elif p["severity"] == "critical":
        figure, label = float(p["lag_seconds"] or 0), MEASURED_LAG
        title = "CDC lag critical"
        detail = f"Lag {figure:.1f}s exceeds critical SLO ({critical:.0f}s){on}."
    elif (p.get("lag_bytes") or 0) >= BYTE_WARN:
        title = "CDC WAL/binlog lag above SLO"
        detail = f"Replication lag {int(p['lag_bytes']):,} bytes exceeds warn ({BYTE_WARN:,} B){on}."
    else:
        figure, label = float(p["lag_seconds"] or 0), MEASURED_LAG
        title = "CDC lag above SLO"
        detail = f"Lag {figure:.1f}s exceeds warn SLO ({warn:.0f}s){on}."
    sid, jid = p["schedule_id"], p["job_id"]
    return {
        "severity": p["severity"],
        "code": "cdc_freshness",
        "title": title,
        "detail": detail,
        "schedule_id": None if sid in {"", "_"} else sid,
        "schedule_name": p.get("schedule_name") or None,
        "job_id": None if jid in {"", "_"} else jid,
        "stream": None if stream in {"", "_"} else stream,
        "lag_seconds": p["lag_seconds"],
        "lag_bytes": p.get("lag_bytes"),
        "lag_figure_seconds": figure,
        "lag_figure_label": label,
    }


def freshness_summary(
    *,
    max_lag_warn_seconds: float = 60.0,
    max_lag_critical_seconds: float | None = None,
    heartbeat_stale_seconds: float = 300.0,
    workspace_id: str = "",
    workspace_filter: WorkspaceFilter | None = None,
) -> dict[str, Any]:
    """UI-friendly freshness view: worst lag, per-pipeline rows, SLO alerts.

    Heartbeat age proves liveness only — never catch-up. WAL/binlog byte lag
    and proven commit-timestamp lag drive SLO (see ``cdc_lag_honesty``).

    Only live pipelines count (``services.cdc_pipeline_liveness``, D411): a
    finished or paused run, or one of a paused or deleted schedule, is listed
    with ``active: false`` and never counts toward critical, stale or the
    worst lag. Every alert names one figure (``lag_figure_seconds`` with its
    label), and ``headline_lag_seconds`` is the worst alert's figure, so the
    headline and the detail agree. An enabled CDC schedule no heartbeat names
    (no poll since it was created or resumed, or since the API started) is
    seeded from the schedules this read loads, and listed when its latest
    run failed or its first slot is late (``heartbeat_basis``). A retired
    series is forgotten only after a day of being retired on every read.

    ``workspace_id`` scopes alerts / stale_count / worst lag to that
    workspace. Empty keeps the process-wide scrape (Prometheus / unscoped GET).
    ``workspace_filter`` (the caller's tenant scope) overrides that rule;
    ``workspace_id`` is then only the label. Reads the job and schedule
    stores: call it off the event loop.
    """
    from services.cdc_lag_honesty import BYTE_CRITICAL, BYTE_WARN
    from services.cdc_pipeline_liveness import (
        classify_pipelines,
        heartbeat_overdue,
        job_ids_to_read,
        read_jobs,
        read_schedules,
    )

    snap = snapshot()
    critical_floor = float(
        max_lag_critical_seconds
        if max_lag_critical_seconds is not None
        else max(max_lag_warn_seconds * 5.0, max_lag_warn_seconds + 60.0)
    )
    now = time.time()
    beats = snap.get("pipeline_heartbeat_at") or {}
    keys = set(beats) | set(snap.get("pipeline_lag_seconds") or {}) | set(snap.get("pipeline_lag_bytes") or {})

    scope_ws = (workspace_id or "").strip()
    if workspace_filter is None:
        workspace_filter = (
            WorkspaceFilter.only(scope_ws) if scope_ws else WorkspaceFilter.everything()
        )
    in_scope: dict[str, dict[str, str]] = {}
    for key in keys:
        parts = _series_parts(key)
        if _pipeline_in_freshness_scope(key, parts, workspace_filter):
            in_scope[key] = parts
    schedules = read_schedules()
    jobs = read_jobs(job_ids_to_read(in_scope, schedules))
    liveness = classify_pipelines(in_scope, beats, schedules=schedules, jobs=jobs)
    pipelines: list[dict[str, Any]] = []
    worst: float | None = None
    for key, parts in in_scope.items():
        live = liveness[key]
        lag_raw = (snap.get("pipeline_lag_seconds") or {}).get(key)
        bytes_raw = (snap.get("pipeline_lag_bytes") or {}).get(key)
        lag_f = float(lag_raw) if lag_raw is not None else None
        byte_f = int(float(bytes_raw)) if bytes_raw is not None else None
        hb = beats.get(key)
        stale_beat = heartbeat_overdue(live, hb, now=now, stale_after=float(heartbeat_stale_seconds))
        severity, obs = _pipeline_severity(
            lag_f, byte_f, warn=max_lag_warn_seconds, critical=critical_floor, heartbeat_stale=stale_beat
        )
        if not live.active:
            severity = "inactive"
        elif lag_f is not None and (worst is None or lag_f > worst):
            worst = lag_f
        pipelines.append({
            "schedule_id": live.schedule_id or parts.get("schedule_id", "_"),
            "schedule_name": live.schedule_name or None,
            "stream": parts.get("stream", "_"),
            "job_id": parts.get("job_id", "_"),
            "workspace_id": _workspace_of_pipeline(key, parts) or None,
            "active": live.active,
            "liveness": live.state,
            "inactive_reason": None if live.active else live.reason,
            "due_at": live.due_at,
            "missed_slot_at": live.slot_after_beat,
            "schedule_failing": live.failing,
            "schedule_last_status": live.last_status or None,
            "heartbeat_basis": "polled",
            "no_heartbeat_since": None,
            "lag_seconds": lag_f,
            "lag_bytes": byte_f,
            "lag_basis": obs.get("cdc_lag_basis") if lag_f is None else (
                "commit_ts" if lag_f and lag_f > 0 else obs.get("cdc_lag_basis")
            ),
            "polls_total": float((snap.get("pipeline_polls_total") or {}).get(key, 0)),
            "heartbeat_at": hb,
            "heartbeat_age_seconds": (now - float(hb)) if hb is not None else None,
            "heartbeat_stale": stale_beat,
            "stale": severity in {"warn", "critical"},
            "severity": severity,
            "byte_warn_threshold": BYTE_WARN,
            "byte_critical_threshold": BYTE_CRITICAL,
        })

    pipelines += _unpolled_rows(schedules, jobs, keys, liveness, workspace_filter, now=now,
                                stale_after=float(heartbeat_stale_seconds))
    _retire(liveness, beats, now)
    rank = {"critical": 0, "warn": 1, "ok": 2, "unknown": 3}

    def _sort_key(p: dict[str, Any]) -> tuple:
        lag = p["lag_seconds"]
        return (rank.get(p["severity"], 4), -(lag if lag is not None else -1.0))

    pipelines.sort(key=_sort_key)
    active = [p for p in pipelines if p["active"]]
    global_lag = (snap.get("gauges") or {}).get("dataflow_cdc_lag_seconds")
    # Process-wide gauge is another workspace's lag when this read is scoped,
    # and a finished run's last lag when nothing is live.
    if (worst is None and active and workspace_filter.is_everything
            and global_lag is not None and float(global_lag) > 0):
        worst = float(global_lag)

    alerts = [
        _freshness_alert(p, warn=max_lag_warn_seconds, critical=critical_floor,
                         stale_after=float(heartbeat_stale_seconds), now=now)
        for p in active if p["severity"] != "ok"
    ]
    figured = [a for a in alerts if a["lag_figure_seconds"] is not None]
    headline = None
    if figured:
        top = min(rank.get(a["severity"], 4) for a in figured)
        headline = max((a for a in figured if rank.get(a["severity"], 4) == top),
                       key=lambda a: a["lag_figure_seconds"])

    stale_count = sum(1 for p in active if p["stale"])
    critical_count = sum(1 for p in active if p["severity"] == "critical")
    unknown_count = sum(1 for p in active if p["severity"] == "unknown")
    if critical_count:
        slo_status = "critical"
    elif stale_count:
        slo_status = "warn"
    elif active and unknown_count == len(active):
        slo_status = "unknown"
    elif active and unknown_count:
        # Mixed: any proven ok without warn → warn (unknown is not SLO met).
        slo_status = "warn"
    elif active:
        slo_status = "ok"
    else:
        # No live CDC pipeline — not a freshness failure (batch Excel→SQL etc.).
        slo_status = "n_a"

    return {
        "worst_lag_seconds": worst,
        "headline_lag_seconds": headline["lag_figure_seconds"] if headline else None,
        "headline_lag_label": headline["lag_figure_label"] if headline else None,
        "warn_threshold_seconds": max_lag_warn_seconds,
        "critical_threshold_seconds": critical_floor,
        "byte_warn_threshold": BYTE_WARN,
        "byte_critical_threshold": BYTE_CRITICAL,
        "heartbeat_stale_seconds": heartbeat_stale_seconds,
        "stale_count": stale_count,
        "critical_count": critical_count,
        "unknown_count": unknown_count,
        "active_count": len(active),
        "inactive_count": len(pipelines) - len(active),
        "slo_status": slo_status,
        "alerts": alerts[:50],
        "pipelines": pipelines[:100],
        "workspace_id": scope_ws or None,
        "counters": snap.get("counters") or {},
        "gauges": snap.get("gauges") or {},
        "scraped_at": snap.get("scraped_at"),
    }


# ---------------------------------------------------------------------------
# HTTP request metrics (audit M-7)
# ---------------------------------------------------------------------------

#: Upper bounds of the latency histogram, in seconds.
HTTP_BUCKETS: tuple[float, ...] = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0)
#: Label for a request no route matched (404s, scanners) or that a middleware
#: refused before routing. Never the raw path.
UNMATCHED_ROUTE = "unmatched"
#: Distinct (method, route, status class) series kept. The route label is a
#: route template, so this is a backstop, not the normal bound.
MAX_HTTP_SERIES = 2000
_OVERFLOW_ROUTE = "other"
_HTTP_METHODS = frozenset({"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"})

# (method, route, status_class) -> [count, duration_sum, per-bucket counts...]
_http: dict[tuple[str, str, str], list[float]] = {}


def route_template(scope: Any) -> str:
    """The matched route's template (``/api/v1/jobs/{job_id}``), never the raw path.

    A raw path carries ids, so it would create one series per job. The router
    records the matched route and its path parameters on the request scope; a
    route included under a prefix carries only its own part of the path, so
    the prefix is recovered by removing the route's concrete path from the end
    of the request path. A request no route matched, or one refused before
    routing (401/403 from a middleware), is counted under one fixed label.
    """
    if not isinstance(scope, dict):
        return UNMATCHED_ROUTE
    route = scope.get("route")
    template = getattr(route, "path", None)
    if not template:
        return UNMATCHED_ROUTE
    template = str(template)
    raw = str(scope.get("path") or "")
    try:
        concrete = str(getattr(route, "path_format", template)).format(**(scope.get("path_params") or {}))
    except (KeyError, IndexError, ValueError):
        return template
    if concrete and raw != concrete and raw.endswith(concrete):
        return raw[: len(raw) - len(concrete)] + template
    return template


def record_http_request(*, method: str, route: str, status_code: int, duration_seconds: float) -> None:
    """Count one finished HTTP request and observe its latency."""
    verb = method.upper() if method.upper() in _HTTP_METHODS else "OTHER"
    status_class = f"{int(status_code) // 100}xx" if 100 <= int(status_code) <= 599 else "unknown"
    key = (verb, route or UNMATCHED_ROUTE, status_class)
    seconds = max(0.0, float(duration_seconds))
    with _lock:
        series = _http.get(key)
        if series is None:
            if len(_http) >= MAX_HTTP_SERIES:
                key = (verb, _OVERFLOW_ROUTE, status_class)
            series = _http.setdefault(key, [0.0, 0.0] + [0.0] * len(HTTP_BUCKETS))
        series[0] += 1
        series[1] += seconds
        for index, bound in enumerate(HTTP_BUCKETS):
            if seconds <= bound:
                series[2 + index] += 1
                break


def _label_value(value: str) -> str:
    return str(value).replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _labels(**pairs: str) -> str:
    return ",".join(f'{name}="{_label_value(value)}"' for name, value in pairs.items())


def _http_lines() -> list[str]:
    lines = [
        "# HELP dataflow_http_requests_total HTTP requests by method, route template and status class",
        "# TYPE dataflow_http_requests_total counter",
    ]
    with _lock:
        series = {key: list(values) for key, values in sorted(_http.items())}
    for (method, route, status_class), values in series.items():
        lines.append(
            f"dataflow_http_requests_total{{{_labels(method=method, route=route, status_class=status_class)}}} {values[0]}"
        )
    lines += [
        "# HELP dataflow_http_request_duration_seconds HTTP request latency by method, route template and status class",
        "# TYPE dataflow_http_request_duration_seconds histogram",
    ]
    for (method, route, status_class), values in series.items():
        base = _labels(method=method, route=route, status_class=status_class)
        cumulative = 0.0
        for index, bound in enumerate(HTTP_BUCKETS):
            cumulative += values[2 + index]
            lines.append(f'dataflow_http_request_duration_seconds_bucket{{{base},le="{bound}"}} {cumulative}')
        lines.append(f'dataflow_http_request_duration_seconds_bucket{{{base},le="+Inf"}} {values[0]}')
        lines.append(f"dataflow_http_request_duration_seconds_sum{{{base}}} {values[1]}")
        lines.append(f"dataflow_http_request_duration_seconds_count{{{base}}} {values[0]}")
    return lines


# ---------------------------------------------------------------------------
# Gauges read from the shared job store at scrape time (audit M-7)
# ---------------------------------------------------------------------------

#: Job statuses reported as their own series; anything else is "other".
JOB_STATUS_LABELS: tuple[str, ...] = (
    "pending", "queued", "running", "retrying", "paused", "completed",
    "completed_with_quarantine", "completed_with_warnings", "failed", "cancelled",
)
STORE_GAUGE_TTL_SECONDS = 10.0
#: Server-side time limit for the job-count aggregation.
STORE_QUERY_MAX_MS = 5000
_RUNNING_SCAN_LIMIT = 200
_store_cache: dict[str, Any] = {"at": 0.0, "value": None}


def _aware_timestamp(value: Any) -> float | None:
    from datetime import datetime, timezone

    if isinstance(value, datetime):
        return (value if value.tzinfo else value.replace(tzinfo=timezone.utc)).timestamp()
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str) and value:
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
        return (parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)).timestamp()
    return None


def _read_store_gauges() -> dict[str, Any]:
    """Jobs by status, queue depth and oldest running job, from the job store.

    In-process counters only describe the process that is scraped: with a
    worker fleet the API pods run no transfers and their counters stay at
    zero. These come from the store every process shares.
    """
    from services.control_plane_store import mongo_collection
    from services.mongodb_service import get_mongodb_service
    from services.worker_fleet import _queue_coll

    mongo = get_mongodb_service()
    jobs = mongo_collection("transfer_jobs")
    if jobs is not None:
        # One status-only pass, bounded in time; no per-row attention $cond
        # (ops review M9). Runs on one process only (store_gauges_owner()).
        raw = {
            str(row.get("_id")): int(row.get("n") or 0)
            for row in jobs.aggregate([{"$group": {"_id": "$status", "n": {"$sum": 1}}}], maxTimeMS=STORE_QUERY_MAX_MS)
        }
    else:  # the in-memory job store (single process, tests)
        raw = mongo.count_jobs(workspace_filter=WorkspaceFilter.everything()).get("by_status") or {}
    by_status: dict[str, int] = dict.fromkeys(JOB_STATUS_LABELS, 0)
    other = 0
    for status, count in raw.items():
        if status in by_status:
            by_status[status] += int(count)
        else:
            other += int(count)
    by_status["other"] = other

    queue = _queue_coll()
    if queue is not None:
        queued = int(queue.count_documents({"status": "queued"}))
        claimed = int(queue.count_documents({"status": "claimed"}))
    else:
        # No durable queue (single process): jobs waiting for the local pool.
        queued = by_status["pending"] + by_status["queued"]
        claimed = 0

    oldest_age = 0.0
    if by_status["running"]:
        # Running jobs are few; the list is the store's bounded, slim page.
        running = mongo.list_jobs(
            limit=_RUNNING_SCAN_LIMIT, workspace_filter=WorkspaceFilter.everything(), status="running"
        )
        now = time.time()
        for job in running:
            started = _aware_timestamp(job.get("started_at") or job.get("created_at"))
            if started is not None:
                oldest_age = max(oldest_age, now - started)
    return {"by_status": by_status, "queued": queued, "claimed": claimed, "oldest_running_age": oldest_age}


def store_gauges(*, max_age_seconds: float | None = None) -> dict[str, Any] | None:
    """The store-derived gauges, re-read at most every ``STORE_GAUGE_TTL_SECONDS``.

    Returns None when the store cannot be read; the scrape then reports
    ``dataflow_metrics_store_up 0`` instead of stale or invented numbers.
    """
    ttl = STORE_GAUGE_TTL_SECONDS if max_age_seconds is None else max_age_seconds
    now = time.monotonic()
    with _lock:
        if _store_cache["value"] is not None and now - _store_cache["at"] < ttl:
            return dict(_store_cache["value"])
    try:
        value = _read_store_gauges()
    except Exception:  # noqa: BLE001 - a scrape must answer even when the store is down
        import logging

        logging.getLogger(__name__).warning("store-derived metrics unavailable", exc_info=True)
        with _lock:
            _store_cache["value"] = None
        return None
    with _lock:
        _store_cache["at"] = now
        _store_cache["value"] = value
    return dict(value)


def store_gauges_owner() -> bool:
    """Whether this process reports the store-derived job gauges.

    Exactly one process does: the one that owns the pipeline cadence (the
    scheduler, or the API when no scheduler runs; the topology checks keep it
    to one). Every API pod and worker counting the whole job collection on
    every scrape was one collection scan per pod per scrape (ops review M9).
    """
    from services.process_role import schedule_loop_enabled

    return schedule_loop_enabled()


def _store_lines() -> list[str]:
    if not store_gauges_owner():
        return []
    gauges = store_gauges()
    lines = [
        "# HELP dataflow_metrics_store_up 1 when the job store answered this scrape",
        "# TYPE dataflow_metrics_store_up gauge",
        f"dataflow_metrics_store_up {1 if gauges is not None else 0}",
    ]
    if gauges is None:
        return lines
    lines += [
        "# HELP dataflow_jobs Transfer jobs in the shared store by status",
        "# TYPE dataflow_jobs gauge",
    ]
    for status, count in gauges["by_status"].items():
        lines.append(f"dataflow_jobs{{{_labels(status=status)}}} {float(count)}")
    lines += [
        "# HELP dataflow_job_queue_depth Jobs waiting for a worker",
        "# TYPE dataflow_job_queue_depth gauge",
        f"dataflow_job_queue_depth {float(gauges['queued'])}",
        "# HELP dataflow_job_queue_claimed Jobs a worker has claimed and not finished",
        "# TYPE dataflow_job_queue_claimed gauge",
        f"dataflow_job_queue_claimed {float(gauges['claimed'])}",
        "# HELP dataflow_oldest_running_job_age_seconds Age of the longest-running job (0 when none runs)",
        "# TYPE dataflow_oldest_running_job_age_seconds gauge",
        f"dataflow_oldest_running_job_age_seconds {round(float(gauges['oldest_running_age']), 3)}",
    ]
    return lines


def _quoted_series_labels(key: str) -> str:
    """``schedule_id=a,stream=b`` (the stored key) as valid exposition labels."""
    return _labels(**dict(part.split("=", 1) for part in key.split(",") if "=" in part))


def _capacity_lines() -> list[str]:
    """Connector pool, connector lane and API pool gauges (D321 round 2).

    Saturation there is informational for readiness; these series are how an
    operator alerts on it. Every tenant's calls: deployment-wide only.
    """
    import logging

    from services import api_pool_health, connector_executor, connector_lane

    try:
        return (
            connector_executor.get_executor().prometheus_lines("connector_pool")
            + connector_lane.prometheus_lines()
            + api_pool_health.prometheus_lines()
        )
    except Exception as exc:  # noqa: BLE001 - the exposition must still answer
        logging.getLogger(__name__).debug("capacity series not rendered: %s", exc)
        return []


def prometheus_text(*, deployment_wide: bool = True, workspace_filter: WorkspaceFilter | None = None) -> str:
    """Render Prometheus exposition format (text/plain; version=0.0.4).

    ``deployment_wide`` adds the per-route HTTP series and the job-store
    gauges: every tenant's traffic and jobs, for platform administrators only
    (``src.metrics_app.metrics_response`` decides). Otherwise the per-pipeline
    series (labelled by schedule, stream and job) are kept only for pipelines
    whose proven workspace ``workspace_filter`` allows (none without one; ops
    review round 2, Medium 8). Reads the job store (cached for a few seconds):
    call it off the event loop.
    """
    scope = None if deployment_wide else (workspace_filter or WorkspaceFilter.nothing())

    def shown(labels: str) -> bool:
        return scope is None or _pipeline_in_freshness_scope(labels, _series_parts(labels), scope)

    lines: list[str] = [
        "# HELP dataflow_jobs_total Total transfer jobs finalized",
        "# TYPE dataflow_jobs_total counter",
        "# HELP dataflow_cdc_lag_seconds Latest observed CDC lag in seconds",
        "# TYPE dataflow_cdc_lag_seconds gauge",
        "# HELP dataflow_pipeline_lag_seconds Per-pipeline CDC lag in seconds",
        "# TYPE dataflow_pipeline_lag_seconds gauge",
    ]
    with _lock:
        for name, value in sorted(_counters.items()):
            lines.append(f"{name} {value}")
        for name, value in sorted(_gauges.items()):
            lines.append(f"{name} {value}")
        labeled = [(name, dict(series)) for table in (_labeled_gauges, _labeled_counters)
                   for name, series in sorted(table.items())]
    # Ownership of an unstamped sample may need a schedule or job read: outside the lock.
    for name, series in labeled:
        for labels, value in sorted(series.items()):
            if shown(labels):
                lines.append(f"{name}{{{_quoted_series_labels(labels)}}} {value}")
    if deployment_wide:
        lines += _http_lines()
        lines += _store_lines()
        lines += _capacity_lines()
    else:
        lines.append("# Deployment-wide series (HTTP traffic, job gauges) are shown to platform administrators only.")
    lines.append("")
    return "\n".join(lines)
