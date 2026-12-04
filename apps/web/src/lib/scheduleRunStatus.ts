/**
 * What a schedule shows about its runs — derived from the run records the API
 * returns, never from a separately maintained flag.
 *
 * The API derives `last_status` / `last_status_reason` from the latest run
 * record, and returns the run in flight (`current_run`) and the newest skipped
 * beat (`last_skip`). These helpers pick the badge and decide how often the
 * page re-reads, so a run that ends (or dies) is shown without a manual reload.
 */
import type { PipelineSchedule, ScheduleRun } from "./types";
import { jobStatusBadgeClass, jobStatusLabel } from "./uiUtils";

/** Re-read while a run is pending/running. */
export const ACTIVE_POLL_MS = 5_000;
/** Re-read at rest: a cadence beat, a skip or a sweep can change the status. */
export const IDLE_POLL_MS = 30_000;

const OPEN = new Set(["pending", "running"]);

export function isOpenRun(status: string | null | undefined): boolean {
  return OPEN.has(String(status || "").toLowerCase());
}

export interface ScheduleStatusBadge {
  status: string;
  label: string;
  className: string;
  /** Hover text: why the run ended as it did (or why the beat was skipped). */
  title: string;
}

/** The single status badge for a schedule card / drawer. */
export function scheduleStatusBadge(sched: PipelineSchedule): ScheduleStatusBadge | null {
  if (sched.needs_approval) {
    return {
      status: "needs_approval",
      label: jobStatusLabel("needs_approval"),
      className: jobStatusBadgeClass("needs_approval"),
      title: sched.approval_finding || "Waiting on an approval.",
    };
  }
  const current = sched.current_run;
  if (current && isOpenRun(current.status)) {
    const label = current.status === "pending" ? "Starting" : "Running";
    return {
      status: current.status,
      label,
      className: jobStatusBadgeClass("running"),
      title: current.job_id ? `${label}: job ${current.job_id}` : `${label}…`,
    };
  }
  if (sched.running) {
    return { status: "running", label: "Running", className: jobStatusBadgeClass("running"), title: "Running" };
  }
  if (!sched.last_status) return null;
  const reason = String(sched.last_status_reason || "").trim();
  return {
    status: sched.last_status,
    label: jobStatusLabel(sched.last_status),
    className: jobStatusBadgeClass(sched.last_status),
    title: reason ? `Last run: ${reason}` : `Last run: ${jobStatusLabel(sched.last_status)}`,
  };
}

/** The newest skipped beat worth showing, with its reason. */
export function skippedBeatNote(sched: PipelineSchedule): string {
  const skip = sched.last_skip;
  if (!skip || !skip.reason) return "";
  const times = Number(skip.occurrences || 1);
  return times > 1 ? `Skipped ${times}×: ${skip.reason}` : `Skipped: ${skip.reason}`;
}

/** Why a history row ended — the record's reason, falling back to its error. */
export function runReason(run: ScheduleRun): string {
  return String(run.reason || run.error || "").trim();
}

/** Status label for a history row (a skip names how often it repeated). */
export function runLabel(run: ScheduleRun): string {
  if (run.status === "skipped") {
    const times = Number(run.occurrences || 1);
    return times > 1 ? `Skipped ×${times}` : "Skipped";
  }
  return jobStatusLabel(run.status);
}

const FIRE_REASON_LABELS: Record<string, string> = {
  cron_window: "Cron window",
  missed_window_catch_up: "Catch-up",
  retry: "Retry",
  manual: "Run now",
  approval: "After approval",
  plan_change: "After plan change",
  rebaseline: "After rebaseline",
};

/**
 * Why a run started and what it read, for the history row (D433): a run the
 * scheduler started names the cron window, catch-up or retry it served, and
 * every run says which watermark it read from.
 */
export function runStartedBy(run: ScheduleRun): { label: string; title: string } | null {
  if (run.status === "skipped") return null;
  const reason = String(run.fire_reason || "");
  const label = FIRE_REASON_LABELS[reason] ?? "";
  if (!label) return null;
  const parts: string[] = [];
  if (run.scheduled_for) parts.push(`Started for ${reason === "retry" ? "the retry due" : "the window"} at ${run.scheduled_for}.`);
  const mark = run.watermark;
  if (mark?.scope === "delta" && mark.from) parts.push(`Read rows past watermark ${mark.from}.`);
  else if (mark?.scope === "full_source") parts.push(mark.reason || "Read the whole source.");
  return { label, title: parts.join(" ") || label };
}

export function historyPollMs(runs: readonly ScheduleRun[] | null | undefined): number {
  return (runs || []).some((r) => isOpenRun(r.status)) ? ACTIVE_POLL_MS : IDLE_POLL_MS;
}

export function schedulesPollMs(rows: readonly PipelineSchedule[] | null | undefined): number {
  return (rows || []).some((s) => s.running || isOpenRun(s.current_run?.status))
    ? ACTIVE_POLL_MS
    : IDLE_POLL_MS;
}

/**
 * Changes whenever the schedule starts, ends or counts a run. The drawer's
 * History re-reads on a change, so a run that just started or finished shows
 * at once instead of on History's own 30 s idle timer (R7).
 */
export function historyRefreshKey(sched: PipelineSchedule): string {
  const current = sched.current_run;
  return [
    sched.last_run_at || "",
    sched.last_status || "",
    sched.run_count ?? "",
    current ? `${current.run_id}:${current.status}` : "",
  ].join("|");
}

/** The finding a dropped / externally changed append destination parks on (QA C9). */
export const DESTINATION_CONTINUITY_CODE = "DESTINATION_CONTINUITY";

/** The job and schedule control that calls the rebaseline endpoint (D204). */
export const ACCEPT_DESTINATION_BASELINE_LABEL = "Accept current destination as baseline";

export function isDestinationContinuityFailure(job: {
  error_code?: string | null;
  error_details?: Record<string, unknown> | null;
} | null | undefined): boolean {
  if (!job) return false;
  const code = String(job.error_code || job.error_details?.code || "");
  const reason = String(job.error_details?.reason || "");
  return code === DESTINATION_CONTINUITY_CODE || reason === "destination_continuity_mismatch";
}

/** The fields of a failed job that name the table its continuity check refused. */
export interface ContinuityJobRef {
  dest_connector_id?: string | null;
  destination_type?: string | null;
  destination_collection?: string | null;
  transfer_request?: { destination?: Record<string, unknown> | null } | null;
}

/**
 * The destination endpoint a rebaseline must name: the one the failed run
 * wrote, from its stored request (connector, schema, database and table), so
 * the accepted baseline is the table that was refused and not the saved
 * connector's default schema. `null` when the job does not name a saved
 * database connector and a table; the control is then not offered.
 */
export function continuityRebaselineDestination(
  job: ContinuityJobRef | null | undefined,
): Record<string, string> | null {
  if (!job) return null;
  const dest = (job.transfer_request?.destination || {}) as Record<string, unknown>;
  const text = (v: unknown) => (typeof v === "string" ? v.trim() : "");
  const kind = text(dest.kind) || "database";
  if (kind !== "database") return null;
  const connectorId = text(dest.connector_id) || text(job.dest_connector_id);
  const table = text(dest.table) || text(dest.collection) || text(job.destination_collection);
  if (!connectorId || !table) return null;
  const out: Record<string, string> = {
    kind,
    format: text(dest.format) || text(job.destination_type),
    connector_id: connectorId,
    table,
  };
  const schema = text(dest.schema) || text(dest.db_schema);
  if (schema) out.schema = schema;
  const database = text(dest.database);
  if (database) out.database = database;
  return out;
}

/**
 * Whether a failed job offers "Accept current destination as baseline".
 * `refused` when the caller lacks `connector.write`, the permission the
 * rebaseline endpoint enforces: the control is replaced by the refusal.
 */
export type BaselineAcceptOffer = "offer" | "refused" | "none";

export function jobBaselineAcceptOffer(
  job: (ContinuityJobRef & Parameters<typeof isDestinationContinuityFailure>[0]) | null | undefined,
  canWriteConnector: boolean,
): BaselineAcceptOffer {
  if (!job || !isDestinationContinuityFailure(job) || !continuityRebaselineDestination(job)) return "none";
  return canWriteConnector ? "offer" : "refused";
}

export type DestinationRecoveryAction = "rebaseline" | "rebuild";

/** Whether the schedule is parked on a destination change it can recover from. */
export function destinationRecoveryOffered(sched: PipelineSchedule): boolean {
  const request = sched.approval_request as { code?: string; status?: string } | undefined;
  if (request && request.code === DESTINATION_CONTINUITY_CODE) {
    return String(request.status || "open") === "open";
  }
  return Boolean(sched.needs_approval) && sched.approval_code === DESTINATION_CONTINUITY_CODE;
}

export interface NextRunView {
  /** What the "Next run" fact says. `null` asks the caller to format `next_run_at`. */
  label: string | null;
  /** Hover / screen-reader detail. */
  title: string;
  stalled: boolean;
}

/**
 * The "Next run" an operator reads (QA C9 / Mongo D9). An armed schedule with
 * no next run is never shown as a bare "—": it is stalled (with the reason and
 * the action that clears it) or due now.
 */
export function nextRunView(sched: PipelineSchedule): NextRunView {
  if ((sched.connection_deleted ?? []).length > 0) {
    // D432: an orphaned schedule says so before its next run is refused,
    // paused or not (a connector delete with "pause" leaves it paused).
    return {
      label: "Connection deleted",
      title: String(sched.stalled_reason || "").trim()
        || "A connection this schedule uses was deleted. Re-select it on this schedule.",
      stalled: true,
    };
  }
  if (!sched.enabled || sched.state === "paused") {
    return { label: "Paused", title: "Paused: no scheduled runs until it is enabled.", stalled: false };
  }
  if (sched.state === "stalled") {
    const reason = String(sched.stalled_reason || "").trim();
    return {
      label: "Held — action needed",
      title: reason || "This schedule will not run until its finding is resolved.",
      stalled: true,
    };
  }
  if (sched.next_run_at) return { label: null, title: "", stalled: false };
  return { label: "Due now", title: "The next beat starts this schedule.", stalled: false };
}
