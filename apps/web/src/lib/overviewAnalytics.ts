import type { TransferJob } from "./types";
import { destProvenCount } from "./conservationLedger";
import type { JobHistory } from "./jobHistory";
import { jobFilterCounts } from "./jobHistory";
import { isJobSuccess } from "./uiUtils";
import { parseServerTimestampMs } from "./jobTheaterProgress";

export interface DayThroughput {
  label: string;
  rows: number;
  jobs: number;
}

export interface JobStatusSlice {
  key: string;
  label: string;
  count: number;
  color: string;
}

const zoneDays = new Map<string, Intl.DateTimeFormat>();

/** ``YYYY-MM-DD`` of ``ms`` on the calendar of ``timeZone``. */
function zoneDateKey(ms: number, timeZone: string): string {
  let format = zoneDays.get(timeZone);
  if (!format) {
    format = new Intl.DateTimeFormat("en-CA", { timeZone, year: "numeric", month: "2-digit", day: "2-digit" });
    zoneDays.set(timeZone, format);
  }
  return format.format(ms);
}

/** ``timeZone`` when this browser knows it, else ``"UTC"``. */
export function knownTimeZone(timeZone: string | null | undefined): string {
  const zone = String(timeZone || "").trim();
  if (!zone) return "UTC";
  try {
    zoneDateKey(0, zone);
    return zone;
  } catch {
    return "UTC";
  }
}

/**
 * Conserved rows per day for the last ``days`` days, newest last.
 *
 * With ``timeZone`` (the workspace's zone) a day is a calendar day there, so
 * every viewer sees the same buckets (D415). Without it, the browser's days.
 */
export function buildThroughputSeries(
  jobs: TransferJob[],
  days = 7,
  now: Date = new Date(),
  timeZone?: string,
): DayThroughput[] {
  const buckets: DayThroughput[] = [];
  const zone = timeZone ? knownTimeZone(timeZone) : "";
  const today = zone ? zoneDateKey(now.getTime(), zone).split("-").map(Number) : [];

  for (let i = days - 1; i >= 0; i--) {
    let inDay: (t: number) => boolean;
    let label: string;
    if (zone) {
      const day = new Date(Date.UTC(today[0], today[1] - 1, today[2] - i));
      const key = day.toISOString().slice(0, 10);
      inDay = (t) => zoneDateKey(t, zone) === key;
      label = day.toLocaleDateString(undefined, { weekday: "short", timeZone: "UTC" });
    } else {
      const d = new Date(now);
      d.setDate(d.getDate() - i);
      d.setHours(0, 0, 0, 0);
      const next = new Date(d);
      next.setDate(next.getDate() + 1);
      inDay = (t) => t >= d.getTime() && t < next.getTime();
      label = d.toLocaleDateString(undefined, { weekday: "short" });
    }
    const dayJobs = jobs.filter((j) => {
      // The job store's timestamps are UTC without an offset: never read as local time (D415).
      const t = parseServerTimestampMs(j.created_at);
      return t != null && inDay(t);
    });
    // The statuses the jobs list's "completed" filter returns (D415: the badge and the chart count the same runs).
    const completed = dayJobs.filter((j) => isJobSuccess(j.status));
    const rows = completed.reduce((s, j) => {
      const dest = destProvenCount(j);
      return dest == null ? s : s + dest;
    }, 0);

    buckets.push({ label, rows, jobs: dayJobs.length });
  }
  return buckets;
}

export function buildStatusDistribution(jobs: TransferJob[]): JobStatusSlice[] {
  const completed = jobs.filter((j) => j.status === "completed").length;
  const quarantine = jobs.filter((j) => j.status === "completed_with_quarantine").length;
  const failed = jobs.filter((j) => j.status === "failed").length;
  const running = jobs.filter((j) => j.status === "running" || j.status === "pending").length;
  const other = Math.max(0, jobs.length - completed - quarantine - failed - running);
  return statusSlices(completed, quarantine, running, failed, other);
}

/**
 * Mix over the whole scoped history — not the most-recent page of rows.
 * Counting the page made Overview read "50 jobs" for a 90-job workspace.
 */
export function buildStatusDistributionFromHistory(history: JobHistory): JobStatusSlice[] {
  const sc = history.statusCounts || {};
  const completed = Number(sc.completed || 0);
  const quarantine = Number(sc.completed_with_quarantine || 0);
  const failed = Number(sc.failed || 0);
  const running = Number(sc.running || 0) + Number(sc.pending || 0);
  const named = completed + quarantine + failed + running;
  const other = Math.max(0, history.total - named);
  return statusSlices(completed, quarantine, running, failed, other);
}

function statusSlices(
  completed: number,
  quarantine: number,
  running: number,
  failed: number,
  other: number,
): JobStatusSlice[] {
  return [
    { key: "completed", label: "Completed", count: completed, color: "var(--df-logo-ink)" },
    { key: "quarantine", label: "Completed with quarantine", count: quarantine, color: "var(--df-logo-strap)" },
    { key: "running", label: "Running", count: running, color: "var(--df-logo-arrow)" },
    { key: "failed", label: "Failed", count: failed, color: "var(--df-danger)" },
    { key: "other", label: "Other", count: other, color: "var(--df-text-tertiary)" },
  ].filter((s) => s.count > 0);
}

/** Operator-visible Overview totals. Same owner as Jobs filter chips. */
export function buildOverviewJobStats(history: JobHistory): {
  total: number;
  completed: number;
  quarantine: number;
  failed: number;
  running: number;
  successRate: number | null;
  windowLoaded: number;
  isWindow: boolean;
} {
  const counts = jobFilterCounts(history);
  return {
    total: counts.all,
    completed: counts.completed,
    quarantine: counts.quarantine,
    failed: counts.failed,
    running: counts.running,
    successRate: counts.all ? Math.round((counts.completed / counts.all) * 100) : null,
    windowLoaded: history.jobs.length,
    isWindow: counts.all > history.jobs.length,
  };
}

/**
 * Recent-migrations empty vs loaded-window vs true empty.
 * Counting the page as "0 jobs" while history.total is 84 was Overview P1-3.
 */
export function overviewRecentMigrationsState(opts: {
  listsLoading: boolean;
  total: number;
  loaded: number;
}): "loading" | "empty" | "window-empty" | "ready" {
  if (opts.listsLoading && opts.total === 0 && opts.loaded === 0) return "loading";
  if (opts.total <= 0) return "empty";
  if (opts.loaded <= 0) return "window-empty";
  return "ready";
}

export function sparklineFromThroughput(series: DayThroughput[]): number[] {
  const vals = series.map((s) => s.rows);
  const max = Math.max(...vals, 1);
  return vals.map((v) => v / max);
}
