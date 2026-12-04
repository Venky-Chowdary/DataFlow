/**
 * The Overview's Throughput card: one series for the chart and its badge (D415).
 *
 * The badge used to sum every completed job of the recent page (any age) while
 * the chart bucketed only that page's jobs created in the last seven days, so
 * the card read "517 conserved" over an empty chart, or drew only today. Now
 * both come from the completed runs created in the seven-day window, read from
 * the job history page by page, and the badge is the sum of the plotted days.
 */

import { useEffect, useRef, useState } from "react";
import type { JobHistory, JobHistoryQuery } from "./jobHistory";
import { buildThroughputSeries, knownTimeZone, type DayThroughput } from "./overviewAnalytics";
import type { TransferJob } from "./types";
import { WORKSPACE_CHANGED_EVENT } from "./workspace";

export const THROUGHPUT_DAYS = 7;
/** The jobs list answers at most 100 rows a page. */
export const THROUGHPUT_PAGE = 100;
/** At most this many pages per read (2,000 runs); beyond it the card says it counted the newest only. */
export const THROUGHPUT_MAX_PAGES = 20;
export const throughputTiming = {
  /** A read (or the workspace's zone) that has not answered by then stops "Counting…" and says so. */
  readTimeoutMs: 20_000,
  /** Re-reads after a run completes wait this long for the counts to settle, so a busy workspace reads once. */
  followUpMs: 1_500,
};

export interface ThroughputWindow {
  series: DayThroughput[];
  /** The badge: always the sum of the plotted days. */
  total: number;
  /** True when the read stopped before the window's last run (or fell back to the recent page). */
  partial: boolean;
  /** Why it is partial: too many runs for one read, the history could not be read, or it did not answer in time. */
  partialReason: "truncated" | "unread" | "slow" | null;
  /** Runs read for the window. */
  runs: number;
  /** The week has not been read yet: nothing on the card may stand for it (D415 round 78). */
  loading: boolean;
  /** The zone whose calendar days the chart buckets ("UTC" when the workspace's zone is unknown). */
  timeZone: string;
}

export function throughputWindow(
  jobs: TransferJob[],
  {
    partialReason = null,
    now = new Date(),
    days = THROUGHPUT_DAYS,
    timeZone,
  }: { partialReason?: ThroughputWindow["partialReason"]; now?: Date; days?: number; timeZone?: string } = {},
): ThroughputWindow {
  const series = buildThroughputSeries(jobs, days, now, timeZone);
  return {
    series,
    total: series.reduce((sum, d) => sum + d.rows, 0),
    partial: partialReason != null,
    partialReason,
    runs: jobs.length,
    loading: false,
    timeZone: timeZone ? knownTimeZone(timeZone) : "UTC",
  };
}

/** The card's note when the count is partial, in words that match what was counted. */
export function throughputPartialNote(window: ThroughputWindow): string {
  if (window.partialReason === "unread") {
    return `Partial: the job history could not be read, so this counts only the ${window.runs.toLocaleString()} most recent runs shown on this page.`;
  }
  if (window.partialReason === "slow") {
    return `Partial: the job history did not answer in time, so this counts only the ${window.runs.toLocaleString()} most recent runs shown on this page.`;
  }
  if (window.partialReason === "truncated") {
    return `Partial: counts the newest ${window.runs.toLocaleString()} completed runs of the week only.`;
  }
  return "";
}

/**
 * The UTC date the server filters on: a day before the window's first UTC day,
 * which is on or before the first day of the window in any time zone.
 */
export function windowDateFrom(now: Date = new Date(), days = THROUGHPUT_DAYS): string {
  const today = Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate());
  return new Date(today - days * 24 * 3600 * 1000).toISOString().slice(0, 10);
}

export type JobPageReader = (query: Partial<JobHistoryQuery>) => Promise<JobHistory>;

/** Every completed run created in the window, newest first, up to {@link THROUGHPUT_MAX_PAGES} pages. */
export async function readThroughputRuns(
  readPage: JobPageReader,
  now: Date = new Date(),
): Promise<{ jobs: TransferJob[]; partial: boolean }> {
  const dateFrom = windowDateFrom(now);
  const byId = new Map<string, TransferJob>();
  for (let page = 0; page < THROUGHPUT_MAX_PAGES; page += 1) {
    const history = await readPage({ status: "completed", dateFrom, limit: THROUGHPUT_PAGE, offset: page * THROUGHPUT_PAGE });
    for (const job of history.jobs) byId.set(job._id, job);
    const read = (page + 1) * THROUGHPUT_PAGE;
    if (history.jobs.length < THROUGHPUT_PAGE || read >= history.filteredTotal) {
      return { jobs: [...byId.values()], partial: false };
    }
  }
  return { jobs: [...byId.values()], partial: true };
}

/** The workspace's time zone, as the workspace settings store it. */
export type ZoneReader = () => Promise<string>;

/**
 * The card's window, re-read when ``refreshKey`` changes (a run completed, the
 * workspace changed).
 *
 * Until the first read answers the card is ``loading``: the recent page (the
 * newest runs, often all from today) is not the week, and an unread week is not
 * an empty one (round 78: "only Tuesday", then "No throughput yet" while the
 * history loaded). A read in flight is never thrown away because the counts
 * moved: it finishes and is shown, and one more read follows, after the counts
 * have been still for ``throughputTiming.followUpMs``, so a busy workspace gets
 * its week drawn without a read per completed run. A workspace switch drops
 * the old workspace's week (and any read for it) at once. If the history cannot
 * be read, or does not answer within ``throughputTiming.readTimeoutMs``, the
 * recent page stands in and the card says so. Days are calendar days in the
 * workspace's zone (``readZone``), UTC when it is unknown.
 */
export function useThroughputWindow(
  recent: TransferJob[],
  refreshKey: string,
  readPage: JobPageReader,
  readZone?: ZoneReader,
): ThroughputWindow {
  const [read, setRead] = useState<{ jobs: TransferJob[]; partial: boolean } | "failed" | "slow" | null>(null);
  const [zone, setZone] = useState<string | null>(readZone ? null : "UTC");
  const live = useRef(true);
  const inFlight = useRef(false);
  const again = useRef(false);
  const scope = useRef(0);
  const followUp = useRef<ReturnType<typeof setTimeout> | null>(null);
  const start = useRef<() => void>(() => {});
  const later = useRef<() => void>(() => {});
  later.current = () => {
    if (followUp.current) clearTimeout(followUp.current);
    followUp.current = setTimeout(() => {
      followUp.current = null;
      if (!live.current) return;
      if (inFlight.current) again.current = true;
      else start.current();
    }, throughputTiming.followUpMs);
  };
  start.current = () => {
    inFlight.current = true;
    again.current = false;
    const asked = scope.current;
    let over = false;
    const finish = () => {
      over = true;
      inFlight.current = false;
      if (!live.current) return;
      if (asked !== scope.current) start.current();
      else if (again.current) later.current();
    };
    // A read that never answers must not keep the card "Counting…" for good.
    const timer = setTimeout(() => {
      if (over) return;
      if (live.current && asked === scope.current) setRead((prev) => (prev && typeof prev === "object" ? prev : "slow"));
      finish();
    }, throughputTiming.readTimeoutMs);
    readThroughputRuns(readPage)
      .then((got) => {
        if (!over && live.current && asked === scope.current) setRead(got);
      })
      .catch(() => {
        // A failed re-read keeps the week already drawn; only no week at all is "unread".
        if (!over && live.current && asked === scope.current) {
          setRead((prev) => (prev && typeof prev === "object" ? prev : "failed"));
        }
      })
      .finally(() => {
        clearTimeout(timer);
        if (!over) finish();
      });
  };
  useEffect(() => {
    live.current = true;
    const onWorkspace = () => {
      scope.current += 1;
      setRead(null);
      if (followUp.current) clearTimeout(followUp.current);
      followUp.current = null;
      // A read in flight restarts when it settles; otherwise read the new workspace now.
      if (!inFlight.current) start.current();
    };
    window.addEventListener(WORKSPACE_CHANGED_EVENT, onWorkspace);
    return () => {
      live.current = false;
      if (followUp.current) clearTimeout(followUp.current);
      window.removeEventListener(WORKSPACE_CHANGED_EVENT, onWorkspace);
    };
  }, []);
  useEffect(() => {
    if (!readZone) return undefined;
    let current = true;
    const fallback = setTimeout(() => {
      if (current) setZone((prev) => prev ?? "UTC");
    }, throughputTiming.readTimeoutMs);
    readZone()
      .then((tz) => {
        if (current) setZone(knownTimeZone(tz));
      })
      .catch(() => {
        if (current) setZone((prev) => prev ?? "UTC");
      })
      .finally(() => clearTimeout(fallback));
    return () => {
      current = false;
      clearTimeout(fallback);
    };
  }, [readZone]);
  const first = useRef(true);
  useEffect(() => {
    if (first.current) {
      first.current = false;
      start.current();
    } else if (inFlight.current) {
      again.current = true;
    } else {
      later.current();
    }
  }, [refreshKey, readPage]);
  if (zone == null) return { ...throughputWindow([]), loading: true };
  if (read && typeof read === "object") {
    return throughputWindow(read.jobs, { partialReason: read.partial ? "truncated" : null, timeZone: zone });
  }
  if (read === "failed") return throughputWindow(recent, { partialReason: "unread", timeZone: zone });
  if (read === "slow") return throughputWindow(recent, { partialReason: "slow", timeZone: zone });
  return { ...throughputWindow([], { timeZone: zone }), loading: true };
}
