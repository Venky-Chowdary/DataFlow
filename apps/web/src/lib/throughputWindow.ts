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
import { buildThroughputSeries, type DayThroughput } from "./overviewAnalytics";
import type { TransferJob } from "./types";
import { WORKSPACE_CHANGED_EVENT } from "./workspace";

export const THROUGHPUT_DAYS = 7;
/** The jobs list answers at most 100 rows a page. */
export const THROUGHPUT_PAGE = 100;
/** At most this many pages per read (2,000 runs); beyond it the card says it counted the newest only. */
export const THROUGHPUT_MAX_PAGES = 20;

export interface ThroughputWindow {
  series: DayThroughput[];
  /** The badge: always the sum of the plotted days. */
  total: number;
  /** True when the read stopped before the window's last run (or fell back to the recent page). */
  partial: boolean;
  /** Why it is partial: the week holds more runs than one read takes, or the history could not be read. */
  partialReason: "truncated" | "unread" | null;
  /** Runs read for the window. */
  runs: number;
  /** The week has not been read yet: nothing on the card may stand for it (D415 round 78). */
  loading: boolean;
}

export function throughputWindow(
  jobs: TransferJob[],
  {
    partialReason = null,
    now = new Date(),
    days = THROUGHPUT_DAYS,
  }: { partialReason?: ThroughputWindow["partialReason"]; now?: Date; days?: number } = {},
): ThroughputWindow {
  const series = buildThroughputSeries(jobs, days, now);
  return {
    series,
    total: series.reduce((sum, d) => sum + d.rows, 0),
    partial: partialReason != null,
    partialReason,
    runs: jobs.length,
    loading: false,
  };
}

/** The card's note when the count is partial, in words that match what was counted. */
export function throughputPartialNote(window: ThroughputWindow): string {
  if (window.partialReason === "unread") {
    return `Partial: the job history could not be read, so this counts only the ${window.runs.toLocaleString()} most recent runs shown on this page.`;
  }
  if (window.partialReason === "truncated") {
    return `Partial: counts the newest ${window.runs.toLocaleString()} completed runs of the week only.`;
  }
  return "";
}

/** The first local day of the window, as the UTC date the server filters on (a day early, so no zone loses runs). */
export function windowDateFrom(now: Date = new Date(), days = THROUGHPUT_DAYS): string {
  const start = new Date(now);
  start.setDate(start.getDate() - (days - 1));
  start.setHours(0, 0, 0, 0);
  const early = new Date(start.getTime() - 24 * 3600 * 1000);
  return early.toISOString().slice(0, 10);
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

/**
 * The card's window, re-read when ``refreshKey`` changes (a run completed, the
 * workspace changed).
 *
 * Until the first read answers the card is ``loading``: the recent page (the
 * newest runs, often all from today) is not the week, and an unread week is not
 * an empty one (round 78: "only Tuesday", then "No throughput yet" while the
 * history loaded). A read in flight is never thrown away because the counts
 * moved: it finishes and is shown, and one more read follows for what changed
 * meanwhile, so a busy workspace still gets its week drawn. A workspace switch
 * drops the old workspace's week (and any read for it) at once. If the history
 * cannot be read, the recent page stands in and the card says so ("unread").
 */
export function useThroughputWindow(
  recent: TransferJob[],
  refreshKey: string,
  readPage: JobPageReader,
): ThroughputWindow {
  const [read, setRead] = useState<{ jobs: TransferJob[]; partial: boolean } | "failed" | null>(null);
  const live = useRef(true);
  const inFlight = useRef(false);
  const again = useRef(false);
  const scope = useRef(0);
  const start = useRef<() => void>(() => {});
  start.current = () => {
    inFlight.current = true;
    again.current = false;
    const asked = scope.current;
    readThroughputRuns(readPage)
      .then((got) => {
        if (live.current && asked === scope.current) setRead(got);
      })
      .catch(() => {
        // A failed re-read keeps the week already drawn; only no week at all is "unread".
        if (live.current && asked === scope.current) setRead((prev) => (prev && prev !== "failed" ? prev : "failed"));
      })
      .finally(() => {
        inFlight.current = false;
        if (live.current && (again.current || asked !== scope.current)) start.current();
      });
  };
  useEffect(() => {
    live.current = true;
    const onWorkspace = () => {
      scope.current += 1;
      setRead(null);
      // A read in flight restarts when it settles; otherwise read the new workspace now.
      if (!inFlight.current) start.current();
    };
    window.addEventListener(WORKSPACE_CHANGED_EVENT, onWorkspace);
    return () => {
      live.current = false;
      window.removeEventListener(WORKSPACE_CHANGED_EVENT, onWorkspace);
    };
  }, []);
  useEffect(() => {
    if (inFlight.current) {
      again.current = true;
      return;
    }
    start.current();
  }, [refreshKey, readPage]);
  if (read && read !== "failed") return throughputWindow(read.jobs, { partialReason: read.partial ? "truncated" : null });
  if (read === "failed") return throughputWindow(recent, { partialReason: "unread" });
  return { ...throughputWindow([]), loading: true };
}
