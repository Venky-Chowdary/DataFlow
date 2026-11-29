/**
 * The Overview's Throughput card: one series for the chart and its badge (D415).
 *
 * The badge used to sum every completed job of the recent page (any age) while
 * the chart bucketed only that page's jobs created in the last seven days, so
 * the card read "517 conserved" over an empty chart, or drew only today. Now
 * both come from the completed runs created in the seven-day window, read from
 * the job history page by page, and the badge is the sum of the plotted days.
 */

import { useEffect, useState } from "react";
import type { JobHistory, JobHistoryQuery } from "./jobHistory";
import { buildThroughputSeries, type DayThroughput } from "./overviewAnalytics";
import type { TransferJob } from "./types";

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
 * workspace changed). Until the read answers, and if it fails, the recent page
 * stands in; a failed read is marked partial so the card says so.
 */
export function useThroughputWindow(
  recent: TransferJob[],
  refreshKey: string,
  readPage: JobPageReader,
): ThroughputWindow {
  const [read, setRead] = useState<{ jobs: TransferJob[]; partial: boolean } | "failed" | null>(null);
  useEffect(() => {
    let live = true;
    readThroughputRuns(readPage)
      .then((got) => {
        if (live) setRead(got);
      })
      .catch(() => {
        if (live) setRead("failed");
      });
    return () => {
      live = false;
    };
  }, [refreshKey, readPage]);
  if (read && read !== "failed") return throughputWindow(read.jobs, { partialReason: read.partial ? "truncated" : null });
  // Still reading: the recent page stands in. Unreadable: the same, said on the card.
  return throughputWindow(recent, { partialReason: read === "failed" ? "unread" : null });
}
