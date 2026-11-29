/**
 * D415: the Overview Throughput card plots the same conserved rows its badge totals.
 *
 * QA (round 55): "517 conserved" over an empty chart; round 75: only the
 * current day drawn although runs completed all week. The badge summed every
 * completed job of the recent page (any age) and the chart bucketed only that
 * page, so neither covered the week and they disagreed.
 */
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import type { JobHistory, JobHistoryQuery } from "./jobHistory";
import type { TransferJob } from "./types";
import {
  THROUGHPUT_MAX_PAGES,
  readThroughputRuns,
  throughputPartialNote,
  throughputWindow,
  windowDateFrom,
} from "./throughputWindow";

const NOW = new Date(2026, 10, 25, 15, 0, 0); // local time, mid-afternoon

function job(id: string, daysAgo: number, rows: number | null, status = "completed"): TransferJob {
  const created = new Date(NOW);
  created.setDate(created.getDate() - daysAgo);
  created.setHours(9, 30, 0, 0);
  return {
    _id: id,
    status,
    created_at: created.toISOString(),
    row_accounting: rows == null
      ? { conservation_kind: "unmeasured", rows_written_source: "unmeasured" }
      : { conservation_kind: "overwrite", rows_written_source: "dest_count", dest_count: rows, balanced: true },
  } as unknown as TransferJob;
}

describe("throughput window", () => {
  it("plots each day's conserved rows and the badge is their sum", () => {
    const jobs = [
      job("mon-1", 1, 300), job("mon-2", 1, 48), job("tue", 0, 648), job("wed-q", 6, 20, "completed_with_quarantine"),
      job("warn", 3, 5, "completed_with_warnings"), job("unmeasured", 2, null), job("failed", 2, 999, "failed"),
      job("last-week", 9, 517),
    ];
    const w = throughputWindow(jobs, { now: NOW });
    assert.equal(w.series.length, 7);
    assert.deepEqual(w.series.map((d) => d.rows), [20, 0, 0, 5, 0, 348, 648]);
    assert.equal(w.total, 1021);
    assert.equal(w.total, w.series.reduce((s, d) => s + d.rows, 0));
  });

  it("reads zero for both when nothing conserved rows this week", () => {
    const w = throughputWindow([job("old", 12, 517), job("unmeasured", 1, null)], { now: NOW });
    assert.equal(w.total, 0);
    assert.ok(w.series.every((d) => d.rows === 0));
  });

  it("asks for the window's completed runs a day early, so no time zone loses a run", () => {
    const from = windowDateFrom(NOW);
    const start = new Date(NOW);
    start.setDate(start.getDate() - 6);
    start.setHours(0, 0, 0, 0);
    assert.ok(Date.parse(`${from}T00:00:00Z`) <= start.getTime());
    assert.ok(start.getTime() - Date.parse(`${from}T00:00:00Z`) <= 2 * 24 * 3600 * 1000);
  });

  it("reads every page of the window, not only the recent page", async () => {
    const all = Array.from({ length: 250 }, (_, i) => job(`j${i}`, i % 7, 1));
    const asked: Partial<JobHistoryQuery>[] = [];
    const read = async (q: Partial<JobHistoryQuery>): Promise<JobHistory> => {
      asked.push(q);
      const rows = all.slice(q.offset ?? 0, (q.offset ?? 0) + (q.limit ?? 0));
      return { jobs: rows, total: 400, filteredTotal: all.length, statusCounts: {} };
    };
    const got = await readThroughputRuns(read, NOW);
    assert.equal(got.jobs.length, 250);
    assert.equal(got.partial, false);
    assert.deepEqual(asked.map((q) => q.offset), [0, 100, 200]);
    assert.ok(asked.every((q) => q.status === "completed" && q.limit === 100 && q.dateFrom === windowDateFrom(NOW)));
    assert.equal(throughputWindow(got.jobs, { now: NOW }).total, 250);
  });

  it("says it is partial when the week holds more runs than one read takes", async () => {
    let n = 0;
    const read = async (q: Partial<JobHistoryQuery>): Promise<JobHistory> => ({
      jobs: Array.from({ length: q.limit ?? 0 }, () => job(`k${n++}`, 0, 1)),
      total: 99999, filteredTotal: 99999, statusCounts: {},
    });
    const got = await readThroughputRuns(read, NOW);
    assert.equal(got.partial, true);
    assert.equal(got.jobs.length, THROUGHPUT_MAX_PAGES * 100);
  });

  it("words the partial note by what was counted", () => {
    const unread = throughputWindow([job("a", 0, 1)], { now: NOW, partialReason: "unread" });
    assert.match(throughputPartialNote(unread), /could not be read, so this counts only the 1 most recent runs shown/);
    assert.doesNotMatch(throughputPartialNote(unread), /week/);
    const truncated = throughputWindow([job("a", 0, 1)], { now: NOW, partialReason: "truncated" });
    assert.equal(throughputPartialNote(truncated), "Partial: counts the newest 1 completed runs of the week only.");
    assert.equal(throughputPartialNote(throughputWindow([], { now: NOW })), "");
  });
});
