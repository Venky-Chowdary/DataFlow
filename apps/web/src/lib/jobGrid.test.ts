/**
 * Jobs grid model: verification, attention, sort, CSV and layout persistence.
 * Run: npx tsx --test apps/web/src/lib/jobGrid.test.ts
 */
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  csvCell,
  DEFAULT_JOBS_GRID_PREFS,
  DEFAULT_JOBS_GRID_SORT,
  jobDetailSubtitle,
  jobNeedsAttention,
  jobStatusShortLabel,
  jobVerdict,
  jobVerdictTitle,
  jobsCsv,
  JOBS_CSV_HEADER,
  jobVerification,
  nextJobsGridSort,
  readJobsGridPrefs,
  sortJobsForGrid,
  writeJobsGridPrefs,
} from "./jobGrid.js";
import type { TransferJob } from "./types.js";

function job(id: string, patch: Partial<TransferJob> = {}): TransferJob {
  return {
    _id: id,
    name: id,
    status: "completed",
    source_type: "postgresql",
    source_name: "src",
    destination_type: "snowflake",
    destination_database: "wh",
    destination_collection: id,
    records_processed: 10,
    created_at: "2026-11-10T10:00:00",
    ...patch,
  } as TransferJob;
}

const independent = {
  passed: true,
  coverage: "full_checksum",
  checksum_scope: "whole_table",
  source_checksum: "abc",
  target_checksum: "abc",
  source_checksum_provenance: "independent_source_reread",
  source_rows: 10,
  target_rows: 10,
};

describe("jobVerification", () => {
  it("uses the detail card's Gate-8 rules on the list summary", () => {
    const proven = jobVerification(job("a", { verification_summary: independent }));
    assert.equal(proven.label, "Independent re-read");
    assert.equal(proven.tone, "ok");

    const failed = jobVerification(job("b", { verification_summary: { passed: false, message: "4 rows differ" } }));
    assert.equal(failed.label, "Failed");
    assert.equal(failed.tone, "danger");
    assert.match(failed.title, /4 rows differ/);

    const sample = jobVerification(job("c", {
      verification_summary: { passed: true, coverage: "sample", sample_compare: { passed: true, compared: 50 } },
    }));
    assert.equal(sample.label, "Sample verified");
    assert.equal(sample.tone, "warn", "a sample is never a green population proof");
  });

  it("relabels a last-table digest on a multi-table run like the detail does", () => {
    const multi = jobVerification(job("m", {
      verification_summary: independent,
      multi_stream: true,
      stream_count: 2,
    } as Partial<TransferJob>));
    assert.equal(multi.label, "Last stream checksum");
    assert.equal(multi.tone, "warn");
  });

  it("never invents a verdict", () => {
    assert.equal(jobVerification(job("r", { status: "running" })).label, "Pending");
    assert.equal(jobVerification(job("q", { status: "queued", verification_summary: independent })).label, "Pending");
    assert.equal(jobVerification(job("f", { status: "failed" })).label, "Not run");
    assert.equal(jobVerification(job("x", { status: "cancelled" })).label, "Not run");
    const none = jobVerification(job("n"));
    assert.equal(none.label, "Not captured");
    assert.equal(none.tone, "muted");
    assert.equal(jobVerification(job("n2", { verification_summary: {} })).label, "Not captured");
  });

  it("reports quarantined rows next to the verdict, not instead of it", () => {
    const view = jobVerification(job("q", { rejected_rows: 37, verification_summary: independent }));
    assert.equal(view.quarantined, 37);
    assert.equal(view.label, "Independent re-read");
  });
});

describe("jobVerdict (the Trust Report's five words, never a grid-only vocabulary)", () => {
  const listed = (verdict: string, unexplained = 0) => ({ verdict, unexplained, method: "full" }) as TransferJob["parity_verdict"];

  it("shows the verdict the API stated for the run", () => {
    assert.equal(jobVerdict(job("p", { verification_summary: independent, parity_verdict: listed("proven") })), "proven");
    assert.equal(jobVerdict(job("s", { verification_summary: { passed: true, coverage: "sample" }, parity_verdict: listed("no_difference_found") })), "no_difference_found");
    assert.equal(jobVerdict(job("u", { verification_summary: { passed: false }, parity_verdict: listed("unexplained", 4) })), "unexplained");
  });

  it("waits honestly: live runs are not checked yet, a loading verdict is Checking, a failed read says so", () => {
    assert.equal(jobVerdict(job("r", { status: "running", parity_verdict: listed("proven") })), "not_checked");
    assert.equal(jobVerdict(job("l", { verification_summary: independent })), "checking");
    assert.equal(jobVerdict(job("e", { verification_summary: independent, parity_verdict: null })), "not_loaded");
  });

  it("a backend unexplained verdict stays Unexplained when Gate-8 fully passed", () => {
    const row = job("both", {
      verification_summary: independent,
      parity_verdict: listed("unexplained", 1),
    });
    assert.equal(jobVerdict(row), "unexplained");
  });

  it("a run Gate-8 never reconciled is Unverifiable (the API's rule), with no read needed", () => {
    assert.equal(jobVerdict(job("n")), "unverifiable");
    assert.equal(jobVerdict(job("f", { status: "failed" })), "unverifiable");
  });

  it("keeps the Gate-8 basis and held rows in the tooltip, not in the word", () => {
    const title = jobVerdictTitle(job("q", { verification_summary: independent, rejected_rows: 37, parity_verdict: listed("proven") }));
    assert.match(title, /^Every row was compared and the destination matches the source\. Checked by: Independent re-read\. 37 rows held in quarantine\.$/);
  });

  it("sorts what needs a person first", () => {
    const rows = [
      job("proven", { verification_summary: independent, parity_verdict: listed("proven") }),
      job("bad", { verification_summary: { passed: false }, parity_verdict: listed("unexplained", 2) }),
      job("none"),
    ];
    assert.deepEqual(sortJobsForGrid(rows, { column: "verification", dir: "asc" }, { name: (j) => j._id }).map((j) => j._id), ["bad", "none", "proven"]);
  });
});

describe("jobStatusShortLabel", () => {
  it("keeps grid status to one short word, the full label stays available", () => {
    assert.equal(jobStatusShortLabel("completed_with_quarantine"), "Quarantined");
    assert.equal(jobStatusShortLabel("completed_with_warnings"), "Warnings");
    assert.equal(jobStatusShortLabel("completed"), "Completed");
    assert.equal(jobStatusShortLabel("failed"), "Failed");
    assert.equal(jobStatusShortLabel("needs_approval"), "Needs approval");
  });
});

describe("jobNeedsAttention", () => {
  it("is a failed run or a failed Gate-8 verification", () => {
    assert.equal(jobNeedsAttention(job("a", { status: "failed" })), true);
    assert.equal(jobNeedsAttention(job("b", { verification_summary: { passed: false } })), true);
    assert.equal(jobNeedsAttention(job("c", { verification_summary: independent })), false);
    assert.equal(jobNeedsAttention(job("d")), false);
    assert.equal(jobNeedsAttention(job("e", { status: "running" })), false);
    assert.equal(jobNeedsAttention(job("f", { status: "completed", cancel_requested: true })), false);
  });
});

describe("sortJobsForGrid", () => {
  const name = (j: TransferJob) => j.name || j._id;
  const rows = [
    job("charlie", { records_processed: 5, started_at: "2026-11-10T10:00:00", completed_at: "2026-11-10T10:05:00" }),
    job("alpha", { records_processed: 50, started_at: "2026-11-10T09:00:00", completed_at: "2026-11-10T09:01:00" }),
    job("bravo", { records_processed: undefined as unknown as number, status: "failed" }),
  ];

  it("keeps the server order (newest first) for the default sort", () => {
    assert.equal(sortJobsForGrid(rows, DEFAULT_JOBS_GRID_SORT, { name }), rows);
  });

  it("sorts by name, rows and duration with missing values last", () => {
    const ids = (list: TransferJob[]) => list.map((j) => j._id);
    assert.deepEqual(ids(sortJobsForGrid(rows, { column: "job", dir: "asc" }, { name })), ["alpha", "bravo", "charlie"]);
    assert.deepEqual(ids(sortJobsForGrid(rows, { column: "job", dir: "desc" }, { name })), ["charlie", "bravo", "alpha"]);
    assert.deepEqual(ids(sortJobsForGrid(rows, { column: "rows", dir: "desc" }, { name })), ["alpha", "charlie", "bravo"]);
    // bravo's cell shows "0 writer ack", so it sorts as 0 — the number on screen.
    assert.deepEqual(ids(sortJobsForGrid(rows, { column: "rows", dir: "asc" }, { name })), ["bravo", "charlie", "alpha"]);
    assert.deepEqual(ids(sortJobsForGrid(rows, { column: "duration", dir: "asc" }, { name })), ["alpha", "charlie", "bravo"]);
    assert.deepEqual(ids(sortJobsForGrid(rows, { column: "status", dir: "asc" }, { name })), ["bravo", "charlie", "alpha"]);
  });

  it("is stable for equal keys", () => {
    const same = [job("one"), job("two"), job("three")];
    assert.deepEqual(
      sortJobsForGrid(same, { column: "mode", dir: "asc" }, { name }).map((j) => j._id),
      ["one", "two", "three"],
    );
  });

  it("flips the same column and starts numbers newest/largest first", () => {
    assert.deepEqual(nextJobsGridSort(DEFAULT_JOBS_GRID_SORT, "started"), { column: "started", dir: "asc" });
    assert.deepEqual(nextJobsGridSort(DEFAULT_JOBS_GRID_SORT, "job"), { column: "job", dir: "asc" });
    assert.deepEqual(nextJobsGridSort({ column: "job", dir: "asc" }, "rows"), { column: "rows", dir: "desc" });
  });
});

describe("jobsCsv", () => {
  it("writes the header, one row per job and RFC 4180 quoting", () => {
    const csv = jobsCsv(
      [
        job("6731abcd", {
          name: 'orders, "east"',
          status: "failed",
          sync_mode: "incremental_append",
          error: "line one\nline two",
          started_at: "2026-11-10T10:00:00",
          completed_at: "2026-11-10T10:00:38",
        }),
        job("6731ef01", { verification_summary: independent, rejected_rows: 3 }),
      ],
      { name: (j) => j.name || j._id },
    );
    const lines = csv.split("\r\n");
    assert.equal(lines[0], JOBS_CSV_HEADER.join(","));
    assert.ok(lines[1].startsWith('6731abcd,"orders, ""east""",Failed,postgresql,src,snowflake,'));
    assert.match(csv, /Incremental append/);
    assert.match(csv, /,38s,2026-11-10T10:00:00\.000Z,2026-11-10T10:00:38\.000Z,"line one\nline two"/);
    assert.match(lines.at(-2) || "", /,Checking,Independent re-read,3,/);
    assert.match(lines[1], /,Unverifiable,Not run,,/, "a failed run Gate-8 never checked");
    assert.equal(lines.at(-1), "", "the file ends with a line break");
  });

  it("defuses cells a spreadsheet would run as a formula", () => {
    assert.equal(csvCell("=HYPERLINK(1)"), "'=HYPERLINK(1)");
    assert.equal(csvCell("+1x"), "'+1x");
    assert.equal(csvCell("-2+3"), "'-2+3");
    assert.equal(csvCell("@x"), "'@x");
    // G7-F2: the API's rule — a plain numeral is a number, never a formula.
    assert.equal(csvCell("+1"), "+1");
    assert.equal(csvCell("-2"), "-2");
    assert.equal(csvCell("'=x"), "''=x");
    assert.equal(csvCell(null), "");
    assert.equal(csvCell(12), "12");
  });
});

describe("grid layout preferences", () => {
  function storage(seed: Record<string, string> = {}, fail = false) {
    const data = new Map(Object.entries(seed));
    return {
      getItem: (k: string) => { if (fail) throw new Error("blocked"); return data.get(k) ?? null; },
      setItem: (k: string, v: string) => { if (fail) throw new Error("quota"); data.set(k, v); },
      data,
    };
  }

  function withWindow<T>(store: ReturnType<typeof storage>, run: () => T): T {
    const previous = (globalThis as { window?: unknown }).window;
    (globalThis as { window?: unknown }).window = { localStorage: store };
    try {
      return run();
    } finally {
      (globalThis as { window?: unknown }).window = previous;
    }
  }

  it("round-trips density and hidden columns per key", () => {
    const store = storage();
    withWindow(store, () => {
      writeJobsGridPrefs({ density: "comfortable", hidden: ["mode", "duration"] }, "k:a@example.com");
      assert.deepEqual(readJobsGridPrefs("k:a@example.com"), { density: "comfortable", hidden: ["mode", "duration"] });
      assert.deepEqual(readJobsGridPrefs("k:b@example.com"), DEFAULT_JOBS_GRID_PREFS, "another operator keeps the default");
    });
  });

  it("ignores unknown or required columns and bad JSON", () => {
    const store = storage({
      tampered: JSON.stringify({ density: "huge", hidden: ["status", "job", "bogus", "rows", "rows"] }),
      broken: "{not json",
    });
    withWindow(store, () => {
      assert.deepEqual(readJobsGridPrefs("tampered"), { density: "compact", hidden: ["rows"] });
      assert.deepEqual(readJobsGridPrefs("broken"), DEFAULT_JOBS_GRID_PREFS);
    });
  });

  it("survives blocked storage", () => {
    const store = storage({}, true);
    withWindow(store, () => {
      assert.deepEqual(readJobsGridPrefs("k"), DEFAULT_JOBS_GRID_PREFS);
      assert.doesNotThrow(() => writeJobsGridPrefs({ density: "compact", hidden: [] }, "k"));
    });
  });
});

describe("jobDetailSubtitle", () => {
  it("names the engines and the mode", () => {
    assert.equal(
      jobDetailSubtitle({ source_type: "sqlserver", destination_type: "snowflake", sync_mode: "incremental_deduped" }),
      "SQL Server → Snowflake · Incremental deduped",
    );
    assert.equal(jobDetailSubtitle({ source_type: "mysql", destination_type: "postgresql" }), "MySQL → PostgreSQL");
  });
});

// ── Review follow-ups ─────────────────────────────────────────────────────

import { classifyGate8Status, presentMultiStreamGate8 } from "../components/transfer/gate8Status.js";
import { jobRowsDisplay, jobsCsvBlobParts, jobRunEligibility } from "./jobGrid.js";

describe("review: attention and actions read the raw status", () => {
  it("a failed run with a late cancel flag still needs attention", () => {
    assert.equal(jobNeedsAttention(job("fc", { status: "failed", cancel_requested: true })), true);
  });

  it("offers Retry only for a run whose stored status allows it", () => {
    const running = jobRunEligibility(job("r", { status: "running", cancel_requested: true }));
    assert.equal(running.retry, false, "the API refuses to retry a run that is still running");
    assert.equal(running.cancel, true);
    const failed = jobRunEligibility(job("f", { status: "failed", cancel_requested: true }));
    assert.deepEqual(failed, { retry: true, sync: false, cancel: false });
    assert.deepEqual(jobRunEligibility(job("c")), { retry: false, sync: true, cancel: false });
  });
});

describe("review: Rows sorts on the number the cell shows", () => {
  const name = (j: TransferJob) => j.name || j._id;
  const paymentsLike = job("payments", {
    records_processed: 1_204_331,
    row_accounting: { dest_count: 1_204_327, writer_ack: 1_204_331, balanced: false, conservation_kind: "overwrite", rows_written_source: "gate8_dest_readback" },
  } as Partial<TransferJob>);
  const between = job("between", { records_processed: 1_204_329 });

  it("shows the dest COUNT(*) and sorts by it, not by the writer ack", () => {
    assert.equal(jobRowsDisplay(paymentsLike).text, "1,204,327");
    assert.equal(jobRowsDisplay(paymentsLike).value, 1_204_327);
    assert.deepEqual(
      sortJobsForGrid([paymentsLike, between], { column: "rows", dir: "asc" }, { name }).map((j) => j._id),
      ["payments", "between"],
    );
  });

  it("an upsert that updated existing keys shows rows written, not dest delta 0", () => {
    const upsert = job("upsert", {
      sync_mode: "upsert",
      records_processed: 29,
      row_accounting: {
        conservation_kind: "keyed",
        rows_written: 29,
        writer_ack: 29,
        dest_delta: 0,
        dest_count: 29,
        dest_count_before: 29,
        inserts: 0,
        updates: 29,
        deletes: 0,
        balanced: true,
        rows_written_source: "gate8_dest_readback",
      },
    } as Partial<TransferJob>);
    const shown = jobRowsDisplay(upsert);
    assert.equal(shown.text, "29");
    assert.equal(shown.value, 29);
    assert.match(shown.title, /rows written/i);
    assert.match(shown.title, /dest.*delta.*0|delta is 0/i);
    assert.doesNotMatch(shown.title, /29 at dest/);
  });

  it("a keyed run with no new rows still shows 0", () => {
    const empty = job("empty", {
      sync_mode: "incremental",
      records_processed: 0,
      row_accounting: {
        conservation_kind: "keyed",
        rows_written: 0,
        writer_ack: 0,
        dest_delta: 0,
        dest_count: 10,
        dest_count_before: 10,
        inserts: 0,
        updates: 0,
        deletes: 0,
        balanced: true,
        rows_written_source: "gate8_dest_readback",
      },
    } as Partial<TransferJob>);
    assert.equal(jobRowsDisplay(empty).text, "0");
    assert.equal(jobRowsDisplay(empty).value, 0);
  });

  it("overwrite and quarantine still show dest COUNT(*), not writer ack", () => {
    const overwrite = job("overwrite", {
      records_processed: 48_210,
      rejected_rows: 37,
      row_accounting: {
        dest_count: 48_173,
        writer_ack: 48_210,
        balanced: false,
        conservation_kind: "overwrite",
        rows_written_source: "gate8_dest_readback",
      },
    } as Partial<TransferJob>);
    assert.equal(jobRowsDisplay(overwrite).text, "48,173");
    assert.match(jobRowsDisplay(overwrite).title, /at dest/);
  });

  it("an unmeasured destination shows writer ack and does not call it dest COUNT", () => {
    const unmeasured = job("unmeasured", {
      records_processed: 29,
      row_accounting: {
        conservation_kind: "unmeasured",
        rows_written_source: "unmeasured",
        writer_ack: 29,
      },
    } as Partial<TransferJob>);
    const shown = jobRowsDisplay(unmeasured);
    assert.equal(shown.text, "29");
    assert.match(shown.title, /writer/i);
    assert.doesNotMatch(shown.title, /at dest/);
  });

  it("a live run shows and sorts by rows so far", () => {
    const live = job("live", { status: "running", progress_pct: 40, records_processed: 400, total_rows: 1000 });
    assert.deepEqual(
      { value: jobRowsDisplay(live).value, live: jobRowsDisplay(live).live, pct: jobRowsDisplay(live).pct },
      { value: 400, live: true, pct: 40 },
    );
  });
});

describe("review: the grid and the detail card classify with the same inputs", () => {
  const cases = [
    {
      label: "a phrase late in a long message",
      recon: { passed: true, source_checksum: "abc", message: `${"x".repeat(3000)} Verified by writer; read-back verifier not available.` },
      summary: undefined,
    },
    {
      label: "a last-table digest on a three-stream run",
      recon: independent,
      summary: { multi_stream: true, streams: [{ name: "a" }, { name: "b" }, { name: "c" }] },
    },
  ];
  for (const { label, recon, summary } of cases) {
    it(label, () => {
      const detail = classifyGate8Status(presentMultiStreamGate8(recon, summary)).label;
      // The list row as the API now ships it: the whole message and stream_count, no stream names.
      const row = job("g", {
        verification_summary: recon,
        ...(summary ? { multi_stream: true, stream_count: summary.streams.length } : {}),
      } as Partial<TransferJob>);
      assert.equal(jobVerification(row).label, detail);
    });
  }
});

describe("review: CSV for spreadsheets", () => {
  it("starts with a UTF-8 BOM so Excel reads arrows and ellipses", async () => {
    const bytes = new Uint8Array(await new Blob(jobsCsvBlobParts("a,b\r\n")).arrayBuffer());
    assert.deepEqual(Array.from(bytes.slice(0, 3)), [0xef, 0xbb, 0xbf]);
  });

  it("defuses tab and carriage-return prefixes and still quotes a comma", () => {
    assert.equal(csvCell("\t=1"), "'\t=1");
    assert.equal(csvCell("\r=1"), "\"'\r=1\"");
    assert.equal(csvCell("=SUM(A1,B1)"), "\"'=SUM(A1,B1)\"");
  });
});
