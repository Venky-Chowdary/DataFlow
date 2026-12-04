/**
 * D415 (round 78): the Throughput card while the week is still being read.
 *
 * QA, build 4871b: "Throughput draws only Tuesday; at a 10 s render the card
 * says 'No throughput yet' while history is still loading." Until the week's
 * read answered, the card drew the recent page (the newest runs, all from
 * today) as if it were the week, with no note, or the empty state over an
 * empty page; and every change of the job counts (a run completing) threw the
 * read in flight away and began again, so on a busy workspace the week never
 * drew. The day buckets also read the job store's offset-less UTC timestamps
 * as local time.
 */
import assert from "node:assert/strict";
import { after, describe, it } from "node:test";
import { JSDOM } from "jsdom";

process.env.TZ = "America/New_York";

const dom = new JSDOM("<!doctype html><html><body></body></html>", { url: "http://localhost/" });
Object.assign(globalThis, {
  window: dom.window,
  document: dom.window.document,
  HTMLElement: dom.window.HTMLElement,
  Element: dom.window.Element,
  Node: dom.window.Node,
  MutationObserver: dom.window.MutationObserver,
  getComputedStyle: dom.window.getComputedStyle.bind(dom.window),
  IS_REACT_ACT_ENVIRONMENT: true,
});
dom.window.requestAnimationFrame = (callback) => {
  callback(0);
  return 0;
};
dom.window.cancelAnimationFrame = () => {};
Object.defineProperty(globalThis, "navigator", { value: dom.window.navigator, configurable: true });
Object.defineProperty(globalThis, "localStorage", { value: dom.window.localStorage, configurable: true });

function job(id: string, daysAgo: number, rows: number) {
  const created = new Date();
  created.setDate(created.getDate() - daysAgo);
  created.setHours(9, 0, 0, 0);
  return {
    _id: id, status: "completed", source_type: "postgresql", source_name: "orders", destination_type: "mysql",
    destination_name: "orders", created_at: created.toISOString(), records_processed: rows,
    row_accounting: { conservation_kind: "overwrite", rows_written_source: "dest_count", dest_count: rows, balanced: true },
  };
}

const WEEK = [job("mon-1", 1, 300), job("mon-2", 1, 48), job("today", 0, 648)];
let week = WEEK;
let readMs = 0;
let reads = 0;
let release: (() => void) | null = null;
/** The workspace settings' stored zone; ``null``: the settings cannot be read. */
let storedZone: string | null = null;
globalThis.fetch = (async (input: RequestInfo | URL) => {
  const url = String(input);
  if (url.includes("/workspace/settings") && storedZone) {
    return new Response(JSON.stringify({ org_name: "QA", timezone: storedZone, retention_days: 30 }));
  }
  if (!url.includes("/connectors/jobs")) throw new Error("offline in test");
  reads += 1;
  if (readMs < 0) {
    await new Promise<void>((resolve) => {
      release = resolve;
    });
  } else if (readMs) {
    await new Promise((resolve) => setTimeout(resolve, readMs));
  }
  return new Response(JSON.stringify({ jobs: week, total: week.length, filtered_total: week.length }));
}) as typeof fetch;

const { act, createElement } = await import("react");
const { createRoot } = await import("react-dom/client");
const { ToastProvider } = await import("../components/Toast.js");
const { DashboardPage } = await import("./DashboardPage.js");
const { throughputTiming } = await import("../lib/throughputWindow.js");
const TIMING = { ...throughputTiming };

function props(recent: ReturnType<typeof job>[], total = 400) {
  return {
    connectors: [],
    jobs: recent,
    history: { jobs: recent, total, filteredTotal: total, statusCounts: { completed: total - 20 } },
    schedules: [],
  };
}

async function mount(recent: ReturnType<typeof job>[]) {
  const host = document.createElement("div");
  document.body.appendChild(host);
  const root = createRoot(host);
  const render = async (p: ReturnType<typeof props>) =>
    act(async () => root.render(createElement(ToastProvider, null, createElement(DashboardPage, p as never))));
  await render(props(recent));
  return {
    host,
    render,
    async unmount() {
      await act(async () => root.unmount());
      document.body.innerHTML = "";
    },
  };
}

const wait = (ms: number) => act(async () => new Promise((resolve) => setTimeout(resolve, ms)));

function card(host: HTMLElement) {
  const badge = host.querySelector(".df2-overview-v3-card-badge")?.textContent || "";
  const chart = host.querySelector(".df2-overview-v3-chart-body")?.textContent || "";
  return { badge, chart, text: host.textContent || "" };
}

after(() => dom.window.close());

describe("Overview throughput card while the week is read (D415 round 78)", () => {
  it("never shows the empty state or the recent page as the week before the read answers", async () => {
    readMs = -1;
    const view = await mount([job("today-recent", 0, 12)]);
    try {
      await wait(10);
      const pending = card(view.host);
      assert.doesNotMatch(pending.text, /No throughput yet/);
      assert.notEqual(pending.badge, "12 conserved", "the recent page is not the week");
      assert.match(pending.badge, /Counting/);
      assert.match(pending.chart, /Counting this week's completed runs/);
      release?.();
      await wait(10);
      assert.equal(card(view.host).badge, "996 conserved");
    } finally {
      readMs = 0;
      await view.unmount();
    }
  });

  it("finishes the week's read although run counts change while it is in flight", async () => {
    readMs = 200;
    const view = await mount([job("today-recent", 0, 12)]);
    try {
      // A busy workspace: the counts move every 40 ms, faster than one read (200 ms).
      for (let i = 1; i <= 6; i += 1) {
        await wait(40);
        await view.render(props([job(`today-recent-${i}`, 0, 12)], 400 + i));
      }
      assert.equal(card(view.host).badge, "996 conserved");
    } finally {
      readMs = 0;
      await view.unmount();
    }
  });
});

describe("throughput card on a workspace switch", () => {
  it("drops the old workspace's week and reads the new one, though its counts look the same", async () => {
    const { WORKSPACE_CHANGED_EVENT } = await import("../lib/workspace.js");
    const view = await mount([job("today-recent", 0, 12)]);
    try {
      await wait(20);
      assert.equal(card(view.host).badge, "996 conserved");
      week = [job("other-ws", 2, 5)];
      await act(async () => {
        window.dispatchEvent(new window.Event(WORKSPACE_CHANGED_EVENT));
      });
      await wait(20);
      assert.equal(card(view.host).badge, "5 conserved");
    } finally {
      week = WEEK;
      await view.unmount();
    }
  });
});

describe("throughput card when the history is slow or busy (D415 review)", () => {
  it("stops counting and says so when the week's read never answers", async () => {
    readMs = -1;
    throughputTiming.readTimeoutMs = 60;
    const view = await mount([job("today-recent", 0, 12)]);
    try {
      await wait(150);
      const shown = card(view.host);
      assert.doesNotMatch(shown.badge, /Counting/);
      assert.equal(shown.badge, "12 conserved");
      assert.match(shown.text, /did not answer in time, so this counts only the 1 most recent runs/);
    } finally {
      release?.();
      readMs = 0;
      Object.assign(throughputTiming, TIMING);
      await view.unmount();
    }
  });

  it("reads once more after a burst of completed runs, not once per run", async () => {
    throughputTiming.followUpMs = 100;
    const view = await mount([job("today-recent", 0, 12)]);
    try {
      await wait(20);
      assert.equal(card(view.host).badge, "996 conserved");
      const before = reads;
      for (let i = 1; i <= 6; i += 1) {
        await view.render(props([job(`today-recent-${i}`, 0, 12)], 400 + i));
        await wait(20);
      }
      await wait(250);
      assert.equal(reads - before, 1, "one follow-up read for the burst");
    } finally {
      Object.assign(throughputTiming, TIMING);
      await view.unmount();
    }
  });
});

describe("throughput days in the workspace's zone", () => {
  it("names the zone its days are counted in: the stored zone, else UTC", async () => {
    storedZone = "Asia/Tokyo";
    let view = await mount([job("today-recent", 0, 12)]);
    try {
      await wait(20);
      assert.match(card(view.host).text, /\(Asia\/Tokyo days\)/);
    } finally {
      storedZone = null;
      await view.unmount();
    }
    view = await mount([job("today-recent", 0, 12)]);
    try {
      await wait(20);
      assert.match(card(view.host).text, /\(UTC days\)/);
    } finally {
      await view.unmount();
    }
  });

  it("bucket a run by the workspace zone's calendar, not the browser's", async () => {
    const { buildThroughputSeries } = await import("../lib/overviewAnalytics.js");
    const now = new Date(Date.UTC(2026, 11, 2, 20, 0, 0)); // Wed 2 Dec 15:00 New York, Thu 05:00 Tokyo
    const run = {
      _id: "tue-ny", status: "completed",
      created_at: "2026-12-02T03:00:00", // Tue 22:00 in New York, Wed 12:00 in Tokyo
      row_accounting: { conservation_kind: "overwrite", rows_written_source: "dest_count", dest_count: 7, balanced: true },
    };
    const tokyo = buildThroughputSeries([run as never], 7, now, "Asia/Tokyo");
    assert.deepEqual(tokyo.map((d) => d.rows), [0, 0, 0, 0, 0, 7, 0]); // Wed of a week ending Thu
    assert.equal(tokyo[6].label, new Date(Date.UTC(2026, 11, 3)).toLocaleDateString(undefined, { weekday: "short", timeZone: "UTC" }));
    const utc = buildThroughputSeries([run as never], 7, now, "UTC");
    assert.deepEqual(utc.map((d) => d.rows), [0, 0, 0, 0, 0, 0, 7]); // Wed of a week ending Wed
    const unknown = buildThroughputSeries([run as never], 7, now, "Not/AZone");
    assert.deepEqual(unknown.map((d) => d.rows), utc.map((d) => d.rows));
  });
});

describe("throughput day buckets", () => {
  it("read the job store's offset-less timestamps as UTC", async () => {
    const { buildThroughputSeries } = await import("../lib/overviewAnalytics.js");
    const now = new Date(2026, 11, 2, 15, 0, 0); // Wed 2 Dec, 15:00 New York
    const late = {
      _id: "late-tue", status: "completed",
      created_at: "2026-12-02T03:00:00.123000", // 22:00 Tue 1 Dec in New York
      row_accounting: { conservation_kind: "overwrite", rows_written_source: "dest_count", dest_count: 7, balanced: true },
    };
    const series = buildThroughputSeries([late as never], 7, now);
    assert.deepEqual(series.map((d) => d.rows), [0, 0, 0, 0, 0, 7, 0]);
  });
});
