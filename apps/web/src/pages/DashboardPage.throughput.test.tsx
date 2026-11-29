/**
 * D415 on the Overview itself: the Throughput badge equals the sum of the days
 * the chart plots, both from the week's completed runs (read from the job
 * history), never from the recent page alone. QA saw "517 conserved" over an
 * empty chart, and a chart that drew only today.
 */
import assert from "node:assert/strict";
import { after, describe, it } from "node:test";
import { JSDOM } from "jsdom";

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

// The week's completed runs, as the job history answers them (two days, 348 + 648 rows).
const WEEK = [job("mon-1", 1, 300), job("mon-2", 1, 48), job("today", 0, 648)];
let jobsAnswer: () => Response = () => new Response(JSON.stringify({ jobs: WEEK, total: 3, filtered_total: 3 }));
const asked: string[] = [];
globalThis.fetch = (async (input: RequestInfo | URL) => {
  const url = String(input);
  asked.push(url);
  if (url.includes("/connectors/jobs")) return jobsAnswer();
  throw new Error("offline in test");
}) as typeof fetch;

const { act, createElement } = await import("react");
const { createRoot } = await import("react-dom/client");
const { ToastProvider } = await import("../components/Toast.js");
const { DashboardPage } = await import("./DashboardPage.js");

async function renderOverview(recent: ReturnType<typeof job>[]) {
  const host = document.createElement("div");
  document.body.appendChild(host);
  const root = createRoot(host);
  const props = {
    connectors: [],
    jobs: recent,
    history: { jobs: recent, total: 400, filteredTotal: 400, statusCounts: { completed: 380 } },
    schedules: [],
  };
  await act(async () => root.render(createElement(ToastProvider, null, createElement(DashboardPage, props as never))));
  await act(async () => new Promise((resolve) => setTimeout(resolve, 20)));
  return {
    host,
    async unmount() {
      await act(async () => root.unmount());
      document.body.innerHTML = "";
    },
  };
}

function card(host: HTMLElement) {
  const badge = host.querySelector(".df2-overview-v3-card-badge")?.textContent || "";
  const summary = host.querySelector("figure.df2-chart-throughput svg")?.getAttribute("aria-label") || "";
  const plotted = [...summary.matchAll(/ ([\d,]+)(?:,|$)/g)].map((m) => Number(m[1].replace(/,/g, "")));
  return { badge, plotted, text: host.textContent || "" };
}

after(() => dom.window.close());

describe("Overview throughput card (D415)", () => {
  it("plots the week's runs and the badge is the sum of the plotted days", async () => {
    // The recent page holds only an old run: it is outside the week and is neither plotted nor totalled.
    const view = await renderOverview([job("last-week", 9, 517)]);
    try {
      const { badge, plotted } = card(view.host);
      assert.ok(asked.some((u) => u.includes("status=completed") && u.includes("date_from=")), asked.join(" "));
      assert.equal(plotted.length, 7);
      assert.equal(plotted.reduce((s, n) => s + n, 0), 996);
      assert.equal(badge, "996 conserved");
      assert.equal(plotted[6], 648);
      assert.equal(plotted[5], 348);
    } finally {
      await view.unmount();
    }
  });

  it("shows zero in both, and the empty state, when the week conserved nothing", async () => {
    jobsAnswer = () => new Response(JSON.stringify({ jobs: [], total: 0, filtered_total: 0 }));
    const view = await renderOverview([job("last-week", 9, 517)]);
    try {
      const { badge, text } = card(view.host);
      assert.equal(badge, "0 conserved");
      assert.match(text, /No throughput yet/);
    } finally {
      await view.unmount();
    }
  });

  it("says the count is partial when the history could not be read", async () => {
    jobsAnswer = () => new Response("{}", { status: 503 });
    const view = await renderOverview([job("today", 0, 12)]);
    try {
      const { badge, plotted, text } = card(view.host);
      assert.equal(badge, "12 conserved");
      assert.equal(plotted.reduce((s, n) => s + n, 0), 12);
      // The note says what was counted: the recent page, not the week (review round).
      assert.match(text, /Partial: the job history could not be read, so this counts only the 1 most recent runs shown on this page\./);
      assert.doesNotMatch(text, /of the week/);
    } finally {
      await view.unmount();
    }
  });
});
