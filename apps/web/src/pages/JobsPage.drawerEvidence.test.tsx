/**
 * DW-D480: the job drawer must not paint the slim list row's trust score,
 * mapping count, or posture while the detail read is still in flight.
 * Those figures flip when the full record arrives.
 */
import assert from "node:assert/strict";
import { after, afterEach, describe, it } from "node:test";
import { JSDOM } from "jsdom";
import type { JobHistory, JobHistoryQuery } from "../lib/jobHistory.js";
import type { TransferJob } from "../lib/types.js";

const dom = new JSDOM("<!doctype html><html><body></body></html>", { url: "http://localhost/" });
Object.assign(globalThis, {
  window: dom.window,
  document: dom.window.document,
  localStorage: dom.window.localStorage,
  sessionStorage: dom.window.sessionStorage,
  HTMLElement: dom.window.HTMLElement,
  Element: dom.window.Element,
  Node: dom.window.Node,
  CustomEvent: dom.window.CustomEvent,
  MutationObserver: dom.window.MutationObserver,
  getComputedStyle: dom.window.getComputedStyle.bind(dom.window),
  IS_REACT_ACT_ENVIRONMENT: true,
});
Object.defineProperty(globalThis, "navigator", { value: dom.window.navigator, configurable: true });
dom.window.HTMLElement.prototype.scrollIntoView = () => {};
dom.window.requestAnimationFrame = (callback) => {
  callback(0);
  return 0;
};
dom.window.cancelAnimationFrame = () => {};
dom.window.matchMedia = (query: string) => ({
  matches: false,
  media: query,
  onchange: null,
  addListener() {},
  removeListener() {},
  addEventListener() {},
  removeEventListener() {},
  dispatchEvent: () => true,
}) as MediaQueryList;

function mappings(count: number) {
  return Array.from({ length: count }, (_, i) => ({
    source: `c${i}`,
    target: `c${i}`,
    source_type: "text",
    target_type: "text",
  }));
}

function trust(score: number, grade: string, label: string, detail: string) {
  return {
    score,
    grade,
    tone: score >= 85 ? "ok" : "warn",
    confidence: "medium",
    factors: [],
    next_action: { code: label.startsWith("Investigate") ? "reconcile" : "ok", label, detail },
  };
}

const LIST_JOB = {
  _id: "drawer-1",
  name: "Orders drawer",
  status: "completed",
  source_type: "postgresql",
  destination_type: "mysql",
  records_processed: 10,
  created_at: "2026-12-15T12:00:00Z",
  trust: trust(84, "B", "Trust posture healthy", "No action required from composite factors."),
  transfer_request: { mappings: mappings(4) },
} as unknown as TransferJob;

const DETAIL_JOB = {
  ...LIST_JOB,
  trust: trust(87, "B", "Investigate Gate-8", "Export proof JSON or re-run Validate after fixing drift."),
  transfer_request: { mappings: mappings(9) },
  mapping_proof: {
    dest_mode: "match_existing",
    mappings: mappings(9),
    summary: { mapped_count: 9 },
  },
} as unknown as TransferJob;

const PAGE: JobHistory = {
  jobs: [LIST_JOB],
  total: 1,
  filteredTotal: 1,
  statusCounts: { completed: 1 },
  attentionCount: 0,
};

let releaseDetail: ((job: TransferJob) => void) | null = null;
let detailFails = false;
const originalFetch = globalThis.fetch;
globalThis.fetch = (async (input: RequestInfo | URL) => {
  const url = String(input);
  if (url.includes("/connectors/jobs/drawer-1") && !url.includes("/mapping")) {
    if (detailFails) return new Response(JSON.stringify({ detail: "detail down" }), { status: 503 });
    const job = await new Promise<TransferJob>((resolve) => {
      releaseDetail = resolve;
    });
    return new Response(JSON.stringify(job), { headers: { "Content-Type": "application/json" } });
  }
  if (url.includes("/mapping-proof")) {
    return new Response(JSON.stringify({ job_id: "drawer-1", mapping_proof: DETAIL_JOB.mapping_proof }), {
      headers: { "Content-Type": "application/json" },
    });
  }
  return new Response("{}", { status: 404 });
}) as typeof fetch;

const { act, createElement } = await import("react");
const { createRoot } = await import("react-dom/client");
const { JobsPage } = await import("./JobsPage.js");
const { ToastProvider } = await import("../components/Toast.js");
const { ConfirmProvider } = await import("../components/ui/ConfirmDialog.js");

let root: ReturnType<typeof createRoot> | undefined;
let host: HTMLDivElement;

async function settle(ms = 20) {
  await act(async () => {
    await new Promise((resolve) => setTimeout(resolve, ms));
  });
}

async function renderDrawer() {
  host = document.createElement("div");
  document.body.appendChild(host);
  root = createRoot(host);
  await act(async () => {
    root!.render(createElement(ToastProvider, null,
      createElement(ConfirmProvider, null,
        createElement(JobsPage, {
          jobs: [],
          initialJobId: "drawer-1",
          onLoadPage: async (_q: JobHistoryQuery) => PAGE,
          onRefresh: () => {},
        }),
      ),
    ));
  });
  await settle(80);
  if (!text().includes("Trust score") && !text().includes("Trust unavailable")) {
    const row = host.querySelector("#job-item-drawer-1") || [...host.querySelectorAll("button, a, tr")].find((node) => (node.textContent || "").includes("Orders drawer"));
    assert.ok(row, "job row");
    await act(async () => {
      (row as HTMLElement).click();
    });
    await settle(40);
  }
}

const text = () => document.body.textContent || "";

afterEach(async () => {
  releaseDetail = null;
  detailFails = false;
  await act(async () => root?.unmount());
  root = undefined;
  host?.remove();
});

after(() => {
  globalThis.fetch = originalFetch;
  dom.window.close();
});

describe("Job drawer evidence while detail loads", () => {
  it("does not show the list row's trust score, mapping count, or posture before detail arrives", async () => {
    await renderDrawer();
    assert.match(text(), /Orders drawer/);
    assert.doesNotMatch(text(), /Job trust score 84|Trust posture healthy/);
    assert.doesNotMatch(document.querySelector("#job-tab-mapping")?.textContent || "", /4/);
    assert.match(text(), /Pending/);

    assert.ok(releaseDetail, "detail read started");
    await act(async () => {
      releaseDetail!(DETAIL_JOB);
    });
    await settle(40);
    assert.match(document.querySelector(".df2-trust-score")?.getAttribute("aria-label") || "", /87/);
    assert.match(text(), /Investigate Gate-8/);
    assert.doesNotMatch(text(), /Trust posture healthy/);
    const mappingTab = document.querySelector("#job-tab-mapping");
    assert.ok(mappingTab);
    await act(async () => {
      (mappingTab as HTMLButtonElement).click();
    });
    await settle();
    assert.match(text(), /9/);
    assert.doesNotMatch(document.querySelector("#job-tab-mapping")?.textContent || "", /4/);
  });

  it("says Trust unavailable when the detail read fails, and does not fall back to the list score", async () => {
    detailFails = true;
    await renderDrawer();
    await settle(1600);
    assert.match(text(), /Trust unavailable/);
    assert.doesNotMatch(text(), /Job trust score 84|Trust posture healthy/);
    assert.doesNotMatch(document.querySelector("#job-tab-mapping")?.textContent || "", /4/);
  });
});
