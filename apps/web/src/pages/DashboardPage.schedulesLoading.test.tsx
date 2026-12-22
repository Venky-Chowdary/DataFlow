/**
 * DW-D483: the Overview Schedules card must not say "No schedules yet"
 * while its own read is in flight, or after that read fails.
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

function json(body: unknown): Response {
  return new Response(JSON.stringify(body), { headers: { "Content-Type": "application/json" } });
}

let scheduleReads = 0;
let schedulesShouldFail = false;
globalThis.fetch = (async (input: RequestInfo | URL) => {
  const url = String(input);
  if (url.includes("/schedules/")) {
    scheduleReads += 1;
    if (schedulesShouldFail) throw new Error("Failed to fetch schedules");
    return json([{ id: "nightly", name: "Nightly orders", enabled: true }]);
  }
  if (url.includes("/workspace/settings")) return json({ timezone: "UTC" });
  if (url.includes("/jobs")) return json({ jobs: [], total: 0, filtered_total: 0, status_counts: {} });
  if (url.includes("/parity/summary")) {
    return json({
      generated_at: "2026-12-15T00:00:00Z",
      kpis: {
        runs: 0,
        fully_proven_pct: null,
        runs_with_unexplained: 0,
        runs_failed_verification: 0,
        signoffs: 0,
        most_drifting_table: null,
      },
      runs: [],
      heatmap: { tables: [], job_ids: [], cells: [] },
    });
  }
  return json({});
}) as typeof fetch;

const { act, createElement, useEffect, useState } = await import("react");
const { createRoot } = await import("react-dom/client");
const { ToastProvider } = await import("../components/Toast.js");
const { DashboardPage } = await import("./DashboardPage.js");
const { fetchSchedules } = await import("../lib/api.js");

function schedulesCard(host: HTMLElement): string {
  const card = [...host.querySelectorAll("article")].find((node) =>
    node.querySelector("h2")?.textContent === "Schedules",
  );
  return card?.textContent || "";
}

async function mount(opts: {
  schedulesLoading?: boolean;
  listsLoading?: boolean;
  schedules?: Array<{ id: string; name: string; enabled: boolean }>;
  schedulesLoadError?: string;
  onRetrySchedules?: () => void;
} = {}) {
  const host = document.createElement("div");
  document.body.appendChild(host);
  const root = createRoot(host);
  const render = async (next: typeof opts) => {
    await act(async () => {
      root.render(createElement(ToastProvider, null, createElement(DashboardPage, {
        connectors: [],
        jobs: [],
        listsLoading: next.listsLoading ?? false,
        schedulesLoading: next.schedulesLoading ?? false,
        schedules: next.schedules ?? [],
        schedulesLoadError: next.schedulesLoadError ?? "",
        onRetrySchedules: next.onRetrySchedules,
      } as never)));
    });
  };
  await render(opts);
  return {
    host,
    render,
    async unmount() {
      await act(async () => root.unmount());
      host.remove();
    },
  };
}

after(() => dom.window.close());

describe("Overview Schedules card", () => {
  it("says the list is loading instead of empty while the first read is in flight", async () => {
    const view = await mount({ schedulesLoading: true });
    try {
      const text = schedulesCard(view.host);
      assert.match(text, /Loading schedules/);
      assert.doesNotMatch(text, /No schedules yet/);
    } finally {
      await view.unmount();
    }
  });

  it("says there are no schedules only after the read has finished", async () => {
    const view = await mount({ schedulesLoading: false });
    try {
      const text = schedulesCard(view.host);
      assert.match(text, /No schedules yet/);
      assert.doesNotMatch(text, /Loading schedules/);
    } finally {
      await view.unmount();
    }
  });

  it("shows the schedules that have already arrived even while other lists load", async () => {
    const view = await mount({
      listsLoading: true,
      schedulesLoading: false,
      schedules: [{ id: "nightly", name: "Nightly orders", enabled: true }],
    });
    try {
      const text = schedulesCard(view.host);
      assert.match(text, /Nightly orders/);
      assert.doesNotMatch(text, /No schedules yet/);
      assert.doesNotMatch(text, /Loading schedules/);
    } finally {
      await view.unmount();
    }
  });

  it("does not call a rejected schedules read an empty list, and Retry recovers", async () => {
    schedulesShouldFail = true;
    scheduleReads = 0;
    function Host() {
      const [rows, setRows] = useState<Array<{ id: string; name: string; enabled: boolean }>>([]);
      const [loading, setLoading] = useState(true);
      const [error, setError] = useState("");
      const load = async () => {
        setLoading(true);
        setError("");
        try {
          const next = await fetchSchedules();
          setRows(next as Array<{ id: string; name: string; enabled: boolean }>);
          setError("");
        } catch (err) {
          setError(err instanceof Error && err.message ? err.message : "Couldn't load schedules");
        } finally {
          setLoading(false);
        }
      };
      useEffect(() => {
        void load();
      }, []);
      return createElement(DashboardPage, {
        connectors: [],
        jobs: [],
        schedules: rows,
        schedulesLoading: loading,
        schedulesLoadError: error,
        onRetrySchedules: () => void load(),
      } as never);
    }
    const host = document.createElement("div");
    document.body.appendChild(host);
    const root = createRoot(host);
    try {
      await act(async () => {
        root.render(createElement(ToastProvider, null, createElement(Host)));
        await new Promise((resolve) => setTimeout(resolve, 0));
      });
      const failed = schedulesCard(host);
      assert.match(failed, /Couldn't load schedules/);
      assert.doesNotMatch(failed, /No schedules yet/);
      const readsAfterFailure = scheduleReads;
      assert.ok(readsAfterFailure >= 1);
      schedulesShouldFail = false;
      const button = [...host.querySelectorAll("button")].find((node) => node.textContent === "Retry");
      assert.ok(button, "Retry button");
      await act(async () => {
        button!.click();
        await new Promise((resolve) => setTimeout(resolve, 0));
      });
      const recovered = schedulesCard(host);
      assert.match(recovered, /Nightly orders/);
      assert.doesNotMatch(recovered, /No schedules yet/);
      assert.doesNotMatch(recovered, /Couldn't load schedules/);
      assert.ok(scheduleReads > readsAfterFailure);
    } finally {
      schedulesShouldFail = false;
      await act(async () => root.unmount());
      host.remove();
    }
  });
});
