/**
 * DW-D483: the Overview Schedules card must not say "No schedules yet"
 * while the workspace lists are still loading.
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

globalThis.fetch = (async (input: RequestInfo | URL) => {
  const url = String(input);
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

const { act, createElement } = await import("react");
const { createRoot } = await import("react-dom/client");
const { ToastProvider } = await import("../components/Toast.js");
const { DashboardPage } = await import("./DashboardPage.js");

function schedulesCard(host: HTMLElement): string {
  const card = [...host.querySelectorAll("article")].find((node) =>
    node.querySelector("h2")?.textContent === "Schedules",
  );
  return card?.textContent || "";
}

async function mount(listsLoading: boolean, schedules: Array<{ id: string; name: string; enabled: boolean }> = []) {
  const host = document.createElement("div");
  document.body.appendChild(host);
  const root = createRoot(host);
  await act(async () => {
    root.render(createElement(ToastProvider, null, createElement(DashboardPage, {
      connectors: [],
      jobs: [],
      listsLoading,
      schedules,
    } as never)));
  });
  return {
    host,
    async unmount() {
      await act(async () => root.unmount());
      host.remove();
    },
  };
}

after(() => dom.window.close());

describe("Overview Schedules card", () => {
  it("says the list is loading instead of empty while the first read is in flight", async () => {
    const view = await mount(true);
    try {
      const text = schedulesCard(view.host);
      assert.match(text, /Loading schedules/);
      assert.doesNotMatch(text, /No schedules yet/);
    } finally {
      await view.unmount();
    }
  });

  it("says there are no schedules only after the read has finished", async () => {
    const view = await mount(false);
    try {
      const text = schedulesCard(view.host);
      assert.match(text, /No schedules yet/);
      assert.doesNotMatch(text, /Loading schedules/);
    } finally {
      await view.unmount();
    }
  });

  it("shows the schedules that have already arrived even while other lists load", async () => {
    const view = await mount(true, [{ id: "nightly", name: "Nightly orders", enabled: true }]);
    try {
      const text = schedulesCard(view.host);
      assert.match(text, /Nightly orders/);
      assert.doesNotMatch(text, /No schedules yet/);
      assert.doesNotMatch(text, /Loading schedules/);
    } finally {
      await view.unmount();
    }
  });
});
