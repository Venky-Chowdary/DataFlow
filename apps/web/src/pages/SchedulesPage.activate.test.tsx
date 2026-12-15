/**
 * DW-D475: Activate asks first, with the cadence and next run on the dialog.
 * Keep paused does not save. A successful save toasts the schedule name, and
 * a failed save toasts the error. The button stays busy until the reload ends.
 */
import assert from "node:assert/strict";
import { afterEach, describe, it } from "node:test";
import { JSDOM } from "jsdom";

const dom = new JSDOM("<!doctype html><html><body><div id='root'></div></body></html>", {
  url: "http://localhost/",
  pretendToBeVisual: true,
});

const g = globalThis as typeof globalThis & {
  window: Window;
  document: Document;
  HTMLElement: typeof HTMLElement;
  navigator: Navigator;
  IS_REACT_ACT_ENVIRONMENT?: boolean;
};
g.window = dom.window;
g.document = dom.window.document;
g.HTMLElement = dom.window.HTMLElement;
g.IS_REACT_ACT_ENVIRONMENT = true;
if (!dom.window.matchMedia) {
  dom.window.matchMedia = ((query: string) => ({
    matches: false,
    media: query,
    addEventListener: () => undefined,
    removeEventListener: () => undefined,
    addListener: () => undefined,
    removeListener: () => undefined,
    dispatchEvent: () => false,
  })) as unknown as typeof window.matchMedia;
}
dom.window.HTMLElement.prototype.scrollIntoView = () => undefined;
const raf = (cb: FrameRequestCallback) => setTimeout(() => cb(Date.now()), 0) as unknown as number;
const caf = (id: number) => clearTimeout(id);
dom.window.requestAnimationFrame = raf;
dom.window.cancelAnimationFrame = caf;
(globalThis as { requestAnimationFrame?: typeof raf }).requestAnimationFrame = raf;
(globalThis as { cancelAnimationFrame?: typeof caf }).cancelAnimationFrame = caf;

const paused = {
  id: "sched-1",
  name: "Nightly orders",
  enabled: false,
  interval: "daily",
  cron: "",
  cadence_label: "",
  timezone: "America/New_York",
  next_run_at: null,
  source_table: "orders",
  dest_table: "orders",
  sync_mode: "full_refresh",
  source_connector_id: "src",
  dest_connector_id: "dst",
  last_job_id: null,
  contract_id: null,
  run_count: 3,
};

type PatchGate = {
  calls: string[];
  previews: number;
  preview: "ok" | "fail" | "hold";
  mode: "ok" | "fail" | "hold";
  release: () => void;
  releasePreview: () => void;
  pending: Promise<void> | null;
};

const gate: PatchGate = {
  calls: [],
  previews: 0,
  preview: "ok",
  mode: "ok",
  release: () => undefined,
  releasePreview: () => undefined,
  pending: null,
};

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

function installFetch() {
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input);
    const method = (init?.method || "GET").toUpperCase();
    if (method === "POST" && url.includes("/schedules/preview")) {
      gate.previews += 1;
      if (gate.preview === "fail") return json({ detail: "preview unavailable" }, 500);
      if (gate.preview === "hold") {
        return new Promise((resolve, reject) => {
          const finish = () => resolve(json({ kind: "rolling", runs: ["2026-01-03T04:00:00Z"], every_minutes: 60 }));
          const fail = () => reject(new DOMException("Aborted", "AbortError"));
          if (init?.signal?.aborted) {
            fail();
            return;
          }
          init?.signal?.addEventListener("abort", fail, { once: true });
          gate.releasePreview = () => {
            init?.signal?.removeEventListener("abort", fail);
            finish();
          };
        });
      }
      return json({ kind: "rolling", runs: ["2026-01-03T04:00:00Z"], every_minutes: 1440 });
    }
    if (method === "PATCH" && url.includes("/schedules/sched-1")) {
      gate.calls.push(String(init?.body || ""));
      if (gate.mode === "fail") return json({ detail: "schedule store refused the write" }, 500);
      if (gate.mode === "hold") {
        gate.pending = new Promise((resolve) => {
          gate.release = resolve;
        });
        await gate.pending;
      }
      return json({ ...paused, enabled: true, next_run_at: "2026-01-03T04:00:00Z" });
    }
    if (url.includes("/schedules/intervals")) {
      return json({ intervals: ["hourly", "daily", "weekly"], sync_modes: [] });
    }
    if (url.includes("/schedules/sched-1")) return json(paused);
    if (url.includes("/schedules")) return json([paused]);
    return json({});
  }) as typeof fetch;
}

function buttonByName(name: string, root: ParentNode = document): HTMLButtonElement {
  const found = [...root.querySelectorAll("button")].find((node) => {
    const text = (node.textContent || "").replace(/\s+/g, " ").trim();
    return text === name || node.getAttribute("aria-label") === name;
  });
  if (!found) throw new Error(`missing button ${name}; have ${[...root.querySelectorAll("button")].map((node) => node.getAttribute("aria-label") || (node.textContent || "").trim()).join(" | ")}`);
  return found as HTMLButtonElement;
}

async function settle(act: (cb: () => Promise<void>) => Promise<void>) {
  await act(async () => {
    await new Promise((resolve) => setTimeout(resolve, 0));
  });
}

describe("SchedulesPage activate", () => {
  let unmount: () => void = () => undefined;

  afterEach(async () => {
    gate.release();
    gate.releasePreview();
    gate.calls = [];
    gate.previews = 0;
    gate.preview = "ok";
    gate.mode = "ok";
    gate.pending = null;
    try {
      const { toast } = await import("sonner");
      toast.dismiss();
    } catch {
      /* a toast store that cannot dismiss still unmounts below */
    }
    unmount();
    document.body.innerHTML = "<div id='root'></div>";
  });

  async function renderPage() {
    installFetch();
    const React = await import("react");
    const { createRoot } = await import("react-dom/client");
    const { act } = await import("react");
    const { ConfirmProvider } = await import("../components/ui/ConfirmDialog");
    const { ToastProvider } = await import("../components/Toast");
    const { SchedulesPage } = await import("./SchedulesPage");
    const root = createRoot(document.getElementById("root")!);
    unmount = () => root.unmount();
    await act(async () => {
      root.render(
        React.createElement(ToastProvider, null,
          React.createElement(ConfirmProvider, null,
            React.createElement(SchedulesPage, { connectors: [] }),
          ),
        ),
      );
    });
    await settle(act);
    return { act };
  }

  it("opens the confirm, with cadence and next run, before any save", async () => {
    const { act } = await renderPage();
    assert.equal(document.body.textContent?.includes("Nightly orders"), true);
    await act(async () => {
      buttonByName("Open Nightly orders details").click();
    });
    await act(async () => {
      buttonByName("Activate").click();
    });
    await settle(act);
    const dialog = document.querySelector(".df2-confirm-dialog");
    assert.ok(dialog, "confirm dialog opened");
    const text = dialog.textContent || "";
    assert.match(text, /Cadence/);
    assert.match(text, /Daily/);
    assert.match(text, /Next run/);
    assert.match(text, /11:00/);
    assert.match(text, /EST/);
    assert.equal(gate.previews, 1);
    assert.equal(gate.calls.length, 0);
  });

  it("does not save when the operator keeps the schedule paused", async () => {
    const { act } = await renderPage();
    await act(async () => {
      buttonByName("Open Nightly orders details").click();
    });
    await act(async () => {
      buttonByName("Activate").click();
    });
    await settle(act);
    await act(async () => {
      buttonByName("Keep paused").click();
    });
    await settle(act);
    assert.equal(gate.calls.length, 0);
    assert.equal(document.querySelector(".df2-confirm-dialog"), null);
  });

  it("toasts success after the save and disables the button while the write is in flight", async () => {
    gate.mode = "hold";
    const { act } = await renderPage();
    await act(async () => {
      buttonByName("Open Nightly orders details").click();
    });
    await act(async () => {
      buttonByName("Activate").click();
    });
    await settle(act);
    const dialog = document.querySelector(".df2-confirm-dialog") as HTMLElement;
    assert.ok(dialog, "confirm dialog opened");
    await act(async () => {
      buttonByName("Activate", dialog).click();
    });
    const busy = buttonByName("Activating…");
    assert.equal(busy.disabled, true);
    assert.equal(busy.getAttribute("aria-busy"), "true");
    assert.equal(gate.calls.length, 1);
    assert.match(gate.calls[0] || "", /"enabled":true/);
    gate.release();
    await settle(act);
    await settle(act);
    assert.match(document.body.textContent || "", /Schedule activated/);
    assert.match(document.body.textContent || "", /Nightly orders/);
  });

  it("toasts the error and does not claim the schedule activated", async () => {
    gate.mode = "fail";
    const { act } = await renderPage();
    await act(async () => {
      buttonByName("Open Nightly orders details").click();
    });
    await act(async () => {
      buttonByName("Activate").click();
    });
    await settle(act);
    const dialog = document.querySelector(".df2-confirm-dialog") as HTMLElement;
    assert.ok(dialog, "confirm dialog opened");
    await act(async () => {
      buttonByName("Activate", dialog).click();
    });
    await settle(act);
    const errorToast = document.querySelector(".dt-toast--error");
    assert.match(errorToast?.textContent || "", /Update failed/);
    assert.match(errorToast?.textContent || "", /schedule store refused the write/);
    assert.equal(document.querySelector(".dt-toast--success"), null);
    const again = buttonByName("Activate");
    assert.equal(again.disabled, false);
    assert.notEqual(again.getAttribute("aria-busy"), "true");
  });

  it("says the next run is computed when the preview fails, and does not save", async () => {
    gate.preview = "fail";
    const { act } = await renderPage();
    await act(async () => {
      buttonByName("Open Nightly orders details").click();
    });
    await act(async () => {
      buttonByName("Activate").click();
    });
    await settle(act);
    const dialog = document.querySelector(".df2-confirm-dialog");
    assert.ok(dialog, "confirm dialog opened");
    assert.match(dialog.textContent || "", /computed on activation/);
    assert.equal(gate.calls.length, 0);
  });

  it("opens one dialog and sends one preview when Activate is clicked again", async () => {
    gate.preview = "hold";
    const { act } = await renderPage();
    await act(async () => {
      buttonByName("Open Nightly orders details").click();
    });
    await act(async () => {
      const button = buttonByName("Activate");
      button.click();
      button.click();
    });
    await settle(act);
    assert.equal(document.querySelectorAll(".df2-confirm-dialog").length, 1);
    assert.match(document.querySelector(".df2-confirm-dialog")?.textContent || "", /Calculating…/);
    assert.match(document.querySelector(".df2-confirm-dialog")?.textContent || "", /Nightly orders/);
    assert.equal(gate.previews, 1);
    assert.equal(gate.calls.length, 0);
  });

  it("cancels while the preview is still pending and ignores a late answer", async () => {
    gate.preview = "hold";
    const { act } = await renderPage();
    await act(async () => {
      buttonByName("Open Nightly orders details").click();
    });
    await act(async () => {
      buttonByName("Activate").click();
    });
    await settle(act);
    assert.match(document.querySelector(".df2-confirm-dialog")?.textContent || "", /Calculating…/);
    await act(async () => {
      buttonByName("Keep paused").click();
    });
    await settle(act);
    assert.equal(document.querySelector(".df2-confirm-dialog"), null);
    assert.equal(gate.calls.length, 0);
    const again = buttonByName("Activate");
    assert.equal(again.disabled, false);
    gate.releasePreview();
    await settle(act);
    await settle(act);
    assert.equal(document.querySelector(".df2-confirm-dialog"), null);
    assert.equal(document.body.textContent?.includes("11:00"), false);
    assert.equal(gate.calls.length, 0);
  });

  it("fills computed on activation when the drawer closes during the preview", async () => {
    gate.preview = "hold";
    const { act } = await renderPage();
    await act(async () => {
      buttonByName("Open Nightly orders details").click();
    });
    await act(async () => {
      buttonByName("Activate").click();
    });
    await settle(act);
    const dialog = document.querySelector(".df2-confirm-dialog");
    assert.ok(dialog, "confirm stays open");
    assert.match(dialog?.textContent || "", /Calculating…/);
    const nextRun = [...(dialog?.querySelectorAll("dd") || [])].find((node) => node.previousElementSibling?.textContent === "Next run");
    assert.equal(nextRun?.getAttribute("aria-live"), "polite");
    await act(async () => {
      (document.querySelector(".df2-drawer-close") as HTMLButtonElement).click();
    });
    await settle(act);
    await settle(act);
    const still = document.querySelector(".df2-confirm-dialog");
    assert.ok(still, "the confirm stays up after the drawer closes");
    assert.match(still?.textContent || "", /computed on activation/);
    assert.equal(still?.textContent?.includes("Calculating"), false);
    assert.equal(gate.calls.length, 0);
  });
});
