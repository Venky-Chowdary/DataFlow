/**
 * useResizableWidth with the Pilot rail's rules (the other right panel every
 * page can open), and the rail wiring in the app shell.
 */
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { after, afterEach, describe, it } from "node:test";
import { JSDOM } from "jsdom";

const dom = new JSDOM("<!doctype html><html><body></body></html>", { url: "http://localhost/" });
Object.assign(globalThis, {
  window: dom.window,
  document: dom.window.document,
  HTMLElement: dom.window.HTMLElement,
  Element: dom.window.Element,
  Node: dom.window.Node,
  IS_REACT_ACT_ENVIRONMENT: true,
});
Object.defineProperty(globalThis, "navigator", { value: dom.window.navigator, configurable: true });
dom.window.requestAnimationFrame = (callback) => {
  callback(0);
  return 0;
};
dom.window.cancelAnimationFrame = () => {};

const { act, createElement } = await import("react");
const { createRoot } = await import("react-dom/client");
const { useResizableWidth, forgetRememberedWidths, RESIZING_CLASS } = await import("./useResizableWidth.js");
const rail = await import("../../lib/pilotRailWidth.js");

class TestPointerEvent extends dom.window.MouseEvent {
  pointerId: number;
  constructor(type: string, init: MouseEventInit & { pointerId?: number } = {}) {
    super(type, { bubbles: true, cancelable: true, ...init });
    this.pointerId = init.pointerId ?? 1;
  }
}

function setViewport(width: number) {
  Object.defineProperty(dom.window, "innerWidth", { value: width, configurable: true, writable: true });
}

function Rail() {
  const r = useResizableWidth({
    edge: "left",
    defaultWidth: rail.PILOT_RAIL_DEFAULT_WIDTH_PX,
    minWidth: rail.PILOT_RAIL_MIN_WIDTH_PX,
    maxWidth: rail.pilotRailMaxWidth,
    minViewport: rail.PILOT_RAIL_RESIZE_MIN_VIEWPORT_PX,
    storageKey: rail.PILOT_RAIL_WIDTH_KEY,
  });
  return createElement("aside", { id: "rail", style: r.customised ? { width: `${r.width}px` } : undefined },
    r.enabled ? createElement("div", { "aria-label": "Resize Pilot panel", ...r.handleProps }) : null);
}

let root: ReturnType<typeof createRoot> | undefined;

async function mount() {
  const host = document.createElement("div");
  document.body.appendChild(host);
  root = createRoot(host);
  await act(async () => root!.render(createElement(Rail)));
}

const handle = () => document.querySelector<HTMLElement>('[role="separator"]');
const railEl = () => document.getElementById("rail")!;

async function pointer(type: string, clientX: number) {
  await act(async () => {
    handle()!.dispatchEvent(new TestPointerEvent(type, { clientX, button: 0 }));
  });
}

afterEach(async () => {
  await act(async () => root?.unmount());
  root = undefined;
  document.body.replaceChildren();
  dom.window.localStorage.clear();
  forgetRememberedWidths();
  document.documentElement.classList.remove(RESIZING_CLASS);
});

after(() => dom.window.close());

describe("Pilot rail width", () => {
  it("starts at 360px and resizes between 320px and half the screen", async () => {
    setViewport(1440);
    await mount();
    const h = handle()!;
    assert.equal(h.getAttribute("aria-valuenow"), "360");
    assert.equal(h.getAttribute("aria-valuemin"), "320");
    assert.equal(h.getAttribute("aria-valuemax"), "720");
    assert.equal(railEl().style.width, "", "untouched, the rail keeps its CSS width");
    await pointer("pointerdown", 1080);
    await pointer("pointermove", 980);
    assert.equal(railEl().style.width, "460px");
    await pointer("pointermove", 0);
    assert.equal(railEl().style.width, "720px");
    await pointer("pointerup", 0);
    assert.equal(dom.window.localStorage.getItem("df2.pilot-rail.width"), "720");
  });

  it("ignores a press that is not the primary button", async () => {
    setViewport(1440);
    await mount();
    await act(async () => {
      handle()!.dispatchEvent(new TestPointerEvent("pointerdown", { clientX: 1080, button: 2 }));
    });
    await pointer("pointermove", 900);
    assert.equal(railEl().style.width, "");
    assert.equal(document.documentElement.classList.contains(RESIZING_CLASS), false);
  });

  it("keeps the width reached when the browser cancels the drag", async () => {
    setViewport(1440);
    await mount();
    await pointer("pointerdown", 1080);
    await pointer("pointermove", 1040);
    await pointer("pointercancel", 0);
    assert.equal(railEl().style.width, "400px");
    assert.equal(dom.window.localStorage.getItem("df2.pilot-rail.width"), "400");
    assert.equal(document.documentElement.classList.contains(RESIZING_CLASS), false);
  });

  it("never leaves the page in col-resize when the rail closes mid-drag", async () => {
    setViewport(1440);
    await mount();
    await pointer("pointerdown", 1080);
    assert.ok(document.documentElement.classList.contains(RESIZING_CLASS));
    await act(async () => root!.unmount());
    root = undefined;
    assert.equal(document.documentElement.classList.contains(RESIZING_CLASS), false);
  });

  it("is not resizable below 1024px, where the shell hides the rail", async () => {
    setViewport(1000);
    dom.window.localStorage.setItem("df2.pilot-rail.width", "600");
    await mount();
    assert.equal(handle(), null);
    assert.equal(railEl().style.width, "");
  });

  it("is wired into the app shell's Pilot rail", () => {
    const here = path.dirname(fileURLToPath(import.meta.url));
    const app = readFileSync(path.resolve(here, "../../DataTransferApp.tsx"), "utf8");
    const rail = readFileSync(path.resolve(here, "../PilotRail.tsx"), "utf8");
    assert.match(app, /<PilotRail onNavigate=\{setScreen\}/, "the shell renders the resizable rail");
    assert.doesNotMatch(app, /<aside className="df2-copilot-rail"/, "no second, fixed-width rail");
    assert.match(rail, /useResizableWidth\(\{[\s\S]{0,400}storageKey: PILOT_RAIL_WIDTH_KEY/);
    assert.match(rail, /className="df2-resize-handle df2-copilot-rail-resize"[\s\S]{0,200}\{\.\.\.rail\.handleProps\}/);
  });
});
