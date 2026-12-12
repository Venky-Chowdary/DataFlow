import assert from "node:assert/strict";
import { afterEach, describe, it } from "node:test";
import { createRequire } from "node:module";
import type { Root } from "react-dom/client";

const { JSDOM } = createRequire(import.meta.url)("jsdom") as typeof import("jsdom");
const dom = new JSDOM("<!doctype html><html><body></body></html>", {
  url: "http://localhost/",
  pretendToBeVisual: true,
});
Object.assign(globalThis, {
  window: dom.window,
  document: dom.window.document,
  HTMLElement: dom.window.HTMLElement,
  Event: dom.window.Event,
  IS_REACT_ACT_ENVIRONMENT: true,
});
Object.defineProperty(globalThis, "navigator", { value: dom.window.navigator, configurable: true });

let root: Root | undefined;
let mediaChange: (() => void) | undefined;
let intersectionChange: ((entries: { isIntersecting: boolean }[]) => void) | undefined;
let reduced = false;
let visible = true;
let frames = new Map<number, FrameRequestCallback>();
let nextFrame = 0;
let draws = 0;
let deleted = 0;
let disconnected = 0;
let webgl = true;
let observersAvailable = true;
let mediaAvailable = true;

const gl = new Proxy<Record<string, unknown>>({}, {
  get(_target, key: string) {
    if (key === "getShaderParameter" || key === "getProgramParameter") return () => true;
    if (key === "getAttribLocation") return () => 1;
    if (key.startsWith("create") || key === "getUniformLocation") return () => ({});
    if (key === "drawArrays") return () => { draws++; };
    if (key === "deleteBuffer" || key === "deleteProgram") return () => { deleted++; };
    if (key === key.toUpperCase()) return key;
    return () => undefined;
  },
});

async function mount() {
  const { act, createElement } = await import("react");
  const { createRoot } = await import("react-dom/client");
  const { MigrationJourney } = await import("./MigrationJourney");
  dom.window.matchMedia = () => ({
    get matches() { return reduced; },
    media: "(prefers-reduced-motion: reduce)",
    addEventListener: (_type: string, callback: () => void) => { mediaChange = callback; },
    removeEventListener: () => { mediaChange = undefined; },
  } as unknown as MediaQueryList);
  if (!mediaAvailable) Reflect.deleteProperty(dom.window, "matchMedia");
  dom.window.HTMLCanvasElement.prototype.getContext = (() => webgl ? gl : null) as typeof HTMLCanvasElement.prototype.getContext;
  Object.assign(globalThis, {
    requestAnimationFrame: (cb: FrameRequestCallback) => { frames.set(++nextFrame, cb); return nextFrame; },
    cancelAnimationFrame: (id: number) => { frames.delete(id); },
    IntersectionObserver: class {
      constructor(callback: typeof intersectionChange) { intersectionChange = callback; }
      observe() { intersectionChange?.([{ isIntersecting: visible }]); }
      disconnect() { disconnected++; }
    },
    ResizeObserver: class {
      observe() {}
      disconnect() { disconnected++; }
    },
  });
  if (!observersAvailable) Reflect.deleteProperty(globalThis, "ResizeObserver");
  const host = document.createElement("div");
  document.body.appendChild(host);
  root = createRoot(host);
  await act(async () => root!.render(createElement(MigrationJourney)));
  return host;
}

afterEach(async () => {
  const { act } = await import("react");
  if (root) await act(async () => root!.unmount());
  root = undefined;
  document.body.replaceChildren();
  reduced = false;
  visible = true;
  webgl = true;
  observersAvailable = true;
  mediaAvailable = true;
  frames = new Map();
  nextFrame = 0;
  draws = 0;
  deleted = 0;
  disconnected = 0;
  intersectionChange = undefined;
  Reflect.deleteProperty(document, "hidden");
});

describe("migration journey", () => {
  it("pauses for user preference, offscreen, and context loss; disposes on unmount", async () => {
    const { act } = await import("react");
    const host = await mount();
    assert.ok(host.querySelector("canvas.is-ready"));
    assert.equal(frames.size, 1);
    const button = host.querySelector("button")!;
    await act(async () => button.click());
    assert.equal(button.textContent, "Play animation");
    assert.equal(frames.size, 0);
    await act(async () => button.click());
    assert.equal(frames.size, 1);
    intersectionChange?.([{ isIntersecting: false }]);
    assert.equal(frames.size, 0);
    intersectionChange?.([{ isIntersecting: true }]);
    assert.equal(frames.size, 1);
    Object.defineProperty(document, "hidden", { value: true, configurable: true });
    document.dispatchEvent(new dom.window.Event("visibilitychange"));
    assert.equal(frames.size, 0);
    Object.defineProperty(document, "hidden", { value: false, configurable: true });
    document.dispatchEvent(new dom.window.Event("visibilitychange"));
    assert.equal(frames.size, 1);
    reduced = true;
    await act(async () => mediaChange?.());
    assert.equal(frames.size, 0);
    assert.equal(host.querySelector("button"), null);
    assert.ok(draws > 0);
    const originalWarn = console.warn;
    try {
      console.warn = () => undefined;
      await act(async () => host.querySelector("canvas")!.dispatchEvent(new dom.window.Event("webglcontextlost")));
    } finally {
      console.warn = originalWarn;
    }
    assert.equal(host.querySelector("canvas.is-ready"), null);
    assert.ok(host.querySelector("svg"));
    await act(async () => root!.unmount());
    root = undefined;
    assert.equal(deleted, 2);
    assert.equal(disconnected, 2);
    assert.equal(mediaChange, undefined);
  });

  it("keeps the text and static illustration when WebGL is unavailable", async () => {
    webgl = false;
    const originalWarn = console.warn;
    try {
      console.warn = () => undefined;
      const host = await mount();
      assert.match(host.textContent || "", /From first connection to confidence/);
      assert.equal(host.querySelector("canvas.is-ready"), null);
      assert.ok(host.querySelector("svg"));
      assert.equal(host.querySelector("button"), null);
      assert.equal(frames.size, 0);
    } finally {
      console.warn = originalWarn;
    }
  });

  it("uses the static illustration when required observers are unavailable", async () => {
    observersAvailable = false;
    const originalWarn = console.warn;
    try {
      console.warn = () => undefined;
      const host = await mount();
      assert.equal(host.querySelector("canvas.is-ready"), null);
      assert.ok(host.querySelector("svg"));
      assert.equal(host.querySelector("button"), null);
      assert.equal(frames.size, 0);
    } finally {
      console.warn = originalWarn;
    }
  });

  it("defaults to a still visualization when motion preference cannot be detected", async () => {
    mediaAvailable = false;
    const originalWarn = console.warn;
    try {
      console.warn = () => undefined;
      const host = await mount();
      assert.match(host.textContent || "", /From first connection to confidence/);
      assert.equal(host.querySelector("button"), null);
      assert.equal(frames.size, 0);
    } finally {
      console.warn = originalWarn;
    }
  });
});
