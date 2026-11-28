/**
 * The Pilot rail header carries the same Expand panel / Restore panel width
 * toggle as the Drawer, from 1024px up, driven by the rail's resize hook.
 */
import assert from "node:assert/strict";
import { after, afterEach, describe, it } from "node:test";
import { JSDOM } from "jsdom";

const dom = new JSDOM("<!doctype html><html><body></body></html>", { url: "http://localhost/" });
Object.assign(globalThis, {
  window: dom.window,
  document: dom.window.document,
  HTMLElement: dom.window.HTMLElement,
  Element: dom.window.Element,
  Node: dom.window.Node,
  localStorage: dom.window.localStorage,
  sessionStorage: dom.window.sessionStorage,
  IS_REACT_ACT_ENVIRONMENT: true,
});
Object.defineProperty(globalThis, "navigator", { value: dom.window.navigator, configurable: true });
dom.window.requestAnimationFrame = (callback) => {
  callback(0);
  return 0;
};
dom.window.cancelAnimationFrame = () => {};
// jsdom has no scrollIntoView; Pilot scrolls its message list on mount.
dom.window.HTMLElement.prototype.scrollIntoView = function () {};
// Pilot asks the API for suggested prompts on mount: answer with none.
const realFetch = globalThis.fetch;
globalThis.fetch = (async () => new Response(JSON.stringify({ prompts: [] }), {
  status: 200,
  headers: { "content-type": "application/json" },
})) as typeof fetch;

const { act, createElement } = await import("react");
const { createRoot } = await import("react-dom/client");
const { PilotRail } = await import("./PilotRail.js");
const copilotModule = await import("./AICopilot.js");
const { forgetRememberedWidths } = await import("./ui/useResizableWidth.js");

let root: ReturnType<typeof createRoot> | undefined;

function setViewport(width: number) {
  Object.defineProperty(dom.window, "innerWidth", { value: width, configurable: true, writable: true });
}

async function mount() {
  const host = document.createElement("div");
  document.body.appendChild(host);
  root = createRoot(host);
  await act(async () => root!.render(createElement(PilotRail, { onNavigate: () => {}, onClose: () => {} })));
}

async function unmount() {
  await act(async () => root?.unmount());
  root = undefined;
  document.body.replaceChildren();
}

const rail = () => document.querySelector<HTMLElement>("aside.df2-copilot-rail")!;
const toggle = () => rail().querySelector<HTMLButtonElement>(".df2-copilot-head button.df2-copilot-width-toggle");
const stored = () => dom.window.localStorage.getItem("df2.pilot-rail.width");

async function click(el: Element) {
  await act(async () => {
    el.dispatchEvent(new dom.window.MouseEvent("click", { bubbles: true, cancelable: true }));
  });
}

afterEach(async () => {
  await unmount();
  dom.window.localStorage.clear();
  forgetRememberedWidths();
});

after(() => {
  globalThis.fetch = realFetch;
  dom.window.close();
});

describe("Pilot rail width toggle", () => {
  it("sits beside Close and expands the rail to its maximum", async () => {
    setViewport(1440);
    await mount();
    const t = toggle();
    assert.ok(t, "the Pilot header has a width toggle");
    assert.equal(t.nextElementSibling?.getAttribute("aria-label"), "Close", "right next to Close");
    assert.equal(t.getAttribute("aria-label"), "Expand panel", "the Drawer's label");
    assert.ok(t.querySelector("svg"), "drawn with the icon set");
    assert.equal(rail().style.width, "", "an untouched rail keeps its 360px CSS width");
    await click(t);
    assert.equal(rail().style.width, "720px", "expand goes to the rail's max (half of 1440, cap 720)");
    assert.equal(stored(), "720");
    assert.equal(toggle()!.getAttribute("aria-label"), "Restore panel width");
  });

  it("restores the 360px default and clears the remembered width", async () => {
    setViewport(1440);
    dom.window.localStorage.setItem("df2.pilot-rail.width", "720");
    await mount();
    assert.equal(rail().style.width, "720px", "opens at the remembered, expanded width");
    const t = toggle()!;
    assert.equal(t.getAttribute("aria-label"), "Restore panel width");
    await click(t);
    assert.equal(rail().style.width, "", "back to the CSS default");
    assert.equal(rail().querySelector('[role="separator"]')!.getAttribute("aria-valuenow"), "360");
    assert.equal(stored(), null, "restore clears df2.pilot-rail.width");
    assert.equal(toggle()!.getAttribute("aria-label"), "Expand panel");
  });

  it("shows from 1024px up and hides below, like the handle", async () => {
    setViewport(1024);
    await mount();
    assert.ok(toggle(), "shown at 1024px");
    assert.ok(rail().querySelector('[role="separator"]'), "with the handle");
    await unmount();
    setViewport(1023);
    await mount();
    assert.ok(!toggle(), "no toggle below 1024px");
    assert.ok(!rail().querySelector('[role="separator"]'), "and no handle");
    assert.ok(rail().querySelector('.df2-copilot-head button[aria-label="Close"]'), "Close stays");
  });
});


describe("Pilot rail — review round", () => {
  it("does not re-render the Pilot on every drag frame", async () => {
    setViewport(1440);
    const memoised = copilotModule.AICopilot as unknown as { $$typeof?: symbol; type?: (props: unknown) => unknown };
    assert.equal(memoised.$$typeof, Symbol.for("react.memo"), "AICopilot is memoised");
    const inner = memoised.type!;
    let renders = 0;
    memoised.type = (props: unknown) => {
      renders += 1;
      return inner(props);
    };
    try {
      await mount();
      const h = rail().querySelector<HTMLElement>('[role="separator"]')!;
      const before = renders;
      assert.ok(before > 0, "the render counter sees the Pilot");
      for (const [type, x] of [["pointerdown", 1080], ["pointermove", 1060], ["pointermove", 1000], ["pointermove", 950], ["pointerup", 950]] as const) {
        await act(async () => {
          h.dispatchEvent(new dom.window.MouseEvent(type, { bubbles: true, cancelable: true, clientX: x, button: 0 }));
        });
      }
      assert.equal(rail().style.width, "490px", "the drag did resize the rail");
      assert.equal(renders, before, "the header and message list were not re-rendered by the drag");
    } finally {
      memoised.type = inner;
    }
  });

  it("puts the handle after the Pilot in the DOM, so Tab reaches it last", async () => {
    setViewport(1440);
    await mount();
    const h = rail().querySelector('[role="separator"]')!;
    const pilot = rail().querySelector(".df2-copilot")!;
    assert.ok(pilot.compareDocumentPosition(h) & dom.window.Node.DOCUMENT_POSITION_FOLLOWING);
  });
});
