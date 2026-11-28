/**
 * Drawer: Escape closes only the topmost modal, a parent re-render never
 * pulls focus back to the panel, and a drawer can mount in a given container.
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
  IS_REACT_ACT_ENVIRONMENT: true,
});
Object.defineProperty(globalThis, "navigator", { value: dom.window.navigator, configurable: true });
dom.window.requestAnimationFrame = (callback) => {
  callback(0);
  return 0;
};
dom.window.cancelAnimationFrame = () => {};

const { act, createElement, Fragment } = await import("react");
const { createRoot } = await import("react-dom/client");
const { Drawer } = await import("./Drawer.js");
const { forgetRememberedWidths } = await import("./useResizableWidth.js");

let root: ReturnType<typeof createRoot> | undefined;

async function render(node: ReturnType<typeof createElement>) {
  if (!root) {
    const host = document.createElement("div");
    document.body.appendChild(host);
    root = createRoot(host);
  }
  await act(async () => root!.render(node));
}

async function escape() {
  await act(async () => {
    document.dispatchEvent(new dom.window.KeyboardEvent("keydown", { key: "Escape", bubbles: true, cancelable: true }));
  });
}

afterEach(async () => {
  await act(async () => root?.unmount());
  root = undefined;
  document.body.replaceChildren();
});

after(() => dom.window.close());

describe("Drawer", () => {
  it("closes only the topmost drawer on Escape", async () => {
    const closed: string[] = [];
    await render(createElement(Fragment, null,
      createElement(Drawer, { open: true, onClose: () => closed.push("detail"), ariaLabel: "Detail" }, "detail"),
      createElement(Drawer, { open: true, onClose: () => closed.push("evidence"), ariaLabel: "Evidence" }, "evidence"),
    ));
    await escape();
    assert.deepEqual(closed, ["evidence"], "the drawer underneath stays open");
  });

  it("closes the most recently opened overlay first, whatever the DOM order", async () => {
    // The Jobs detail drawer mounts inside the app shell, which sits before
    // <body>-portaled drawers in the DOM; open order, not DOM order, decides.
    const shell = document.createElement("div");
    shell.className = "df2-app";
    document.body.prepend(shell);
    const closed: string[] = [];
    const view = (withShell: boolean) => createElement(Fragment, null,
      createElement(Drawer, { open: true, onClose: () => closed.push("journals"), ariaLabel: "Journals" }, "j"),
      withShell
        ? createElement(Drawer, { open: true, onClose: () => closed.push("detail"), ariaLabel: "Detail", container: shell }, "d")
        : null,
    );
    await render(view(false));
    await render(view(true));
    await escape();
    assert.deepEqual(closed, ["detail"], "the in-shell drawer opened last, so it closes first");
  });

  it("keeps focus where the operator put it when the parent re-renders", async () => {
    const view = (tick: number) => createElement(Drawer, { open: true, onClose: () => tick, ariaLabel: "Detail" },
      createElement("button", { type: "button", id: "inside" }, `tick ${tick}`));
    await render(view(1));
    const inside = document.getElementById("inside") as HTMLButtonElement;
    inside.focus();
    await render(view(2));
    assert.equal(document.activeElement, inside, "a new onClose identity must not refocus the panel");
  });

  it("mounts in the given container", async () => {
    const shell = document.createElement("div");
    shell.className = "df2-app";
    document.body.appendChild(shell);
    await render(createElement(Drawer, { open: true, onClose: () => {}, ariaLabel: "Detail", container: shell }, "x"));
    assert.ok(shell.querySelector('[role="dialog"][aria-label="Detail"]'));
  });
});


/* ── Resizable width: drag, keyboard, reset, expand, persistence ── */

// jsdom has no PointerEvent and no pointer capture; React reads pointerId,
// button and clientX off the native event, so a MouseEvent subclass does.
class TestPointerEvent extends dom.window.MouseEvent {
  pointerId: number;
  pointerType: string;
  constructor(type: string, init: MouseEventInit & { pointerId?: number; pointerType?: string } = {}) {
    super(type, { bubbles: true, cancelable: true, ...init });
    this.pointerId = init.pointerId ?? 1;
    this.pointerType = init.pointerType ?? "mouse";
  }
}
const captured: number[] = [];
const elementProto = dom.window.Element.prototype as unknown as {
  setPointerCapture?: (id: number) => void;
  releasePointerCapture?: (id: number) => void;
  hasPointerCapture?: (id: number) => boolean;
};
elementProto.setPointerCapture = function (id: number) { captured.push(id); };
elementProto.releasePointerCapture = function () {};
elementProto.hasPointerCapture = function () { return true; };

function setViewport(width: number) {
  Object.defineProperty(dom.window, "innerWidth", { value: width, configurable: true, writable: true });
}

function handle() {
  return document.querySelector<HTMLElement>('[role="separator"][aria-label="Resize panel"]');
}

function panel() {
  return document.querySelector<HTMLElement>('[role="dialog"]')!;
}

function overlay() {
  return document.querySelector<HTMLElement>(".df2-drawer-overlay")!;
}

async function pointer(target: Element, type: string, clientX: number, pointerType = "mouse") {
  await act(async () => {
    target.dispatchEvent(new TestPointerEvent(type, { clientX, button: 0, pointerType }));
  });
}

async function drag(from: number, to: number, pointerType = "mouse") {
  const h = handle()!;
  await pointer(h, "pointerdown", from, pointerType);
  await pointer(h, "pointermove", to, pointerType);
  await pointer(h, "pointerup", to, pointerType);
}

async function key(target: Element, k: string, shiftKey = false) {
  await act(async () => {
    target.dispatchEvent(new dom.window.KeyboardEvent("keydown", { key: k, shiftKey, bubbles: true, cancelable: true }));
  });
}

async function click(target: Element) {
  await act(async () => {
    target.dispatchEvent(new dom.window.MouseEvent("click", { bubbles: true, cancelable: true }));
  });
}

function stored(size = "lg") {
  return dom.window.localStorage.getItem(`df2.drawer.width.${size}`);
}

const drawer = (props: Record<string, unknown> = {}) =>
  createElement(Drawer, { open: true, onClose: () => {}, ariaLabel: "Detail", title: "Orders", ...props },
    createElement("p", { id: "body-text" }, "body"));

describe("Drawer resize", () => {
  afterEach(() => {
    dom.window.localStorage.clear();
    forgetRememberedWidths();
    setViewport(1440);
    captured.length = 0;
  });

  it("puts a focusable vertical separator on the inner edge of a wide screen", async () => {
    setViewport(1440);
    await render(drawer());
    const h = handle();
    assert.ok(h, "a resize handle is rendered");
    assert.equal(h.getAttribute("aria-orientation"), "vertical");
    assert.equal(h.getAttribute("aria-valuenow"), "720", "the default stays DRAWER_PANEL_WIDTH_PX");
    assert.equal(h.getAttribute("aria-valuemin"), "400");
    assert.equal(h.getAttribute("aria-valuemax"), String(1440 - 48));
    assert.equal(h.tabIndex, 0);
    assert.equal(h.dataset.edge, "left", "a right drawer resizes from its left edge");
    assert.equal(panel().style.width, "min(720px, 96vw)", "an untouched drawer keeps today's CSS width");
  });

  it("drags the left edge live, clamps to the min and max, captures the pointer and remembers the width", async () => {
    setViewport(1440);
    await render(drawer());
    const h = handle()!;
    await pointer(h, "pointerdown", 720);
    assert.deepEqual(captured, [1], "the handle captures the pointer");
    assert.ok(document.documentElement.classList.contains("df2-resizing-x"), "text selection is off during a drag");
    await pointer(h, "pointermove", 620);
    assert.equal(panel().style.width, "820px", "dragging left widens a right drawer while the pointer moves");
    await pointer(h, "pointermove", -5000);
    assert.equal(panel().style.width, `${1440 - 48}px`, "never wider than the viewport minus the gutter");
    await pointer(h, "pointermove", 5000);
    assert.equal(panel().style.width, "400px", "never narrower than the minimum");
    await pointer(h, "pointerup", 5000);
    assert.equal(document.documentElement.classList.contains("df2-resizing-x"), false);
    assert.equal(stored(), "400");
    assert.equal(handle()!.getAttribute("aria-valuenow"), "400");
  });

  it("caps the widest drawer at 1600px on a very wide screen", async () => {
    setViewport(2560);
    await render(drawer());
    assert.equal(handle()!.getAttribute("aria-valuemax"), "1600");
  });

  it("drags the right edge of a left drawer, with touch as well as a mouse", async () => {
    setViewport(1440);
    await render(drawer({ side: "left" }));
    assert.equal(handle()!.dataset.edge, "right");
    await drag(720, 800, "touch");
    assert.equal(panel().style.width, "800px", "dragging right widens a left drawer");
  });

  it("does not close when a drag is released over the overlay", async () => {
    setViewport(1440);
    let closed = 0;
    await render(drawer({ onClose: () => { closed += 1; } }));
    const h = handle()!;
    await pointer(h, "pointerdown", 720);
    await pointer(h, "pointermove", 200);
    await pointer(h, "pointerup", 200);
    // The browser sends the click to the nearest common ancestor: the overlay.
    await click(overlay());
    assert.equal(closed, 0, "ending a resize must never close the drawer");
    assert.ok(panel(), "the drawer is still open");
  });

  it("does not close when a press inside the panel is released over the overlay", async () => {
    let closed = 0;
    await render(drawer({ onClose: () => { closed += 1; } }));
    await pointer(document.getElementById("body-text")!, "pointerdown", 900);
    await click(overlay());
    assert.equal(closed, 0, "a text selection dragged out of the panel keeps it open");
  });

  it("still closes on a press and release on the overlay itself", async () => {
    let closed = 0;
    await render(drawer({ onClose: () => { closed += 1; } }));
    await drag(720, 600);
    await pointer(overlay(), "pointerdown", 4);
    await click(overlay());
    assert.equal(closed, 1, "a resize earlier must not swallow a later outside click");
  });

  it("restores the default width on double-click and forgets the remembered width", async () => {
    setViewport(1440);
    await render(drawer());
    await drag(720, 520);
    assert.equal(stored(), "920");
    await act(async () => {
      handle()!.dispatchEvent(new dom.window.MouseEvent("dblclick", { bubbles: true, cancelable: true }));
    });
    assert.equal(panel().style.width, "min(720px, 96vw)");
    assert.equal(handle()!.getAttribute("aria-valuenow"), "720");
    assert.equal(stored(), null, "reset clears the remembered width");
  });

  it("expands to the maximum and restores from the header toggle next to Close", async () => {
    setViewport(1440);
    await render(drawer());
    const actions = document.querySelector(".df2-drawer-header-actions")!;
    const toggle = actions.querySelector<HTMLButtonElement>("button.df2-drawer-width-toggle")!;
    assert.ok(toggle, "a width toggle sits in the header");
    assert.equal(toggle.nextElementSibling?.getAttribute("aria-label"), "Close", "right next to Close");
    assert.equal(toggle.getAttribute("aria-label"), "Expand panel");
    assert.ok(toggle.querySelector("svg"), "drawn with the icon set");
    await click(toggle);
    assert.equal(panel().style.width, `${1440 - 48}px`);
    assert.equal(stored(), String(1440 - 48));
    assert.equal(toggle.getAttribute("aria-label"), "Restore panel width");
    await click(toggle);
    assert.equal(panel().style.width, "min(720px, 96vw)");
    assert.equal(toggle.getAttribute("aria-label"), "Expand panel");
    assert.equal(stored(), null);
  });

  it("resizes from the keyboard without breaking Escape", async () => {
    setViewport(1440);
    let closed = 0;
    await render(drawer({ onClose: () => { closed += 1; } }));
    const h = handle()!;
    h.focus();
    await key(h, "ArrowLeft");
    assert.equal(h.getAttribute("aria-valuenow"), "736", "Left widens a right drawer by a step");
    await key(h, "ArrowLeft", true);
    assert.equal(h.getAttribute("aria-valuenow"), "800", "Shift takes a bigger step");
    await key(h, "ArrowRight");
    assert.equal(h.getAttribute("aria-valuenow"), "784");
    await key(h, "Home");
    assert.equal(h.getAttribute("aria-valuenow"), "400");
    await key(h, "End");
    assert.equal(h.getAttribute("aria-valuenow"), String(1440 - 48));
    await key(h, "Enter");
    assert.equal(h.getAttribute("aria-valuenow"), "720", "Enter restores the default");
    assert.equal(stored(), null);
    await key(h, "End");
    await key(h, "0");
    assert.equal(h.getAttribute("aria-valuenow"), "720", "0 restores the default too");
    assert.equal(closed, 0);
    await key(h, "Escape");
    assert.equal(closed, 1, "Escape on the handle still closes the drawer");
  });

  it("opens at the remembered width, one key per drawer size", async () => {
    setViewport(1440);
    dom.window.localStorage.setItem("df2.drawer.width.lg", "900");
    await render(drawer());
    assert.equal(panel().style.width, "900px");
    await act(async () => root!.unmount());
    root = undefined;
    document.body.replaceChildren();
    await render(drawer({ size: "full" }));
    assert.notEqual(panel().style.width, "900px", "the full drawer has its own width");
    await drag(1000, 900);
    assert.ok(stored("full"), "the full drawer writes its own key");
    assert.equal(stored("lg"), "900", "and leaves the lg key alone");
  });

  it("applies a width chosen in one drawer to the next drawer that opens", async () => {
    setViewport(1440);
    const view = (a: boolean, b: boolean) => createElement(Fragment, null,
      createElement(Drawer, { open: a, onClose: () => {}, ariaLabel: "A" }, "a"),
      createElement(Drawer, { open: b, onClose: () => {}, ariaLabel: "B" }, "b"),
    );
    await render(view(true, false));
    await drag(720, 620);
    await render(view(false, false));
    await render(view(false, true));
    assert.equal(document.querySelector<HTMLElement>('[aria-label="B"]')!.style.width, "820px");
  });

  it("still resizes when localStorage throws (private mode)", async () => {
    setViewport(1440);
    const original = Object.getOwnPropertyDescriptor(dom.window, "localStorage");
    Object.defineProperty(dom.window, "localStorage", {
      configurable: true,
      get() { throw new dom.window.DOMException("denied", "SecurityError"); },
    });
    try {
      assert.throws(() => window.localStorage.getItem("x"), "storage is really blocked in this test");
      await render(drawer());
      assert.equal(handle()!.getAttribute("aria-valuenow"), "720");
      await drag(720, 620);
      assert.equal(panel().style.width, "820px");
      await act(async () => {
        handle()!.dispatchEvent(new dom.window.MouseEvent("dblclick", { bubbles: true, cancelable: true }));
      });
      assert.equal(panel().style.width, "min(720px, 96vw)");
    } finally {
      if (original) Object.defineProperty(dom.window, "localStorage", original);
      else delete (dom.window as unknown as { localStorage?: unknown }).localStorage;
    }
  });

  it("clamps a remembered width to a smaller screen", async () => {
    setViewport(1440);
    dom.window.localStorage.setItem("df2.drawer.width.lg", "1300");
    await render(drawer());
    assert.equal(panel().style.width, "1300px");
    setViewport(1000);
    await act(async () => { dom.window.dispatchEvent(new dom.window.Event("resize")); });
    assert.equal(panel().style.width, `${1000 - 48}px`);
  });

  it("shows no handle and no toggle on a narrow screen, keeping 96vw", async () => {
    setViewport(700);
    dom.window.localStorage.setItem("df2.drawer.width.lg", "900");
    await render(drawer());
    assert.ok(!handle());
    assert.ok(!document.querySelector(".df2-drawer-width-toggle"));
    assert.equal(panel().style.width, "min(720px, 96vw)", "a remembered width never applies on a phone");
  });
});


/* ── Review round: a drag the drawer closes on, shared class, toggle, Tab order ── */

describe("Drawer resize — closing mid-drag and edge cases", () => {
  afterEach(() => {
    dom.window.localStorage.clear();
    forgetRememberedWidths();
    setViewport(1440);
  });

  const html = () => document.documentElement.classList;

  async function startDrag(h: Element, pointerId = 1) {
    await act(async () => {
      h.dispatchEvent(new TestPointerEvent("pointerdown", { clientX: 720, button: 0, pointerId }));
    });
    await act(async () => {
      h.dispatchEvent(new TestPointerEvent("pointermove", { clientX: 600, button: 0, pointerId }));
    });
  }

  async function outsideClick() {
    await pointer(overlay(), "pointerdown", 4);
    await click(overlay());
  }

  it("ends the drag when Escape closes the drawer mid-drag, and reopens clean", async () => {
    setViewport(1440);
    let open = true;
    let closed = 0;
    const view = () => drawer({ open, onClose: () => { closed += 1; open = false; } });
    await render(view());
    await startDrag(handle()!);
    assert.ok(html().contains("df2-resizing-x"), "dragging");
    await escape();
    assert.equal(closed, 1);
    await render(view());
    // The handle is gone with its capture: the release lands on the page.
    await act(async () => {
      document.body.dispatchEvent(new TestPointerEvent("pointerup", { clientX: 600, button: 0 }));
    });
    assert.equal(html().contains("df2-resizing-x"), false, "no col-resize / no-select page left behind");
    open = true;
    await render(view());
    assert.equal(panel().classList.contains("is-resizing"), false, "the reopened drawer is not resizing");
    assert.equal(html().contains("df2-resizing-x"), false);
    await outsideClick();
    assert.equal(closed, 2, "an outside click closes the reopened drawer");
  });

  it("ends the drag when the parent closes the drawer mid-drag", async () => {
    setViewport(1440);
    let closed = 0;
    const view = (open: boolean) => drawer({ open, onClose: () => { closed += 1; } });
    await render(view(true));
    await startDrag(handle()!);
    await render(view(false)); // navigation, a poll, a parent decision
    assert.equal(html().contains("df2-resizing-x"), false);
    await render(view(true));
    assert.equal(panel().classList.contains("is-resizing"), false);
    await outsideClick();
    assert.equal(closed, 1, "outside clicks are not swallowed by a stale drag");
  });

  it("keeps the page in resize mode while another panel is still dragging", async () => {
    setViewport(1440);
    await render(createElement(Fragment, null,
      createElement(Drawer, { open: true, onClose: () => {}, ariaLabel: "A" }, "a"),
      createElement(Drawer, { open: true, onClose: () => {}, ariaLabel: "B" }, "b"),
    ));
    const [a, b] = Array.from(document.querySelectorAll<HTMLElement>('[role="separator"]'));
    await startDrag(a, 1);
    await startDrag(b, 2);
    await act(async () => {
      a.dispatchEvent(new TestPointerEvent("pointerup", { clientX: 600, button: 0, pointerId: 1 }));
    });
    assert.ok(html().contains("df2-resizing-x"), "B is still dragging");
    await act(async () => {
      b.dispatchEvent(new TestPointerEvent("pointerup", { clientX: 600, button: 0, pointerId: 2 }));
    });
    assert.equal(html().contains("df2-resizing-x"), false, "cleared once the last drag ends");
  });

  it("offers no toggle when the default already is the widest width (768px screen)", async () => {
    setViewport(768);
    await render(drawer());
    assert.equal(handle()!.getAttribute("aria-valuemax"), "720");
    assert.ok(!document.querySelector(".df2-drawer-width-toggle"), "nothing to expand, nothing to restore");
    await key(handle()!, "ArrowRight", true);
    const toggle = document.querySelector<HTMLButtonElement>(".df2-drawer-width-toggle");
    assert.ok(toggle, "once narrowed, the toggle offers to expand");
    assert.equal(toggle.getAttribute("aria-label"), "Expand panel");
  });

  it("puts the handle last in Tab order: header, content, then the handle", async () => {
    setViewport(1440);
    await render(drawer({ footer: createElement("button", { type: "button", id: "footer-btn" }, "Save") }));
    const h = handle()!;
    const body = panel().querySelector(".df2-drawer-body")!;
    const footerBtn = document.getElementById("footer-btn")!;
    assert.ok(body.compareDocumentPosition(h) & dom.window.Node.DOCUMENT_POSITION_FOLLOWING, "after the body");
    assert.ok(footerBtn.compareDocumentPosition(h) & dom.window.Node.DOCUMENT_POSITION_FOLLOWING, "after the footer");
    const focusables = Array.from(panel().querySelectorAll<HTMLElement>('button, [tabindex="0"]'));
    assert.equal(focusables[0].getAttribute("aria-label"), "Expand panel", "the first Tab lands in the header");
    assert.ok(focusables[focusables.length - 1] === h, "the handle is the last stop");
  });
});
