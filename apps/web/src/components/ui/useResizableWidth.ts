/**
 * One resize behaviour for every right-side panel (the shared Drawer and the
 * Pilot rail): drag the inner edge, arrow keys on a focusable separator,
 * double-click or Enter to restore the default, an expand-to-max toggle, and
 * the chosen width remembered per viewer in localStorage.
 *
 * Until the operator resizes, `customised` is false and the panel keeps its
 * own CSS width, so a panel nobody touched renders exactly as before.
 */
import { useCallback, useEffect, useRef, useState } from "react";
import type {
  KeyboardEvent as ReactKeyboardEvent,
  MouseEvent as ReactMouseEvent,
  PointerEvent as ReactPointerEvent,
} from "react";

/** The panel edge that carries the handle: `left` for a right-docked panel. */
export type ResizeEdge = "left" | "right";

export interface ResizableWidthOptions {
  edge: ResizeEdge;
  /** The default width (px) for a viewport, before clamping. */
  defaultWidth: number | ((viewport: number) => number);
  /** Narrowest width (px). Never above the maximum for the viewport. */
  minWidth: number;
  /** Widest width (px) for a viewport. */
  maxWidth: (viewport: number) => number;
  /** Below this viewport width the panel is not resizable (no handle). */
  minViewport: number;
  /** localStorage key for the remembered width; null remembers nothing. */
  storageKey: string | null;
  /**
   * Whether the panel is showing. A panel that mounts closed (most drawers)
   * reads the remembered width again each time it opens, so a width chosen in
   * one drawer applies to the next drawer of the same size.
   */
  active?: boolean;
  /** Arrow-key step (px); Shift uses `bigStep`. */
  step?: number;
  bigStep?: number;
}

export const RESIZE_STEP_PX = 16;
export const RESIZE_BIG_STEP_PX = 64;
/** Set on <html> while a drag is live: col-resize cursor, no text selection. */
export const RESIZING_CLASS = "df2-resizing-x";

/**
 * Panels dragging right now. The class stays while any of them is (two
 * touches can drag two panels at once): one panel ending or abandoning its
 * drag never strips the class from under another.
 */
let resizingPanels = 0;

function holdResizingClass() {
  resizingPanels += 1;
  document.documentElement.classList.add(RESIZING_CLASS);
}

function releaseResizingClass() {
  resizingPanels = Math.max(0, resizingPanels - 1);
  if (resizingPanels === 0) document.documentElement.classList.remove(RESIZING_CLASS);
}

function readViewport(): number {
  return typeof window === "undefined" ? 1024 : window.innerWidth;
}

/**
 * Widths chosen in this tab. When localStorage throws (private mode, blocked
 * site data, quota) this is what the next panel of the same kind reads.
 */
const memory = new Map<string, number | null>();

/** Tests only: forget the in-tab fallback widths. */
export function forgetRememberedWidths() {
  memory.clear();
}

/** Private mode, blocked site data and quota errors must never break a panel. */
function readStored(key: string | null): number | null {
  if (!key) return null;
  try {
    const raw = window.localStorage.getItem(key);
    if (raw == null || raw === "") return null;
    const value = Number(raw);
    return Number.isFinite(value) && value > 0 ? value : null;
  } catch {
    return memory.get(key) ?? null;
  }
}

function writeStored(key: string | null, value: number | null) {
  if (!key) return;
  memory.set(key, value == null ? null : Math.round(value));
  try {
    if (value == null) window.localStorage.removeItem(key);
    else window.localStorage.setItem(key, String(Math.round(value)));
  } catch {
    /* the width still applies for this visit */
  }
}

function clamp(value: number, min: number, max: number) {
  return Math.min(max, Math.max(min, value));
}

interface DragState {
  pointerId: number;
  startX: number;
  startWidth: number;
  lastX: number;
  moved: boolean;
}

export function useResizableWidth(options: ResizableWidthOptions) {
  const { edge, minViewport, storageKey, active = true } = options;
  const step = options.step ?? RESIZE_STEP_PX;
  const bigStep = options.bigStep ?? RESIZE_BIG_STEP_PX;

  const [viewport, setViewport] = useState(readViewport);
  const [custom, setCustom] = useState<number | null>(() => readStored(storageKey));
  const [dragging, setDragging] = useState(false);

  const rawMax = Math.floor(options.maxWidth(viewport));
  const min = Math.max(0, Math.min(options.minWidth, rawMax));
  const max = Math.max(min, rawMax);
  const rawDefault = typeof options.defaultWidth === "function" ? options.defaultWidth(viewport) : options.defaultWidth;
  const defaultWidth = clamp(Math.round(rawDefault), min, max);
  const enabled = viewport >= minViewport;
  const width = custom == null ? defaultWidth : clamp(Math.round(custom), min, max);
  const customised = enabled && custom != null;
  /**
   * What the header toggle offers: `expand` while there is room to widen,
   * `restore` once the operator chose the widest width, and nothing when the
   * default already is the widest (a 768px screen) and nothing was chosen.
   */
  const toggle: "expand" | "restore" | null = !enabled
    ? null
    : width < max
      ? "expand"
      : customised
        ? "restore"
        : null;
  const expanded = toggle === "restore";

  // Event handlers and the rAF callback read the latest bounds through a ref.
  const live = useRef({ min, max, width, defaultWidth, edge, storageKey });
  live.current = { min, max, width, defaultWidth, edge, storageKey };

  const drag = useRef<DragState | null>(null);
  const frame = useRef(0);
  /** Whether this panel counts towards the <html> resizing class. */
  const holdsClass = useRef(false);

  /**
   * Drop a live drag without committing it. Used when the handle disappears
   * mid-drag (the panel closed or the screen got narrow): the browser then
   * never sends pointerup or lostpointercapture to the handle.
   */
  const abandonDrag = useCallback((updateState: boolean) => {
    if (frame.current) {
      window.cancelAnimationFrame(frame.current);
      frame.current = 0;
    }
    drag.current = null;
    if (holdsClass.current) {
      holdsClass.current = false;
      releaseResizingClass();
    }
    if (updateState) setDragging(false);
  }, []);

  // Opening again, or a different key (the drawer changed size), reads the
  // remembered width afresh.
  const firstRead = useRef(true);
  useEffect(() => {
    if (firstRead.current) {
      firstRead.current = false;
      return;
    }
    if (active) setCustom(readStored(storageKey));
  }, [active, storageKey]);

  // A panel that closes (or loses its handle) mid-drag ends the drag: no
  // stuck col-resize page, no panel reopening as "resizing".
  useEffect(() => {
    if (!active || !enabled) abandonDrag(true);
  }, [active, enabled, abandonDrag]);

  useEffect(() => {
    let raf = 0;
    const onResize = () => {
      if (raf) return;
      raf = window.requestAnimationFrame(() => {
        raf = 0;
        setViewport(readViewport());
      });
    };
    window.addEventListener("resize", onResize);
    return () => {
      window.removeEventListener("resize", onResize);
      if (raf) window.cancelAnimationFrame(raf);
    };
  }, []);

  const widthAt = useCallback((clientX: number) => {
    const d = drag.current;
    if (!d) return live.current.width;
    const delta = live.current.edge === "left" ? d.startX - clientX : clientX - d.startX;
    return clamp(Math.round(d.startWidth + delta), live.current.min, live.current.max);
  }, []);

  const commit = useCallback((next: number) => {
    const value = clamp(Math.round(next), live.current.min, live.current.max);
    setCustom(value);
    writeStored(live.current.storageKey, value);
  }, []);

  const reset = useCallback(() => {
    setCustom(null);
    writeStored(live.current.storageKey, null);
  }, []);

  const expand = useCallback(() => commit(live.current.max), [commit]);

  const toggleExpanded = useCallback(() => {
    if (live.current.width >= live.current.max) reset();
    else expand();
  }, [expand, reset]);

  const endDrag = useCallback((target: Element | null, pointerId: number, clientX: number | null) => {
    const d = drag.current;
    if (!d || d.pointerId !== pointerId) return;
    if (frame.current) {
      window.cancelAnimationFrame(frame.current);
      frame.current = 0;
    }
    if (clientX != null && clientX !== d.startX) d.moved = true;
    const final = widthAt(clientX ?? d.lastX);
    drag.current = null;
    if (d.moved) commit(final);
    try {
      if (target && typeof target.releasePointerCapture === "function" && target.hasPointerCapture?.(pointerId)) {
        target.releasePointerCapture(pointerId);
      }
    } catch {
      /* already released */
    }
    if (holdsClass.current) {
      holdsClass.current = false;
      releaseResizingClass();
    }
    setDragging(false);
  }, [commit, widthAt]);

  // Never leave the page stuck in col-resize if the panel unmounts mid-drag.
  useEffect(() => () => abandonDrag(false), [abandonDrag]);

  const onPointerDown = useCallback((e: ReactPointerEvent<HTMLElement>) => {
    if (e.button !== 0) return;
    // No text selection, no touch scroll, no focus jump while dragging.
    e.preventDefault();
    const target = e.currentTarget;
    const panel = target.parentElement;
    const measured = panel ? panel.getBoundingClientRect().width : 0;
    const startWidth = measured > 0 ? measured : live.current.width;
    const pointerId = e.pointerId ?? 1;
    drag.current = { pointerId, startX: e.clientX, startWidth, lastX: e.clientX, moved: false };
    try {
      if (typeof target.setPointerCapture === "function") target.setPointerCapture(pointerId);
    } catch {
      /* capture is a nicety: the handlers below still run on the handle */
    }
    if (!holdsClass.current) {
      holdsClass.current = true;
      holdResizingClass();
    }
    setDragging(true);
  }, []);

  const onPointerMove = useCallback((e: ReactPointerEvent<HTMLElement>) => {
    const d = drag.current;
    if (!d || d.pointerId !== (e.pointerId ?? 1)) return;
    d.lastX = e.clientX;
    if (e.clientX !== d.startX) d.moved = true;
    if (frame.current) return;
    // One width update per frame however fast the pointer reports.
    frame.current = window.requestAnimationFrame(() => {
      frame.current = 0;
      if (!drag.current) return;
      setCustom(widthAt(drag.current.lastX));
    });
  }, [widthAt]);

  const onPointerUp = useCallback((e: ReactPointerEvent<HTMLElement>) => {
    endDrag(e.currentTarget, e.pointerId ?? 1, e.clientX);
  }, [endDrag]);

  const onPointerCancel = useCallback((e: ReactPointerEvent<HTMLElement>) => {
    endDrag(e.currentTarget, e.pointerId ?? 1, null);
  }, [endDrag]);

  const onDoubleClick = useCallback((e: ReactMouseEvent<HTMLElement>) => {
    e.preventDefault();
    e.stopPropagation();
    reset();
  }, [reset]);

  // The click that ends a drag belongs to the handle, never to what is under it.
  const onClick = useCallback((e: ReactMouseEvent<HTMLElement>) => {
    e.stopPropagation();
  }, []);

  const onKeyDown = useCallback((e: ReactKeyboardEvent<HTMLElement>) => {
    const { width: current, min: lo, max: hi, edge: side } = live.current;
    const amount = e.shiftKey ? bigStep : step;
    // On a left-edge handle (right-docked panel) moving the edge left widens.
    const widen = side === "left" ? "ArrowLeft" : "ArrowRight";
    const narrow = side === "left" ? "ArrowRight" : "ArrowLeft";
    let handled = true;
    if (e.key === widen) commit(current + amount);
    else if (e.key === narrow) commit(current - amount);
    else if (e.key === "Home") commit(lo);
    else if (e.key === "End") commit(hi);
    else if (e.key === "Enter" || e.key === "0") reset();
    else handled = false; // Escape and Tab keep their meaning.
    if (handled) {
      e.preventDefault();
      e.stopPropagation();
    }
  }, [bigStep, commit, reset, step]);

  return {
    /** False below `minViewport`: render no handle and no toggle. */
    enabled,
    /** True once the operator chose a width: apply `width` inline. */
    customised,
    width,
    min,
    max,
    defaultWidth,
    expanded,
    /** The header toggle to show, if any (see `toggle` above). */
    toggle,
    dragging,
    reset,
    expand,
    toggleExpanded,
    handleProps: {
      role: "separator" as const,
      "aria-orientation": "vertical" as const,
      "aria-valuenow": width,
      "aria-valuemin": min,
      "aria-valuemax": max,
      "aria-valuetext": `${width} pixels wide`,
      tabIndex: 0,
      "data-edge": edge,
      onPointerDown,
      onPointerMove,
      onPointerUp,
      onPointerCancel,
      onLostPointerCapture: onPointerCancel,
      onDoubleClick,
      onClick,
      onKeyDown,
    },
  };
}
