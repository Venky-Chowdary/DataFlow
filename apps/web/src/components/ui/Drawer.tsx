import { ReactNode, useEffect, useRef } from "react";
import { createPortal } from "react-dom";
import { DtIcon } from "../DtIcon";
import { captureFocusForRestore } from "../../lib/restoreFocus";
import { lockBodyScroll } from "../../lib/bodyScrollLock";
import { isTopOverlay, pushOverlay } from "../../lib/overlayStack";
import { useResizableWidth } from "./useResizableWidth";

/**
 * Canonical right-rail width for every app slide-over (Transfer Studio, Jobs,
 * Connectors, Contracts, Schedules). One size — never invent per-page widths.
 */
export const DRAWER_PANEL_WIDTH_PX = 720;

export type DrawerSize = "lg" | "full";

const DRAWER_WIDTH: Record<DrawerSize, number> = {
  lg: DRAWER_PANEL_WIDTH_PX,
  /** Rare wide evidence panels — prefer `lg` unless content truly needs it. */
  full: 1400,
};

/** Narrowest a resized drawer gets: the header (icon, title, two controls) still fits. */
export const DRAWER_MIN_WIDTH_PX = 400;
/** Widest a resized drawer gets, whatever the screen. */
export const DRAWER_MAX_WIDTH_PX = 1600;
/** Room left between a fully expanded drawer and the left edge of the screen. */
export const DRAWER_VIEWPORT_GUTTER_PX = 48;
/** Below this viewport width the drawer is not resizable and keeps 96vw. */
export const DRAWER_RESIZE_MIN_VIEWPORT_PX = 768;

/** One remembered width per drawer size, per viewer. */
export function drawerWidthStorageKey(size: DrawerSize): string {
  return `df2.drawer.width.${size}`;
}

/** Today's CSS width of an untouched drawer, in px, for a viewport. */
function drawerDefaultWidth(size: DrawerSize, viewport: number): number {
  return size === "full"
    ? Math.min(DRAWER_WIDTH.full, Math.floor(viewport * 0.92))
    : Math.min(DRAWER_WIDTH.lg, Math.floor(viewport * 0.96));
}

function drawerMaxWidth(size: DrawerSize, viewport: number): number {
  const max = Math.min(viewport - DRAWER_VIEWPORT_GUTTER_PX, DRAWER_MAX_WIDTH_PX);
  // An untouched full drawer already fills 92vw; never offer less than that.
  return size === "full" ? Math.max(max, Math.floor(viewport * 0.92)) : max;
}

interface DrawerProps {
  open: boolean;
  onClose: () => void;
  title?: ReactNode;
  subtitle?: ReactNode;
  /** Rendered before the title (e.g. a connector icon). */
  icon?: ReactNode;
  /** Rendered on the title row after the title (e.g. status badges). */
  headerExtra?: ReactNode;
  /** Sticky footer content (e.g. primary/secondary actions). */
  footer?: ReactNode;
  /**
   * @deprecated Ignored. All right drawers use `DRAWER_PANEL_WIDTH_PX` via `size="lg"`.
   */
  width?: number;
  /**
   * `lg` (720px) is the app-wide default. Use `full` only for rare wide evidence.
   * Legacy aliases `md` / `xl` coerce to `lg`.
   */
  size?: DrawerSize | "md" | "xl";
  side?: "right" | "left";
  ariaLabel?: string;
  className?: string;
  /**
   * Where the drawer mounts. Defaults to `document.body`. A page whose content
   * is styled under the app shell (`.df2-app`) passes that element so the
   * drawer body keeps the page's own rules.
   */
  container?: Element | null;
  children: ReactNode;
}

function resolveSize(size: DrawerProps["size"]): DrawerSize {
  if (size === "full") return "full";
  return "lg";
}

/**
 * Single reusable slide-over for the whole app. Portal + Escape + scroll lock.
 * Prefer this over page-local drawers so width/theme stay identical everywhere.
 */
export function Drawer({
  open,
  onClose,
  title,
  subtitle,
  icon,
  headerExtra,
  footer,
  size = "lg",
  side = "right",
  ariaLabel,
  className = "",
  container,
  children,
}: DrawerProps) {
  const panelRef = useRef<HTMLDivElement>(null);
  // Callers pass an inline onClose; reading it through a ref keeps a parent
  // re-render (list polling) from re-running the open effect, which would
  // pull focus back to the panel from whatever the operator focused inside.
  const closeRef = useRef(onClose);
  useEffect(() => { closeRef.current = onClose; }, [onClose]);
  const resolvedSize = resolveSize(size);
  const resolvedWidth = DRAWER_WIDTH[resolvedSize];
  const resize = useResizableWidth({
    edge: side === "right" ? "left" : "right",
    defaultWidth: (viewport) => drawerDefaultWidth(resolvedSize, viewport),
    minWidth: DRAWER_MIN_WIDTH_PX,
    maxWidth: (viewport) => drawerMaxWidth(resolvedSize, viewport),
    minViewport: DRAWER_RESIZE_MIN_VIEWPORT_PX,
    storageKey: drawerWidthStorageKey(resolvedSize),
    active: open,
  });
  // Set when a press starts anywhere but the overlay itself (the panel, the
  // resize handle, a text selection): its click may land on the overlay when
  // the pointer is released outside the panel, and must not close the drawer.
  const pressedInsideRef = useRef(false);

  useEffect(() => {
    if (!open) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.key !== "Escape" || e.defaultPrevented) return;
      // Only the most recently opened overlay answers Escape: an evidence
      // drawer or confirm opened over this one closes alone.
      if (!isTopOverlay(panelRef.current)) return;
      closeRef.current();
    };
    const restoreFocus = captureFocusForRestore(null, () => panelRef.current);
    const popOverlay = panelRef.current ? pushOverlay(panelRef.current) : () => {};
    document.addEventListener("keydown", onKey);
    const unlock = lockBodyScroll();
    const t = window.requestAnimationFrame(() => panelRef.current?.focus());
    return () => {
      popOverlay();
      document.removeEventListener("keydown", onKey);
      unlock();
      window.cancelAnimationFrame(t);
      restoreFocus();
    };
  }, [open]);

  if (!open) return null;

  const legacyStyle = {
    width: resolvedSize === "full"
      ? `min(${resolvedWidth}px, 92vw)`
      : `min(${resolvedWidth}px, 96vw)`,
    maxWidth: resolvedSize === "full" ? "92vw" : undefined,
  };
  // Until the operator resizes, the drawer keeps today's CSS width exactly.
  const panelStyle = resize.customised
    ? { width: `${resize.width}px`, maxWidth: "none", flex: "0 0 auto" }
    : legacyStyle;
  const stateClass = `${resize.enabled ? " is-resizable" : ""}${resize.dragging ? " is-resizing" : ""}`;

  return createPortal(
    <div
      className="df2-drawer-overlay"
      role="presentation"
      onPointerDown={(e) => { pressedInsideRef.current = e.target !== e.currentTarget; }}
      onClick={(e) => {
        const pressedInside = pressedInsideRef.current;
        pressedInsideRef.current = false;
        if (e.target !== e.currentTarget || pressedInside || resize.dragging) return;
        onClose();
      }}
    >
      <div
        ref={panelRef}
        className={`df2-drawer df2-drawer-${side} df2-drawer-size-${resolvedSize}${stateClass} ${className}`}
        style={panelStyle}
        role="dialog"
        aria-modal="true"
        aria-label={ariaLabel}
        tabIndex={-1}
        onClick={(e) => e.stopPropagation()}
      >
        {resize.enabled && (
          <div
            className="df2-resize-handle df2-drawer-resize-handle"
            aria-label="Resize panel"
            title="Drag to resize the panel. Double-click to restore the default width."
            {...resize.handleProps}
          />
        )}
        <div className="df2-drawer-header">
          <div className="df2-drawer-header-main">
            {icon && <span className="df2-drawer-icon" aria-hidden>{icon}</span>}
            <div className="df2-drawer-heading">
              <div className="df2-drawer-title-row">
                {title && <h2 className="df2-drawer-title">{title}</h2>}
                {headerExtra}
              </div>
              {subtitle && <p className="df2-drawer-subtitle">{subtitle}</p>}
            </div>
          </div>
          <div className="df2-drawer-header-actions">
            {resize.enabled && (
              <button
                type="button"
                className="df2-close-btn df2-drawer-width-toggle"
                onClick={resize.toggleExpanded}
                aria-label={resize.expanded ? "Restore panel width" : "Expand panel"}
                title={resize.expanded ? "Restore the panel to its default width." : "Widen the panel to fill the screen."}
              >
                <DtIcon name={resize.expanded ? "shrink" : "expand"} size={16} />
              </button>
            )}
            <button type="button" className="df2-close-btn df2-drawer-close" onClick={onClose} aria-label="Close">
              <DtIcon name="x" size={16} />
            </button>
          </div>
        </div>

        <div className="df2-drawer-body">{children}</div>

        {footer && <div className="df2-drawer-footer">{footer}</div>}
      </div>
    </div>,
    container ?? document.body,
  );
}
