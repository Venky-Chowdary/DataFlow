/**
 * The Datawrap Pilot rail: the right panel any app page can open. It resizes
 * like every drawer (shared useResizableWidth): drag its left edge, arrow keys
 * on the handle, double-click or Enter to restore, and an Expand panel /
 * Restore panel width toggle beside Close. The width is remembered per viewer.
 */
import { useMemo } from "react";
import type { Screen } from "../lib/types";
import {
  PILOT_RAIL_DEFAULT_WIDTH_PX,
  PILOT_RAIL_MIN_WIDTH_PX,
  PILOT_RAIL_RESIZE_MIN_VIEWPORT_PX,
  PILOT_RAIL_WIDTH_KEY,
  pilotRailMaxWidth,
} from "../lib/pilotRailWidth";
import { AICopilot } from "./AICopilot";
import { useResizableWidth } from "./ui/useResizableWidth";

export function PilotRail({ onNavigate, onClose }: { onNavigate: (screen: Screen) => void; onClose: () => void }) {
  // The rail mounts when it opens, so the remembered width is read then.
  const rail = useResizableWidth({
    edge: "left",
    defaultWidth: PILOT_RAIL_DEFAULT_WIDTH_PX,
    minWidth: PILOT_RAIL_MIN_WIDTH_PX,
    maxWidth: pilotRailMaxWidth,
    minViewport: PILOT_RAIL_RESIZE_MIN_VIEWPORT_PX,
    storageKey: PILOT_RAIL_WIDTH_KEY,
  });
  // One object per toggle state: a drag frame changes only the width, so the
  // memoised Pilot (header and message list) does not re-render while dragging.
  const { toggle, toggleExpanded } = rail;
  const widthControl = useMemo(
    () => (toggle ? { expanded: toggle === "restore", onToggle: toggleExpanded } : undefined),
    [toggle, toggleExpanded],
  );
  return (
    <aside
      className={`df2-copilot-rail${rail.enabled ? " is-resizable" : ""}${rail.dragging ? " is-resizing" : ""}`}
      aria-label="Datawrap Pilot"
      style={rail.customised ? { width: `${rail.width}px` } : undefined}
    >
      <AICopilot variant="rail" onNavigate={onNavigate} onClose={onClose} widthControl={widthControl} />
      {/* After the Pilot in the DOM (Tab reaches it last); CSS puts it on the left edge. */}
      {rail.enabled && (
        <div
          className="df2-resize-handle df2-copilot-rail-resize"
          aria-label="Resize Pilot panel"
          title="Drag to resize the Pilot panel. Double-click to restore the default width."
          {...rail.handleProps}
        />
      )}
    </aside>
  );
}
