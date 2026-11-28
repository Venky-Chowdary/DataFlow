/**
 * Width rules for the Datawrap Pilot rail (the right rail every app page can
 * open). It resizes with the same hook as the shared Drawer.
 */
/** Matches `.df2-copilot-rail { width: 360px }`. */
export const PILOT_RAIL_DEFAULT_WIDTH_PX = 360;
export const PILOT_RAIL_MIN_WIDTH_PX = 320;
/** Below 1024px the rail is hidden (the shell switches to its phone layout). */
export const PILOT_RAIL_RESIZE_MIN_VIEWPORT_PX = 1024;
export const PILOT_RAIL_WIDTH_KEY = "df2.pilot-rail.width";

/** The page beside the rail keeps at least half the screen. */
export function pilotRailMaxWidth(viewport: number): number {
  return Math.min(Math.floor(viewport / 2), 720);
}
