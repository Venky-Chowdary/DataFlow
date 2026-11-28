import { DtIcon } from "../DtIcon";

/**
 * The header control every resizable right panel shares (Drawer, Pilot rail):
 * expand to the widest width, or restore the default and forget the choice.
 */
export function PanelWidthToggle({
  expanded,
  onToggle,
  className = "",
}: {
  expanded: boolean;
  onToggle: () => void;
  className?: string;
}) {
  return (
    <button
      type="button"
      className={`df2-close-btn df2-panel-width-toggle ${className}`.trim()}
      onClick={onToggle}
      aria-label={expanded ? "Restore panel width" : "Expand panel"}
      title={expanded ? "Restore the panel to its default width." : "Widen the panel to fill the screen."}
    >
      <DtIcon name={expanded ? "shrink" : "expand"} size={16} />
    </button>
  );
}
