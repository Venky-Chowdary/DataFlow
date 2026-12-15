/**
 * DW-D475: Activate asks first. Pause does not. Both report a result.
 *
 * The drawer button used to call the API immediately. A paused schedule
 * that is turned on starts its cadence, so that direction confirms. The
 * result toast names the schedule either way.
 */
import type { ConfirmOptions } from "../components/ui/ConfirmDialog";

export function scheduleActivateConfirm(name: string): ConfirmOptions {
  const label = name.trim() || "This schedule";
  return {
    title: `Activate “${label}”?`,
    message: "Scheduled runs will start on this cadence.",
    confirmLabel: "Activate",
    cancelLabel: "Keep paused",
    facts: [{ label: "Schedule", value: label }],
  };
}

export function scheduleToggleResult(
  activating: boolean,
  name: string,
): { title: string; message: string } {
  const label = name.trim() || "This schedule";
  if (activating) {
    return {
      title: "Schedule activated",
      message: `“${label}” will run on its cadence.`,
    };
  }
  return {
    title: "Schedule paused",
    message: `“${label}” will not run until you activate it.`,
  };
}
