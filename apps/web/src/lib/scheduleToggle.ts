/**
 * DW-D475: Activate asks first. Pause does not. Both report a result.
 *
 * The drawer button used to call the API immediately. A paused schedule
 * that is turned on starts its cadence, so that direction confirms. The
 * result toast names the schedule either way.
 */
import type { ConfirmOptions } from "../components/ui/ConfirmDialog";
import { scheduleCadenceLabel } from "./scheduleCadence";
import type { PipelineSchedule } from "./types";

type ActivateSchedule = Pick<
  PipelineSchedule,
  "name" | "interval" | "cron" | "cadence_label" | "timezone" | "next_run_at"
>;

/**
 * The server stores a timestamp with no offset as UTC. `Date` would read that
 * as the browser's local time, so a missing offset is marked UTC first.
 */
export function scheduleNextRunInstant(nextRunAt: string): string {
  const value = nextRunAt.trim();
  if (!value) return value;
  if (/[zZ]$/.test(value) || /[+-]\d{2}:?\d{2}$/.test(value)) return value;
  return `${value}Z`;
}

/** The first run enable will arm, from POST /schedules/preview. Null when that preview did not return one. */
export function activatePreviewInstant(
  preview: { kind?: string; runs?: unknown } | null | undefined,
): string | null {
  if (!preview || preview.kind === "paused" || preview.kind === "invalid") return null;
  const runs = Array.isArray(preview.runs) ? preview.runs : [];
  const first = runs.find((run) => typeof run === "string" && run.trim());
  return typeof first === "string" ? first : null;
}

/** Next run in the schedule's timezone, or the words used when it is not known yet. */
export function scheduleNextRunLabel(
  nextRunAt: string | null | undefined,
  timeZone: string | null | undefined,
): string {
  if (!nextRunAt || !nextRunAt.trim()) return "computed on activation";
  const date = new Date(scheduleNextRunInstant(nextRunAt));
  if (Number.isNaN(date.getTime())) return "computed on activation";
  const format = (zone: string) => new Intl.DateTimeFormat("en-US", {
    timeZone: zone,
    year: "numeric",
    month: "short",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
    timeZoneName: "short",
  }).format(date);
  const zone = (timeZone || "").trim() || "UTC";
  try {
    return format(zone);
  } catch {
    return format("UTC");
  }
}

export function scheduleActivateConfirm(
  sched: ActivateSchedule,
  projectedNextRunAt?: string | null,
): ConfirmOptions {
  const label = (sched.name || "").trim() || "This schedule";
  // A paused schedule's stored next run is cleared. The projected instant is
  // what enable will arm; omitting it falls back to that stored value.
  const nextRunAt = projectedNextRunAt === undefined ? sched.next_run_at : projectedNextRunAt;
  return {
    title: `Activate “${label}”?`,
    message: "Scheduled runs will start on this cadence.",
    confirmLabel: "Activate",
    cancelLabel: "Keep paused",
    facts: [
      { label: "Schedule", value: label },
      { label: "Cadence", value: scheduleCadenceLabel(sched) },
      { label: "Next run", value: scheduleNextRunLabel(nextRunAt, sched.timezone) },
    ],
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
