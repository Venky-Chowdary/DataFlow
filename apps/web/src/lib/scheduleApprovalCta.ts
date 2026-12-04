/**
 * What the operator can do about a parked schedule finding.
 *
 * Empty-mapping refusals are plan changes: a signature cannot invent column
 * names. The only honest next action is Transfer Studio (Map → Validate →
 * Schedule), not "Open Validate for this job" and not Decide.
 */

import { decideStudioRecovery } from "./studioRecovery";
import type { PipelineSchedule, ScheduleApprovalInboxItem } from "./types";

export const EMPTY_MAPPING_STUDIO_CORRECTIVE =
  "Open Transfer Studio with this schedule's source and destination. Map the columns, run Validate, then Schedule from the Studio footer — that persists the mapping contract the beat can replay. A signature here cannot invent column names.";

export function isEmptyMappingFinding(code?: string, finding?: string): boolean {
  if ((code || "").toUpperCase() === "EMPTY_MAPPING_CONTRACT") return true;
  return /no persisted column mappings/i.test(finding || "");
}

function isBusinessKeyFinding(item: ScheduleApprovalInboxItem): boolean {
  return /(?:upsert|skip duplicates) needs? a business key/i.test(item.approval.finding || "");
}

export function inboxNeedsStudio(item: ScheduleApprovalInboxItem): boolean {
  return isEmptyMappingFinding(item.approval.code, item.approval.finding) || isBusinessKeyFinding(item);
}

export const DEST_EXISTS_AFTER_CREATE_NEW_CORRECTIVE =
  "The destination table exists after the first write. The Map contract is unchanged — dest-exists is write-by-name, not a plan change. Run now, or wait for the next cadence after the park is released.";

export const ZERO_RETRY_BUDGET_CORRECTIVE =
  "The park named a retry budget, not a plan change. If Map is unchanged after the first write created the destination, Run now. A real Map or type-path refuse still needs Validate.";

export function isCreateNewDestExistsPark(code?: string, finding?: string): boolean {
  const text = `${finding || ""}`.toLowerCase();
  if (isEmptyMappingFinding(code, finding)) return false;
  return text.includes("decision artifact") && (
    text.includes("diverged from current map")
    || text.includes("dest schema drifted since validate")
    || text.includes("content_hash mismatch")
    || text.includes("content_hash does not match")
  );
}

export function isZeroRetryBudgetPark(code?: string, finding?: string): boolean {
  if (isEmptyMappingFinding(code, finding)) return false;
  return /retry budget exhausted after 0 attempt/i.test(finding || "");
}

export function inboxNeedsRunNow(item: ScheduleApprovalInboxItem): boolean {
  return (
    isCreateNewDestExistsPark(item.approval.code, item.approval.finding)
    || isZeroRetryBudgetPark(item.approval.code, item.approval.finding)
  );
}

/** A connection the parked schedule uses no longer exists (D435 AC-3). */
export function inboxConnectionDeleted(item: ScheduleApprovalInboxItem): boolean {
  return (
    item.remedy?.target === "connection_deleted"
    || Boolean(item.source_connector?.deleted || item.destination_connector?.deleted)
  );
}

/** The finding is fixed on the connection (DNS, port, sign-in), not in Validate (D435 AC-2). */
export function inboxNeedsConnectionFix(item: ScheduleApprovalInboxItem): boolean {
  return !inboxConnectionDeleted(item) && item.remedy?.target === "connection";
}

export interface InboxRouteEnd {
  /** What the row shows: connection name and table, never a raw id. */
  label: string;
  /** Hover text: carries the connector id for copy/support. */
  title: string;
  type: string;
  deleted: boolean;
}

function rawRouteEnd(raw: string): { id: string; table: string } {
  const text = String(raw || "");
  const cut = text.indexOf(":");
  return cut > 0 ? { id: text.slice(0, cut), table: text.slice(cut + 1) } : { id: "", table: text };
}

/**
 * One end of a parked schedule's route in an operator's words (D435 AC-1):
 * "QAR72-MY · r72_up_src2", with the connector id only in the hover text.
 */
export function inboxRouteEnd(item: ScheduleApprovalInboxItem, side: "source" | "destination"): InboxRouteEnd {
  const connector = side === "source" ? item.source_connector : item.destination_connector;
  const raw = rawRouteEnd(side === "source" ? item.source : item.destination);
  const table = (side === "source" ? item.source_table : item.dest_table) ?? raw.table;
  const id = connector?.id || raw.id;
  const deleted = Boolean(connector?.deleted);
  // The API's own words win: it knows a deleted connection from an unreadable store.
  const apiLabel = String((side === "source" ? item.source_label : item.destination_label) ?? "").trim();
  const name = deleted
    ? "Connection deleted"
    : connector?.name || (connector ? "Unnamed connection" : "");
  if (!connector) {
    // An API without connector names: the table alone is still a word, the id stays on hover.
    return { label: apiLabel || table || "—", title: id ? `Connector id ${id}` : "", type: "", deleted: false };
  }
  return {
    label: apiLabel || [name, table].filter(Boolean).join(" · "),
    title: `${deleted ? "Deleted connector" : connector.name || "Connector"} — id ${id}${table ? ` · table ${table}` : ""}`,
    type: connector.type || "",
    deleted,
  };
}

/** Prefer Studio copy when a stored finding still says "Open Validate for this job". */
export function inboxCorrectiveAction(item: ScheduleApprovalInboxItem): string {
  if ((inboxConnectionDeleted(item) || inboxNeedsConnectionFix(item)) && item.remedy?.corrective_action) {
    // The API names the fix that fits a connection finding (D435).
    return item.remedy.corrective_action;
  }
  if (isEmptyMappingFinding(item.approval.code, item.approval.finding)) {
    return EMPTY_MAPPING_STUDIO_CORRECTIVE;
  }
  if (isBusinessKeyFinding(item)) {
    return (
      "Open Transfer Studio → Destination / Advanced to declare a primary key for upsert or skip-duplicates, "
      + "or choose Append if duplicate rows are intended. Re-run Validate before the next schedule attempt."
    );
  }
  if (isCreateNewDestExistsPark(item.approval.code, item.approval.finding)) {
    return DEST_EXISTS_AFTER_CREATE_NEW_CORRECTIVE;
  }
  if (isZeroRetryBudgetPark(item.approval.code, item.approval.finding)) {
    return ZERO_RETRY_BUDGET_CORRECTIVE;
  }
  return item.approval.corrective_action || "";
}

/** Rows a beat can replay — source or target present. Same rule as the engine. */
export function persistedMappingRows(raw: unknown): Array<Record<string, unknown>> {
  if (!Array.isArray(raw)) return [];
  const rows: Array<Record<string, unknown>> = [];
  for (const item of raw) {
    if (!item || typeof item !== "object") continue;
    const row = item as { source?: string; target?: string };
    if (String(row.source || "").trim() || String(row.target || "").trim()) {
      rows.push(item as Record<string, unknown>);
    }
  }
  return rows;
}

/**
 * Run now on a schedule with no mapping contract (the API's 409,
 * ``NO_MAPPINGS_RUN_REFUSAL`` in services/schedule_planning.py, says the same).
 */
export const NO_MAPPINGS_RUN_MESSAGE =
  "This schedule has no column mappings, so a run cannot start and no job was created. "
  + "Plan mappings maps the columns and runs Validate for this source and destination; enable the schedule to resume its cadence. "
  + "Or open Transfer Studio for this schedule, map the columns, run Validate, and Schedule from the Studio footer.";

export function scheduleNeedsStudio(sched: PipelineSchedule): boolean {
  if (isEmptyMappingFinding(sched.approval_code, sched.approval_finding)) return true;
  const count = sched.mapping_count ?? (Array.isArray(sched.mappings) ? persistedMappingRows(sched.mappings).length : undefined);
  // No persisted contract: Run now must not start a job that dies as
  // EMPTY_MAPPING_CONTRACT. Open Transfer Studio instead.
  if (count === 0) return true;
  return false;
}

/** Wait for the connector list before consuming a schedule→Studio token. */
export function studioIntentConnectorsReady(
  intent: { sourceConnectorId?: string; destConnectorId?: string },
  connectorIds: readonly string[],
): boolean {
  if (!intent.sourceConnectorId && !intent.destConnectorId) return true;
  return connectorIds.length > 0;
}

export { scheduleCreateOpensStudio } from "./sourceObjectPick";

export function studioIntentFromSchedule(
  sched: PipelineSchedule,
  activeWorkspaceId?: string,
  authenticated = true,
): {
  step: "source";
  replaceRoute: true;
  refused?: "unauthenticated" | "wrong_workspace";
  scheduleId: string;
  sourceConnectorId: string;
  destConnectorId: string;
  sourceTable: string;
  destTable: string;
  destDatabase: string;
  syncMode: string;
  sourceReadMode: string;
  sourceSql: string;
  primaryKey: string;
  cursorColumn: string;
  rowLimit: number;
  mappings: { source: string; destination: string }[];
  workspaceId: string;
  shapeSteps: unknown[];
  procedureParams: Record<string, string>;
} {
  const decision = decideStudioRecovery({
    schedule: sched,
    activeWorkspaceId: activeWorkspaceId ?? sched.workspace_id ?? "",
    knownConnectorIds: [sched.source_connector_id, sched.dest_connector_id].filter(Boolean),
    connectorsLoaded: true,
    authenticated,
  });
  if (decision.action === "refuse") {
    return {
      step: "source",
      replaceRoute: true,
      refused: decision.reason,
      scheduleId: "",
      sourceConnectorId: "",
      destConnectorId: "",
      sourceTable: "",
      destTable: "",
      destDatabase: "",
      syncMode: "",
      sourceReadMode: "table",
      sourceSql: "",
      primaryKey: "",
      cursorColumn: "",
      rowLimit: 0,
      mappings: [],
      workspaceId: "",
      shapeSteps: [],
      procedureParams: {},
    };
  }
  const f = decision.fields;
  return {
    step: "source",
    replaceRoute: true,
    scheduleId: f.scheduleId,
    sourceConnectorId: decision.missingSource ? "" : f.sourceConnectorId,
    destConnectorId: decision.missingDest ? "" : f.destConnectorId,
    sourceTable: f.sourceTable,
    destTable: f.destTable,
    destDatabase: f.destDatabase,
    syncMode: f.syncMode,
    sourceReadMode: f.sourceReadMode,
    sourceSql: f.sourceSql,
    primaryKey: f.primaryKey,
    cursorColumn: f.cursorColumn,
    rowLimit: f.rowLimit,
    mappings: f.mappings,
    workspaceId: f.workspaceId,
    shapeSteps: f.shapeSteps,
    procedureParams: f.procedureParams,
  };
}
