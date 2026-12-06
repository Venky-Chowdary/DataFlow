/**
 * The row filter a schedule applies on every run (DW-D442), in words.
 *
 * The API stores ``source_filter`` as a predicate ``{column, op, value}`` or an
 * ``{and: [...]}`` / ``{or: [...]}`` composition. The pipeline drawer shows it
 * so an operator can see which rows each run keeps out — and a pipeline saved
 * before filters were kept says so instead of reading as "no filter".
 */

export type ScheduleRowFilter = Record<string, unknown>;

const OPS: Record<string, string> = {
  eq: "=", "=": "=", "==": "=",
  ne: "≠", "!=": "≠", "<>": "≠",
  gt: ">", ">": ">", gte: "≥", ">=": "≥",
  lt: "<", "<": "<", lte: "≤", "<=": "≤",
  in: "in", not_in: "not in", contains: "contains",
  startswith: "starts with", starts_with: "starts with",
  endswith: "ends with", ends_with: "ends with", regex: "matches",
  is_null: "is null", is_not_null: "is not null",
};

function valueText(value: unknown): string {
  if (Array.isArray(value)) return `(${value.map(valueText).join(", ")})`;
  if (typeof value === "string") return `'${value}'`;
  if (value === null || value === undefined) return "null";
  return String(value);
}

function describeNode(node: unknown): string {
  if (!node || typeof node !== "object" || Array.isArray(node)) return "?";
  const spec = node as Record<string, unknown>;
  for (const joiner of ["and", "or"] as const) {
    const children = spec[joiner];
    if (Array.isArray(children)) {
      const parts = children.map(describeNode);
      return parts.length > 1 ? `(${parts.join(` ${joiner} `)})` : parts[0] ?? "?";
    }
  }
  const column = String(spec.column ?? spec.field ?? "?");
  const rawOp = String(spec.op ?? spec.operator ?? "eq").trim().toLowerCase();
  const op = OPS[rawOp] ?? rawOp;
  if (rawOp === "is_null" || rawOp === "is_not_null") return `${column} ${op}`;
  return `${column} ${op} ${valueText(spec.value)}`;
}

/** ``id ≠ 7`` / ``(id not in (3, 4) and city = 'c20')``; "" when there is no filter. */
export function describeScheduleRowFilter(spec: ScheduleRowFilter | null | undefined): string {
  if (!spec || typeof spec !== "object" || !Object.keys(spec).length) return "";
  const text = describeNode(spec);
  return text.startsWith("(") && text.endsWith(")") ? text.slice(1, -1) : text;
}

/** The drawer line: the filter, "None", or that a filter sent at create time was not kept. */
export function scheduleRowFilterLabel(sched: {
  source_filter?: ScheduleRowFilter | null;
  source_filter_recorded?: boolean;
}): string {
  const text = describeScheduleRowFilter(sched.source_filter);
  if (text) return `Only rows where ${text}`;
  if (sched.source_filter_recorded === false) return "Not recorded — saved before row filters were kept";
  return "None — every row";
}

/**
 * Transfer Studio opened on a schedule (DW-D442 review): its Validate reads the
 * source with the schedule's row filter, so the approval it records names that
 * filter and "Save mapping to schedule" is not refused as approved for a
 * different filter. Spread into the preflight ``source_config``.
 */
export function studioReplayFilterConfig(
  filter: ScheduleRowFilter | null | undefined,
): { source_filter?: ScheduleRowFilter } {
  return describeScheduleRowFilter(filter) ? { source_filter: { ...(filter as ScheduleRowFilter) } } : {};
}

/**
 * The row filter Studio's Execute sends for a replayed schedule (undefined when
 * it has none). DW-D442 round 3: Validate read with the filter but Execute sent
 * none, so a filtered approval ran an unfiltered copy into the schedule's table.
 */
export function studioReplayExecuteFilter(
  filter: ScheduleRowFilter | null | undefined,
): ScheduleRowFilter | undefined {
  return studioReplayFilterConfig(filter).source_filter;
}

/** Puts ``source_filter_json`` on an Execute form when there is a filter. */
export function appendSourceFilterJson(form: FormData, filter: ScheduleRowFilter | null | undefined): void {
  if (describeScheduleRowFilter(filter)) form.append("source_filter_json", JSON.stringify(filter));
}

/** The line Studio shows for a replayed schedule with a row filter ("" when it has none). */
export function studioReplayFilterLine(filter: ScheduleRowFilter | null | undefined): string {
  const text = describeScheduleRowFilter(filter);
  return text
    ? `Only rows where ${text} — this schedule's row filter. Validate checks with it, and every run applies it.`
    : "";
}
