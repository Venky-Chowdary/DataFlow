import {
  assumeTimezoneAwaitingZone,
  createNewRisksLockReview,
  isDestSchemaPending,
  isIntentionalOmit,
  mappingRequiresManualApproval,
  mappingRequiresRiskAck,
  type EditableMapping,
} from "./mapping";

export type ColumnFilter =
  | "all"
  | "review"
  | "block"
  | "warn"
  | "pii"
  | "new"
  | "ready"
  | "rules"
  /** Map triage: rows that need an individual decision (mapRowState "attention"). */
  | "attention"
  /** Map triage: every other row — approvable in bulk, or already approved. */
  | "clear";

export type ColumnSort = "confidence-asc" | "confidence-desc" | "name-asc" | "name-desc";

export const COLUMN_PAGE_SIZES = [25, 50, 100] as const;
export type ColumnPageSize = (typeof COLUMN_PAGE_SIZES)[number];

export type MappingTier = "ok" | "warn" | "block";

/** True create-new / ADD column — not schema-pending / incomplete dest introspection. */
export function isCreateNewColumn(m: EditableMapping): boolean {
  if (m.assignmentStrategy === "pending_dest_schema") return false;
  if (m.existsInDestination === true) return false;
  if (m.createNew === true) return true;
  if (
    m.assignmentStrategy === "identity_passthrough"
    || m.assignmentStrategy === "create_compatible_new"
  ) {
    return true;
  }
  // Proven missing from a loaded dest schema (ADD column).
  return m.existsInDestination === false;
}

export interface IndexedMapping {
  mapping: EditableMapping;
  index: number;
}

export function mappingTier(
  m: EditableMapping,
  threshold: number,
): MappingTier {
  if (isDestSchemaPending(m)) return "block";
  if (mappingRequiresRiskAck(m) && !m.riskAcknowledged) return "block";
  // Ready / ok ≡ operator-approved only — never invent green from confidence.
  if (m.approved) return "ok";
  if (m.confidence >= threshold - 0.1) return "warn";
  return "block";
}

export function isMappingReady(m: EditableMapping, _threshold: number): boolean {
  if (m.transform === "omit" || m.engineTransform === "omit") {
    return Boolean(m.approved);
  }
  // A zone declaration with no zone in it is not a declaration.
  if (assumeTimezoneAwaitingZone(m)) return false;
  if (mappingRequiresRiskAck(m) && !m.riskAcknowledged) return false;
  // Approve cannot make an unread destination type known.
  if (isDestSchemaPending(m)) return false;
  return Boolean(m.approved);
}

export function needsMappingReview(m: EditableMapping, _threshold: number): boolean {
  // Destination type never read — holds Validate regardless of Approve.
  if (isDestSchemaPending(m)) return true;
  if (assumeTimezoneAwaitingZone(m)) return true;
  // Risk / lossy / specialty — real Issues filter.
  if (mappingRequiresRiskAck(m) && !m.riskAcknowledged) return true;
  // Equivalent create-new / preserve rows need Approve, not "Issues" spam.
  const fid = (m.fidelity || "").toLowerCase();
  if (
    !m.approved
    && (fid === "preserve" || fid === "lossless")
    && !m.typeNarrowing
    && !createNewRisksLockReview(m)
  ) {
    return false;
  }
  return !m.approved;
}

/**
 * Where one Map row stands. The single classifier behind every count on the
 * Map step (header status line, Review, the segmented filter, Approve):
 * - approved: ready for Validate;
 * - attention: needs an individual decision (a Risk Contract, a false-friend
 *   confirmation, a destination type to load, a zone, a destination column);
 * - approvable: the bulk Approve clears it.
 * attention + approvable + approved = every row, so the counts reconcile.
 */
export type MapRowState = "attention" | "approvable" | "approved";

export function mapRowState(m: EditableMapping): MapRowState {
  if (isMappingReady(m, 0)) return "approved";
  if (mappingRequiresManualApproval(m)) return "attention";
  if (assumeTimezoneAwaitingZone(m)) return "attention";
  if (!isIntentionalOmit(m) && !String(m.target || "").trim()) return "attention";
  return "approvable";
}

export interface MapStepCounts {
  total: number;
  /** Rows that write a destination column (omitted rows are not mapped). */
  mapped: number;
  attention: number;
  approvable: number;
  approved: number;
  /** approvable + approved: the "Ready" filter. */
  ready: number;
  /** Destination-side issues (required columns with no source, conflicts). */
  destinationIssues: number;
}

export function mapStepCounts(mappings: EditableMapping[], destinationIssues = 0): MapStepCounts {
  let attention = 0;
  let approvable = 0;
  let approved = 0;
  let mapped = 0;
  for (const m of mappings) {
    const state = mapRowState(m);
    if (state === "attention") attention += 1;
    else if (state === "approvable") approvable += 1;
    else approved += 1;
    if (!isIntentionalOmit(m) && String(m.target || "").trim()) mapped += 1;
  }
  return {
    total: mappings.length,
    mapped,
    attention,
    approvable,
    approved,
    ready: approvable + approved,
    destinationIssues,
  };
}

export function countByFilter(
  mappings: EditableMapping[],
  threshold: number,
): Record<ColumnFilter, number> {
  const counts: Record<ColumnFilter, number> = {
    all: mappings.length,
    review: 0,
    block: 0,
    warn: 0,
    pii: 0,
    new: 0,
    ready: 0,
    rules: 0,
    attention: 0,
    clear: 0,
  };

  for (const m of mappings) {
    const tier = mappingTier(m, threshold);
    if (needsMappingReview(m, threshold)) counts.review += 1;
    if (tier === "block") counts.block += 1;
    if (tier === "warn") counts.warn += 1;
    if (m.isPii) counts.pii += 1;
    if (isCreateNewColumn(m)) counts.new += 1;
    if (isMappingReady(m, threshold)) counts.ready += 1;
    if (m.businessRule) counts.rules += 1;
    if (mapRowState(m) === "attention") counts.attention += 1;
    else counts.clear += 1;
  }

  return counts;
}

function matchesSearch(m: EditableMapping, query: string): boolean {
  const q = query.trim().toLowerCase();
  if (!q) return true;
  return (
    m.source.toLowerCase().includes(q)
    || m.target.toLowerCase().includes(q)
    || (m.inferredType ?? "").toLowerCase().includes(q)
    || (m.reason ?? "").toLowerCase().includes(q)
    || (m.sample ?? "").toLowerCase().includes(q)
    || (m.businessRule?.text ?? "").toLowerCase().includes(q)
    || (m.businessRule?.kindLabel ?? "").toLowerCase().includes(q)
  );
}

function matchesFilter(
  m: EditableMapping,
  filter: ColumnFilter,
  threshold: number,
): boolean {
  if (filter === "all") return true;
  if (filter === "review") return needsMappingReview(m, threshold);
  if (filter === "block") return mappingTier(m, threshold) === "block";
  if (filter === "warn") return mappingTier(m, threshold) === "warn";
  if (filter === "pii") return Boolean(m.isPii);
  if (filter === "new") return isCreateNewColumn(m);
  if (filter === "ready") return isMappingReady(m, threshold);
  if (filter === "rules") return Boolean(m.businessRule);
  if (filter === "attention") return mapRowState(m) === "attention";
  if (filter === "clear") return mapRowState(m) !== "attention";
  return true;
}

function sortMappings(items: IndexedMapping[], sort: ColumnSort): IndexedMapping[] {
  const next = [...items];
  next.sort((a, b) => {
    if (sort === "name-asc") return a.mapping.source.localeCompare(b.mapping.source);
    if (sort === "name-desc") return b.mapping.source.localeCompare(a.mapping.source);
    if (sort === "confidence-asc") return a.mapping.confidence - b.mapping.confidence;
    return b.mapping.confidence - a.mapping.confidence;
  });
  return next;
}

export function filterMappings(
  mappings: EditableMapping[],
  options: {
    search: string;
    filter: ColumnFilter;
    sort: ColumnSort;
    threshold: number;
  },
): IndexedMapping[] {
  const indexed = mappings.map((mapping, index) => ({ mapping, index }));
  const filtered = indexed.filter(
    ({ mapping }) =>
      matchesSearch(mapping, options.search)
      && matchesFilter(mapping, options.filter, options.threshold),
  );
  return sortMappings(filtered, options.sort);
}

export function paginateMappings<T>(items: T[], page: number, pageSize: number): T[] {
  const start = (page - 1) * pageSize;
  return items.slice(start, start + pageSize);
}

export function totalPages(count: number, pageSize: number): number {
  return Math.max(1, Math.ceil(count / pageSize));
}

export type AttentionKind = "critical" | "review" | "pii" | "warn";

export interface AttentionItem {
  mapping: EditableMapping;
  index: number;
  kind: AttentionKind;
  tier: MappingTier;
}

/** Columns that need human attention — for the intelligence rail. */
export function attentionMappings(
  mappings: EditableMapping[],
  threshold: number,
  limit = 50,
): AttentionItem[] {
  const items: AttentionItem[] = [];
  mappings.forEach((mapping, index) => {
    const tier = mappingTier(mapping, threshold);
    const review = needsMappingReview(mapping, threshold);
    if (mapping.isPii) {
      items.push({ mapping, index, kind: "pii", tier });
    } else if (tier === "block") {
      items.push({ mapping, index, kind: "critical", tier });
    } else if (review) {
      items.push({ mapping, index, kind: "review", tier });
    } else if (tier === "warn") {
      items.push({ mapping, index, kind: "warn", tier });
    }
  });
  items.sort((a, b) => a.mapping.confidence - b.mapping.confidence);
  return items.slice(0, limit);
}
