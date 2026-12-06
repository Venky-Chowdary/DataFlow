/**
 * The Gate-8 payload shape and the pure verdict helpers over it.
 *
 * These live apart from the card so the card module exports a component and
 * nothing else — a module mixing the two cannot Fast Refresh, and a stale
 * hot update of the card used to take Transfer Studio down.
 */
import type { Gate8ReconciliationPayload } from "../../lib/types";

export type Gate8Reconciliation = Gate8ReconciliationPayload;
export type Gate8Identity = NonNullable<Gate8ReconciliationPayload["identity"]>;
export type Gate8SampleMismatch = NonNullable<
  NonNullable<Gate8ReconciliationPayload["sample_compare"]>["mismatches"]
>[number];

/** Dest was re-read; source digest is the in-process write-pass — not migration_proven. */
export function isGate8WritePassDestReadback(report: Gate8Reconciliation): boolean {
  const assurance = String(report.assurance_level || report.coverage || "").toLowerCase();
  const phase = String(report.phase || "").toLowerCase();
  return assurance === "write_pass_dest_readback" || phase.includes("write_pass");
}

/**
 * Rows were counted but destination cells were never read back (file/object
 * export, skipped read-back). An operational pass — never "Verified".
 */
export function isGate8CellFidelityUnproven(report: Gate8Reconciliation): boolean {
  return report.unproven === true || report.skipped_readback === true;
}

/** True when evidence is writer-ack only — not independent source/target Verified. */
export function isGate8WriterAckOnly(report: Gate8Reconciliation): boolean {
  const phase = String(report.phase || "").toLowerCase();
  if (phase.includes("sample_verified")) return false;
  if (phase.includes("writer_ack")) return true;
  const msg = String(report.message || "").toLowerCase();
  if (/sample-verified|sample verified|key-aligned field/i.test(msg)) return false;
  if (/verified by writer|read-back verifier not available/i.test(msg)) return true;
  if (report.passed && report.source_checksum && !report.target_checksum) {
    // Keyed sample proof upgrades writer-ack when present.
    const compared = Number(report.sample_compare?.compared ?? 0);
    if (compared > 0 && report.sample_compare?.passed !== false) return false;
    return true;
  }
  return false;
}

/** True when evidence is keyed sample read-back (SaaS / Kafka reverse-ETL class). */
export function isGate8SampleVerified(report: Gate8Reconciliation): boolean {
  const phase = String(report.phase || "").toLowerCase();
  if (phase.includes("sample_verified")) return true;
  if (String(report.coverage || "").toLowerCase() === "sample") return true;
  const msg = String(report.message || "").toLowerCase();
  if (/sample-verified|sample verified/i.test(msg)) return true;
  const compared = Number(report.sample_compare?.compared ?? 0);
  const sampleOk = Boolean(
    report.passed
    && compared > 0
    && report.sample_compare?.passed !== false,
  );
  if (!sampleOk) return false;
  // No independent dest digest — sample is the only proof.
  if (!String(report.target_checksum || "").trim()) return true;
  // Whole-table digests diverge — sample authority, not population proof.
  const src = String(report.source_checksum || "").trim();
  const tgt = String(report.target_checksum || "").trim();
  if (src && tgt && src !== tgt) return true;
  return false;
}

/** True when evidence is pre-write only — never show Verified / match claims. */
export function isGate8PreWriteSimulation(report: Gate8Reconciliation): boolean {
  // Writer-ack is post-write limited proof — not a pre-write simulation.
  if (isGate8WriterAckOnly(report)) return false;
  if (report.preview === true || report.post_write_pending === true) return true;
  if (String(report.phase || "").toLowerCase().includes("pre_write")) return true;
  if (String(report.phase || "").toLowerCase().includes("post_write_pending")) return true;
  const hasChecksums = Boolean(report.source_checksum && report.target_checksum);
  const destRows = Number(report.target_rows ?? 0);
  const msg = String(report.message || "").toLowerCase();
  // Writer digest alone (or duplicated into both sides) is not independent proof.
  if (/writer checksum|still pending|may still be loading|compare still pending/i.test(msg)) {
    return true;
  }
  if (
    hasChecksums
    && report.source_checksum === report.target_checksum
    && !report.sample_compare
    && /writer|pending|loading/i.test(msg)
  ) {
    return true;
  }
  if (!hasChecksums && (destRows === 0 || /after (transfer )?execution|pre-write|pending/i.test(msg))) {
    return true;
  }
  return false;
}

/** True when Gate-8 closed on dest-before delta, not comparable whole-table hashes. */
export function isGate8AppendDelta(report: Gate8Reconciliation | null | undefined): boolean {
  if (!report) return false;
  const scope = String(report.checksum_scope || "").toLowerCase();
  if (scope === "whole_table_not_comparable") return true;
  const coverage = String(report.coverage || report.assurance_level || "").toLowerCase();
  const phase = String(report.phase || "").toLowerCase();
  const hashesDiverge = Boolean(
    report.source_checksum
    && report.target_checksum
    && report.source_checksum !== report.target_checksum,
  );
  // coverage/phase row_count alone is not enough — overwrite conservation
  // fixtures reuse that phase. Incomparable hashes + dest-before scope is.
  return (
    (coverage === "row_count" || phase.includes("post_write_row_count"))
    && hashesDiverge
    && report.checksum_match !== true
  );
}

/** True when dest was re-read WHERE pk IN (written keys) — batch proof, not whole-table. */
export function isGate8KeyedBatch(report: Gate8Reconciliation | null | undefined): boolean {
  if (!report) return false;
  return String(report.checksum_scope || "").toLowerCase() === "written_batch_keys";
}

/** True when the job digest is the last table of a multi-table run. */
export function isGate8LastStream(report: Gate8Reconciliation | null | undefined): boolean {
  if (!report) return false;
  return String(report.checksum_scope || "").toLowerCase() === "last_stream";
}

const NARROW_GATE8_SCOPES = new Set([
  "whole_table_not_comparable",
  "written_batch_keys",
  "cdc_source_image_count",
  "no_op_destination_unchanged",
  "last_stream",
]);

/** Sum stored per-stream dest COUNT(*) values. ``true`` is not a count. */
export function jobDestCountFromStreams(streams: unknown): number | undefined {
  if (!Array.isArray(streams) || streams.length === 0) return undefined;
  let sum = 0;
  let measured = 0;
  for (const row of streams) {
    if (!row || typeof row !== "object") return undefined;
    const ledger = (row as { row_accounting?: { dest_count?: unknown } }).row_accounting;
    const count = ledger?.dest_count;
    if (typeof count !== "number" || !Number.isInteger(count) || count < 0) return undefined;
    sum += count;
    measured += 1;
  }
  return measured === streams.length ? sum : undefined;
}

/**
 * Present a stored multi-table Gate-8 report.
 *
 * New runs already carry ``checksum_scope: last_stream`` from
 * ``qualify_multi_stream_reconciliation``. Jobs written before that stamp
 * still say the last table's digest proved the whole transfer. This only
 * relabels that stored report for display. It does not recompute a checksum.
 */
export function presentMultiStreamGate8<T extends Gate8Reconciliation>(
  report: T | null | undefined,
  summary: { multi_stream?: unknown; streams?: unknown } | null | undefined,
): T | null | undefined {
  if (!report || !summary || summary.multi_stream !== true) return report;
  const streams = Array.isArray(summary.streams) ? summary.streams : [];
  if (streams.length < 2) return report;
  const scope = String(report.checksum_scope || "").toLowerCase();
  if (NARROW_GATE8_SCOPES.has(scope)) return report;
  const assurance = String(report.assurance_level || "").toLowerCase();
  const coverage = String(report.coverage || "").toLowerCase();
  const message = String(report.message || "").trim();
  const rows = report.source_rows ?? report.target_rows;
  const rowLabel = rows == null ? "the last stream" : `${rows} rows`;
  const honest = /not the whole job/i.test(message)
    ? message
    : /^row fidelity verified/i.test(message)
      ? `Checksum matches the last stream (${rowLabel}). This digest is not the ${streams.length}-stream job.`
      : `${message} This digest is not the whole job.`.trim();
  const jobDest = typeof report.job_dest_count === "number" && Number.isInteger(report.job_dest_count)
    ? report.job_dest_count
    : jobDestCountFromStreams(streams);
  return {
    ...report,
    checksum_scope: "last_stream",
    migration_proven: false,
    assurance_level: assurance === "full_checksum" ? "per_stream_checksum" : report.assurance_level,
    coverage: coverage === "full_checksum" ? "per_stream_checksum" : report.coverage,
    message: honest,
    ...(jobDest != null ? { job_dest_count: jobDest } : {}),
  };
}

/**
 * May the append delta be called verified? Not when Gate-8 failed, not when the
 * watermark boundary check (D335) could not be measured, not when the route
 * accepted possible boundary duplicates, and not when a peer at the watermark was
 * left out unverified (MED-D) — the API message says "Append row count matched
 * (not a verdict)" then, and the UI must agree.
 */
export function isGate8AppendDeltaVerified(report: Gate8Reconciliation | null | undefined): boolean {
  if (!report || !isGate8AppendDelta(report) || report.passed === false) return false;
  const boundary = (report as { boundary_check?: { status?: unknown } }).boundary_check;
  const status = String(boundary?.status ?? "").toLowerCase();
  // Unmeasured, possible duplicates accepted for the route, or a peer left out
  // as an earlier copy that is not proven equal to it (unverified): never "verified".
  return status !== "unmeasured" && status !== "accepted" && status !== "unverified";
}

/** Dest-before identity for Full Append / keyed extra dest. Display-only — never recompute conservation. */
export function gate8AppendIdentity(report: Gate8Reconciliation): {
  destBefore: number | null;
  destAfter: number;
  written: number | null;
  expected: number;
  deltaOk: boolean | null;
} {
  const destAfter = Number(report.target_rows ?? 0);
  const destBeforeRaw = report.target_rows_before;
  const destBefore =
    destBeforeRaw != null && Number.isFinite(Number(destBeforeRaw))
      ? Number(destBeforeRaw)
      : null;
  const heldOut = Math.max(
    Number(report.rejected_rows ?? 0) - Number(report.coerced_null_rows ?? 0),
    0,
  );
  const expected = Math.max(
    Number(report.source_rows ?? 0) - heldOut - Number(report.rows_skipped ?? 0),
    0,
  );
  const written = destBefore != null ? destAfter - destBefore : null;
  return {
    destBefore,
    destAfter,
    written,
    expected,
    deltaOk: written != null ? written === expected : null,
  };
}

export type Gate8StatusView = {
  label: string;
  tone: "ok" | "warn" | "danger" | "muted";
  /**
   * Independent full-checksum post-write proof (source↔dest digests match).
   * Sample-verified / writer-ack / pre-write must keep this false — never invent
   * population proof from a keyed sample.
   */
  fullPass: boolean;
};

/** Shared operator label for Gate-8 — never call writer-ack / pre-write “Passed”. */
/**
 * True when the engine compared values but could not prove row identity
 * (no primary key, or null/duplicate keys). Positional matches are not
 * keyed fidelity proof and must never render as a clean pass.
 */
export function isGate8IdentityUnproven(report: Gate8Reconciliation): boolean {
  const mode = String(report.verification_mode || "").toLowerCase();
  if (mode === "unproven_identity" || mode === "positional_only") return true;
  if (report.identity && report.identity.proven === false) return true;
  const alignment = String(report.sample_compare?.alignment || "").toLowerCase();
  if (alignment === "unproven_identity" || alignment === "positional_only") return true;
  // Declined: the engine refused to pair rows it could not identify. The rows
  // may be perfect and the sample still proved nothing, so this must read as
  // unproven rather than as a clean pass.
  if (alignment === "declined") return true;
  return Boolean(report.sample_compare?.identity_warning);
}

/** Why a read-back sample was not compared, in the operator's terms. */
export function gate8SampleDeclinedReason(report: Gate8Reconciliation): string {
  const alignment = String(report.sample_compare?.alignment || "").toLowerCase();
  if (alignment !== "declined") return "";
  return String(report.sample_compare?.reason || "").trim()
    || "No identity key to align the read-back sample against the source.";
}

/**
 * True when the digest covers the whole transfer. CDC source-image fingerprints,
 * keyed batches and last-stream digests are narrower — never "full checksum".
 */
export function isGate8WholeTableScope(report: { checksum_scope?: unknown } | null | undefined): boolean {
  return ["", "whole_table", "verify_time_population_digest"].includes(
    String(report?.checksum_scope || "").toLowerCase(),
  );
}

export function isGate8FullChecksumProof(report: Gate8Reconciliation): boolean {
  const source = String(report.source_checksum || "").trim();
  const target = String(report.target_checksum || "").trim();
  return report.passed === true && Boolean(source) && source === target
    && report.checksum_match !== false
    && ["", "full_checksum"].includes(String(report.coverage || "").toLowerCase())
    && isGate8WholeTableScope(report)
    && report.source_checksum_provenance === "independent_source_reread"
    && !isGate8IdentityUnproven(report) && !isGate8CellFidelityUnproven(report)
    && !isGate8PreWriteSimulation(report) && !isGate8WriterAckOnly(report)
    && !isGate8SampleVerified(report) && !isGate8WritePassDestReadback(report);
}

export function classifyGate8Status(
  report: Gate8Reconciliation | null | undefined,
): Gate8StatusView {
  if (!report) {
    return { label: "Pending", tone: "muted", fullPass: false };
  }
  if (report.passed === false) {
    return { label: "Failed", tone: "danger", fullPass: false };
  }
  if (isGate8WriterAckOnly(report)) {
    return { label: "Writer ack", tone: "warn", fullPass: false };
  }
  if (isGate8WritePassDestReadback(report)) {
    return { label: "Write-pass + dest read-back", tone: "warn", fullPass: false };
  }
  if (isGate8LastStream(report) && report.passed === true) {
    return { label: "Last stream checksum", tone: "warn", fullPass: false };
  }
  if (
    isGate8FullChecksumProof(report)
  ) {
    return { label: "Independent re-read", tone: "ok", fullPass: true };
  }
  // A positional / unproven-identity compare is not keyed fidelity proof —
  // labelling it "Passed" is the false-proof the engine explicitly refuses.
  if (isGate8IdentityUnproven(report)) {
    return { label: "Unproven identity", tone: "warn", fullPass: false };
  }
  if (isGate8SampleVerified(report)) {
    // Sample ≠ population — never green "ok" (Enterprise GA honesty).
    return { label: "Sample verified", tone: "warn", fullPass: false };
  }
  if (isGate8KeyedBatch(report) && report.passed === true) {
    return { label: "Batch verified", tone: "warn", fullPass: false };
  }
  if (isGate8AppendDelta(report)) {
    return { label: "Append delta", tone: "warn", fullPass: false };
  }
  // File/object export: API may set passed=true for operational success while
  // unproven/migration_proven=false — never green "Passed" without read-back.
  // Check before pre-write simulation so post-write file exports are not
  // mislabeled as "Pre-write only".
  if (
    report.unproven === true
    || report.skipped_readback === true
  ) {
    return { label: "Unproven (no read-back)", tone: "warn", fullPass: false };
  }
  if (isGate8PreWriteSimulation(report)) {
    return { label: "Pre-write only", tone: "warn", fullPass: false };
  }
  if (report.passed === true) {
    return { label: "Unproven", tone: "warn", fullPass: false };
  }
  return { label: "Pending", tone: "muted", fullPass: false };
}
