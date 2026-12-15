/**
 * The number on screen is the server's `job.trust`.
 * Until that arrives the surface says Pending and does not grade the job.
 */

export type JobTrustFactor = {
  id: string;
  label: string;
  score: number | null;
  weight: number;
  note: string;
  present?: boolean;
};

export type JobTrustScore = {
  score: number;
  grade: string;
  tone: "ok" | "warn" | "danger" | "muted" | string;
  confidence: "high" | "medium" | "low" | string;
  factors: JobTrustFactor[];
  next_action: { code: string; label: string; detail: string };
  lease_conflict?: boolean;
  cursor_gap?: boolean;
  source_ha_role?: string | null;
};

type TrustJobInput = {
  trust?: JobTrustScore | null;
};

export const CDC_GAP_ERROR_CODES = [
  "cdc_cursor_gap",
  "cdc_lsn_gap",
  "cdc_scn_gap",
  "cdc_binlog_gap",
  "cdc_slot_gap",
  "cdc_ct_gap",
  "cdc_oplog_gap",
] as const;

export function isCdcGapErrorCode(code?: string | null): boolean {
  return Boolean(code && (CDC_GAP_ERROR_CODES as readonly string[]).includes(String(code)));
}

export function snapshotModeRecoversGap(mode?: string | null): boolean {
  const m = String(mode || "").trim().toLowerCase().replace(/-/g, "_");
  return m === "when_needed" || m === "always" || m === "initial_only";
}

/** Shown until the job detail or the stream frame carries `trust`. */
export function pendingJobTrust(): JobTrustScore {
  const note = "Waiting for the server trust score.";
  return {
    score: 0,
    grade: "pending",
    tone: "muted",
    confidence: "low",
    factors: [
      { id: "completeness", label: "Completeness", score: null, weight: 0.25, note, present: false },
      { id: "quarantine", label: "Quarantine", score: null, weight: 0.25, note, present: false },
      { id: "coercion", label: "Coercion", score: null, weight: 0.1, note, present: false },
      { id: "reconcile", label: "Reconcile", score: null, weight: 0.3, note, present: false },
      { id: "freshness", label: "Freshness", score: null, weight: 0.1, note, present: false },
    ],
    next_action: {
      code: "pending",
      label: "Trust score pending",
      detail: "The score shown here is the one the server computed for this job.",
    },
  };
}

export function isPendingJobTrust(trust: { grade?: string | null } | null | undefined): boolean {
  return trust?.grade === "pending";
}

/** The score on screen. Only the server's `job.trust`. Otherwise pending. */
export function presentedJobTrust(job: TrustJobInput | null | undefined): JobTrustScore {
  const served = job && typeof job === "object" ? job.trust : undefined;
  if (
    served
    && typeof served.score === "number"
    && typeof served.grade === "string"
    && served.grade !== "pending"
    && served.next_action
  ) {
    return served;
  }
  return pendingJobTrust();
}
