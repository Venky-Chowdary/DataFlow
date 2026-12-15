import { loadMethodLabel } from "../../lib/loadMethod";
import { useEffect, useMemo, useState } from "react";
import { DtIcon } from "../DtIcon";
import { ConnectorIcon } from "../../app/brand-icons";
import { CopyIdChip } from "../ui/CopyIdChip";
import { readJobEventLog } from "../../lib/jobEventLog";
import { useActiveData } from "../../lib/DataContext";
import type { Gate8ReconciliationPayload, JobProgress, LoadHistoryReport, TransferResult } from "../../lib/types";
import { LiveEventLog } from "../ui/LiveEventLog";
import { LoadHistoryPanel } from "./LoadHistoryPanel";
import { NotificationDeliveryStrip } from "./NotificationDeliveryStrip";
import { QuarantinePanel } from "./QuarantinePanel";
import { downloadJobExport, fetchJob, type RepairMapping } from "../../lib/api";
import { exportDownloadTarget, exportRetentionNote } from "../../lib/jobExportDownload";
import { Gate8ProofCard } from "./Gate8ProofCard";
import { classifyGate8Status, gate8AppendIdentity, isGate8AppendDelta, isGate8KeyedBatch, isGate8LastStream, presentMultiStreamGate8, type Gate8Reconciliation } from "./gate8Status";
import { JobTrustScoreCard } from "./JobTrustScoreCard";
import { RunCheckSummary, runCheckRows } from "./RunCheckSummary";
import { readGate8Population } from "../../lib/gate8Population";
import { ConservationLedgerCard } from "./ConservationLedgerCard";
import { conservationCompleteCopy, destHeadline, readConservationLedger, writerAckDisagrees, writerHeadline } from "../../lib/conservationLedger";
import { formatStreamNames, presentStoredEventLog, presentStoredExplanation, readJobStreamNames, readJobStreams, readRejectedRows, type JobEvidenceCarrier } from "../../lib/jobEvidence";
import { StreamHealthTable } from "../jobs/StreamHealthTable";
import { IdentityAlignmentNote } from "../jobs/IdentityAlignmentNote";
import { RunCarryNotes } from "../jobs/RunCarryNotes";
import { SchemaFidelityNotes } from "../jobs/SchemaFidelityNotes";
import { CdcCursorGapPanel } from "./CdcCursorGapPanel";
import { CdcRetentionPanel } from "./CdcRetentionPanel";
import { isCdcGapErrorCode } from "../../lib/jobTrustScore";
import { MappingProofDrawer, type MappingProof } from "../MappingProofDrawer";
import { ConnectionReuseCard } from "./ConnectionReuseCard";
import { PhaseProfileCard } from "./PhaseProfileCard";
import { formatSeconds } from "../../lib/phaseProfile";
import { ReplaySafetyCard } from "./ReplaySafetyCard";
import { TransformationsCard } from "./TransformationsCard";
import { hashForScreen } from "../../lib/appNavigation";
import { cdcDeliveryResultCopy } from "../../lib/cdcExactlyOnce";
import { DEST_SCALE_PADDING_HONESTY } from "../../lib/decimalScaleHonesty";
import { EmbeddingUsageSummary } from "./EmbeddingUsageSummary";

function asMappingProof(raw: unknown): MappingProof | null {
  if (!raw || typeof raw !== "object") return null;
  const proof = raw as MappingProof;
  if (!Array.isArray(proof.mappings) || proof.mappings.length === 0) return null;
  return proof;
}

interface TransferResultDashboardProps {
  result: TransferResult;
  sourceLabel?: string;
  sourceType?: string;
  destLabel?: string;
  destType?: string;
  /** Optional Studio-session proof; falls back to result.mapping_proof. */
  mappingProof?: MappingProof | null;
  onNewTransfer?: () => void;
  onViewJobs?: () => void;
  onSchedule?: () => void;
  /** Jump back to Validate so Fix bad data (Strip / Quarantine) stays reachable from Run. */
  onOpenValidate?: () => void;
  /** Resume from durable checkpoint (same API as Jobs). */
  onResume?: () => void;
  /** Open child job after quarantine replay (Theater / Jobs). */
  onOpenChildJob?: (jobId: string) => void;
  /** Map / Validate repair mappings for quarantine propose/apply. */
  repairMappings?: RepairMapping[];
  /** Persist approved repair transforms into Studio before re-validate. */
  onRepairMappingsApplied?: (mappings: RepairMapping[]) => void;
  /** When true, omit internal action bar — parent renders shared wizard footer. */
  hideActions?: boolean;
}

function fmt(value: string | number | undefined): string | null {
  if (value === undefined || value === null || value === "") return null;
  return typeof value === "number" ? value.toLocaleString() : String(value);
}

function MetricCell({
  value,
  label,
  tone,
  title,
}: {
  value: string;
  label: string;
  tone?: "warn" | "ok" | "danger";
  title?: string;
}) {
  return (
    <div
      className={`df2-result-metric${tone ? ` is-${tone}` : ""}`}
      title={title}
    >
      <strong>{value}</strong>
      <span>{label}</span>
    </div>
  );
}

export function TransferResultDashboard({
  result,
  sourceLabel = "Source",
  sourceType = "file",
  destLabel = "Destination",
  destType = "database",
  mappingProof: mappingProofProp = null,
  onNewTransfer,
  onViewJobs,
  onSchedule,
  onOpenValidate,
  onResume,
  onOpenChildJob,
  repairMappings = [],
  onRepairMappingsApplied,
  hideActions = false,
}: TransferResultDashboardProps) {
  const { setActiveData } = useActiveData();
  const [proofOpen, setProofOpen] = useState(false);
  const [detailTrust, setDetailTrust] = useState<NonNullable<JobProgress["trust"]> | null>(null);
  useEffect(() => {
    const id = String(result.job_id || "").trim();
    setDetailTrust(null);
    if (!id) return;
    let cancelled = false;
    void fetchJob(id)
      .then((job) => {
        if (cancelled) return;
        const trust = job.trust;
        if (trust && typeof trust.score === "number" && trust.grade && trust.next_action) {
          setDetailTrust(trust);
        }
      })
      .catch(() => {
        if (!cancelled) setDetailTrust(null);
      });
    return () => {
      cancelled = true;
    };
  }, [result.job_id]);
  const servedTrust = detailTrust
    ?? (result.trust && typeof result.trust.score === "number" && result.trust.grade && result.trust.next_action
      ? result.trust
      : null);
  const [exportBusy, setExportBusy] = useState(false);
  const [exportError, setExportError] = useState("");
  const exportTarget = exportDownloadTarget(result);
  const exportNote = exportRetentionNote(result.destination_summary as { storage?: unknown; expires_at?: unknown } | undefined);
  const startJobExportDownload = async (jobId: string) => {
    setExportBusy(true);
    setExportError("");
    try {
      await downloadJobExport(jobId);
    } catch (e) {
      setExportError(e instanceof Error ? e.message : String(e));
    } finally {
      setExportBusy(false);
    }
  };
  const resolvedProof = asMappingProof(mappingProofProp) || asMappingProof(result.mapping_proof);
  const ds = result.destination_summary;
  const streamHealth = readJobStreams(result);
  const streamNames = readJobStreamNames(result);
  const multiStream = streamNames.length >= 2;
  const rec = result.records_transferred ?? 0;
  const errDetails = (result.error_details || {}) as Record<string, unknown>;
  // The same reader as the job page: a summary stamped 0 must not hide the
  // rows Gate-8 or the conservation ledger held out (QA browser 4).
  const rejected = Math.max(
    readRejectedRows({
      destination_summary: ds as JobEvidenceCarrier["destination_summary"],
      reconciliation: result.reconciliation,
      row_accounting: result.row_accounting,
    }),
    Number(errDetails.quarantine_row_count ?? 0) || 0,
  );
  const issueFindings = Number(errDetails.quarantine_issue_count ?? 0);
  const coercedNull = ds?.coerced_null_rows ?? result.reconciliation?.coerced_null_rows ?? 0;
  const droppedRows = Math.max(rejected - coercedNull, 0);
  const hasIntegrityLoss = result.success && (rejected > 0 || coercedNull > 0);
  const showQuarantine = Boolean(result.job_id) && (!result.success || hasIntegrityLoss || rejected > 0 || issueFindings > 0);
  const sourceRows = result.reconciliation?.source_rows;
  const destMetric = destHeadline({
    status: result.success ? "completed" : "failed",
    records_processed: rec,
    records_transferred: rec,
    row_accounting: result.row_accounting,
  });
  const writerMetric = writerHeadline({
    status: result.success ? "completed" : "failed",
    records_processed: rec,
    records_transferred: rec,
    row_accounting: result.row_accounting,
  });
  const ackDisagrees = writerAckDisagrees(result);
  // Never infer Gate-8 Passed from job success alone — and never call writer-ack “Passed”.
  const gate8Report = presentMultiStreamGate8(
    result.reconciliation as Gate8Reconciliation | undefined,
    result.destination_summary,
  );
  const gate8 = classifyGate8Status(gate8Report);
  const reconcileLabel = gate8.label;
  const reconcileTone =
    gate8.tone === "ok" ? "ok" : gate8.tone === "danger" ? "danger" : gate8.tone === "warn" ? "warn" : undefined;
  const throughput = result.records_per_second ?? ds?.records_per_second;
  const checksum = fmt(ds?.checksum) || fmt(result.reconciliation?.target_checksum);
  const activeRoute = multiStream
    ? `${formatStreamNames(streamNames)} → ${ds?.database || ds?.schema || destLabel}`
    : `${sourceLabel} → ${destLabel}`;

  const eventLog = useMemo(() => {
    const raw = result.event_log?.length
      ? result.event_log
      : result.job_id
        ? readJobEventLog(result.job_id)
        : [];
    return presentStoredEventLog(raw, result);
  }, [result]);

  useEffect(() => {
    if (!result.job_id) return;
    setActiveData((prev) => ({
      name: prev?.name || sourceLabel,
      filename: prev?.filename,
      columns: prev?.columns || [],
      row_count: rec || prev?.row_count || 0,
      samples: prev?.samples,
      schema: prev?.schema,
      preflight_run_id: prev?.preflight_run_id,
      job_id: result.job_id,
      validation_status: result.success ? (hasIntegrityLoss ? "completed_with_quarantine" : "completed") : "failed",
      route: activeRoute,
      blockers: result.error ? [result.error] : prev?.blockers,
    }));
  }, [activeRoute, hasIntegrityLoss, rec, result.error, result.job_id, result.success, setActiveData, sourceLabel]);

  const destinationLine = multiStream
    ? `${[ds?.schema || ds?.database || "destination", formatStreamNames(streamNames)].filter(Boolean).join(" · ")}`
    : ds?.table ? `${ds.schema || ds.database || "default"}.${ds.table}` :
    ds?.collection ? [ds.database, ds.collection].filter(Boolean).join(".") :
    ds?.database ? ds.database :
    ds?.dataset ? ds.dataset :
    ds?.filename ? ds.filename :
    result.destination?.filename ? result.destination.filename :
    result.destination?.path ? result.destination.path :
    result.destination?.database || result.destination?.collection || "Destination";

  const destinationPath =
    ds?.table ? [ds.type || destType, ds.database, ds.schema].filter((p) => fmt(p as string | undefined)).join(" · ") :
    ds?.collection ? `${ds.type || destType} · ${[ds.database, ds.collection].filter(Boolean).join(".")}` :
    ds?.filename ? `${result.destination?.format || destType} · ${ds.filename}` :
    result.destination?.path ? `${result.destination?.format || destType} · ${result.destination.path}` :
    result.destination?.filename ? `${result.destination?.format || destType} · ${result.destination.filename}` :
    result.destination?.database ? `${destType} · ${result.destination.database}` :
    destType;

  const outcomeTone = !result.success ? "error" : hasIntegrityLoss ? "warn" : "success";
  const badgeClass =
    !result.success ? "df2-badge-error" : hasIntegrityLoss ? "df2-badge-warn" : "df2-badge-live";
  const badgeIcon = !result.success ? "x" : hasIntegrityLoss ? "alert" : "check";
  const badgeLabel = !result.success
    ? "Transfer failed"
    : hasIntegrityLoss
      ? "Completed with quarantine"
      : "Transfer complete";
  const title = !result.success
    ? "Transfer could not complete"
    : hasIntegrityLoss
      ? "Data transferred — not full fidelity"
      : "Data transferred";
  const destPhrase = conservationCompleteCopy(result, { quarantine: hasIntegrityLoss });
  const subtitle = !result.success
    ? "Review failure details and bad-data findings below, then fix on Validate or Map."
    : hasIntegrityLoss
      ? destPhrase
      : destMetric.measured && gate8.fullPass
        ? `${destPhrase} and reconciled`
        : destMetric.measured
          ? `${destPhrase} — Gate-8 ${gate8.label.toLowerCase()}`
          : `${writerMetric.value} writer-acked — independent dest COUNT(*) still pending`;

  const metaChips: Array<{ label: string; value: string; tone?: "warn" | "ok"; title?: string }> = [];
  if (ds?.load_method) {
    metaChips.push({ label: "Load", value: loadMethodLabel(String(ds.load_method)) });
  }
  if (ds?.type === "pgvector" || ds?.type === "qdrant" || ds?.type === "weaviate" || ds?.type === "pinecone" || ds?.type === "milvus") {
    metaChips.push({
      label: "Vector",
      value: String(ds.table || ds.collection || "collection"),
      title: "Embedded chunks upserted (at-least-once)",
    });
  }
  if (ds?.chunk_size != null && Number(ds.chunk_size) > 0) {
    metaChips.push({ label: "Batch", value: Number(ds.chunk_size).toLocaleString() });
  }
  if (sourceRows != null && sourceRows > 0 && sourceRows !== rec) {
    metaChips.push({
      label: multiStream || isGate8LastStream(gate8Report) ? "Last stream source" : "Source rows",
      value: sourceRows.toLocaleString(),
      tone: multiStream || isGate8LastStream(gate8Report) ? "warn" : undefined,
      title: multiStream || isGate8LastStream(gate8Report)
        ? "Row count of the last table's checksum. The job total is each stream's destination COUNT(*)."
        : undefined,
    });
  }
  if (result.operation) {
    metaChips.push({ label: "Mode", value: result.operation });
  }
  const ledger = readConservationLedger({ row_accounting: result.row_accounting });
  if (ledger && ledger.rows_source_filtered > 0) {
    metaChips.push({
      label: "Filtered on read",
      value: ledger.rows_source_filtered.toLocaleString(),
      title: "Rows the declared source filter removed on the read — counted, and absent from the destination by instruction, not quarantined.",
    });
  }
  if (ledger && ledger.rows_shaped_out > 0) {
    metaChips.push({
      label: "Removed by transform",
      value: ledger.rows_shaped_out.toLocaleString(),
      title: "Rows the approved pre-load transform removed on the read. Removal is not quarantine — no cell was found unfit.",
    });
  }
  if (ledger && ledger.shape_recipe_hash) {
    metaChips.push({
      label: "Transform recipe",
      value: ledger.shape_recipe_hash,
      title: "Identity of the pre-load transform recipe this run executed — the same recipe Validate approved.",
    });
  }
  if (ds?.error_policy) {
    metaChips.push({ label: "Policy", value: ds.error_policy });
  }
  const stagingTable = typeof ds?.staging_table === "string" ? ds.staging_table : "";
  const stagedRows = Number(ds?.staged_rows ?? 0);
  const promotedRows = Number(ds?.promoted_rows ?? 0);
  if (stagingTable) {
    metaChips.push({
      label: "Staging",
      value: stagingTable,
      title: `Pre-ingestion: ${stagedRows.toLocaleString()} staged · ${promotedRows.toLocaleString()} promoted to primary`,
    });
    if (promotedRows > 0 || stagedRows > 0) {
      metaChips.push({
        label: "Promoted",
        value: `${promotedRows.toLocaleString()} / ${stagedRows.toLocaleString()}`,
        tone: Number(ds?.rejected_rows ?? 0) > 0 ? "warn" : "ok",
        title: "Clean rows promoted from staging to primary",
      });
    }
  }
  if (isGate8AppendDelta(result.reconciliation as Gate8Reconciliation | undefined)) {
    const id = gate8AppendIdentity(result.reconciliation as Gate8Reconciliation);
    const before = id.destBefore != null ? id.destBefore.toLocaleString() : "—";
    const after = id.destAfter.toLocaleString();
    metaChips.push({
      label: "Dest Δ",
      value: `${before} → ${after}`,
      tone: "warn",
      title: "Append dest COUNT(*) growth this run. Whole-table checksums are not comparable.",
    });
  } else if (checksum && (multiStream || isGate8LastStream(gate8Report))) {
    metaChips.push({
      label: "Last stream checksum",
      value: checksum.slice(0, 12),
      tone: "warn",
      title: checksum,
    });
  } else if (checksum && !isGate8KeyedBatch(result.reconciliation as Gate8Reconciliation | undefined)) {
    metaChips.push({ label: "Checksum", value: checksum.slice(0, 12), title: checksum });
  } else if (isGate8KeyedBatch(result.reconciliation as Gate8Reconciliation | undefined) && checksum) {
    metaChips.push({
      label: "Batch checksum",
      value: checksum.slice(0, 12),
      title: "Written-key digest — extra dest rows outside this batch are not in the proof.",
    });
  }
  if (issueFindings > 0) {
    metaChips.push({
      label: "Findings",
      value: issueFindings.toLocaleString(),
      tone: "warn",
      title: "Cell-level integrity findings from preflight or write",
    });
  }

  const showMore =
    (result.reconciliation?.message && !hasIntegrityLoss)
    || (result.ddl_executed && result.ddl_executed.length > 0)
    || Boolean(result.reconciliation?.source_checksum || result.reconciliation?.target_checksum);

  const failedPhase = String(errDetails.phase || errDetails.failed_phase || "").trim();
  const loadHistory =
    (ds?.load_history_report as LoadHistoryReport | undefined)
    || (errDetails.load_history_report as LoadHistoryReport | undefined);

  return (
    <div className={`df2-result-dashboard is-${outcomeTone}${hasIntegrityLoss ? " is-quarantine" : ""}`}>
      <header className="df2-result-head">
        <div className="df2-result-head-main">
          <span
            className={`df2-badge df2-result-badge ${badgeClass}`}
            title={!result.success ? (result.error || "Transfer failed") : undefined}
          >
            <DtIcon name={badgeIcon} size={12} />
            {badgeLabel}
          </span>
          <div className="df2-result-head-copy">
            <h2 className="df2-result-title">{title}</h2>
            <p className="df2-result-subtitle">{subtitle}</p>
          </div>
          {result.job_id && (
            <div className="df2-result-head-meta">
              <CopyIdChip id={result.job_id} label="Job" compact />
            </div>
          )}
        </div>

        <div className="df2-result-route" aria-label="Transfer route">
          <div className="df2-result-endpoint">
            <ConnectorIcon id={sourceType} size={16} />
            <div>
              <span>{sourceType ? sourceType.toUpperCase() : "Source"}</span>
              <strong title={multiStream ? streamNames.join(", ") : sourceLabel}>
                {multiStream ? formatStreamNames(streamNames) : sourceLabel}
              </strong>
            </div>
          </div>
          <div className="df2-result-arrow" aria-hidden>
            <DtIcon name="arrow-right" size={14} />
          </div>
          <div className="df2-result-endpoint">
            <ConnectorIcon id={destType} size={16} />
            <div>
              <span>{destinationPath}</span>
              <strong title={multiStream ? streamNames.join(", ") : destLabel}>{destinationLine}</strong>
            </div>
          </div>
        </div>
      </header>

      <section className="df2-result-metrics" aria-label="Transfer metrics">
        <MetricCell
          value={destMetric.value}
          label={destMetric.label}
          tone={destMetric.tone === "ok" || destMetric.tone === "warn" || destMetric.tone === "danger" ? destMetric.tone : undefined}
          title={destMetric.title}
        />
        <MetricCell
          value={writerMetric.value}
          label={writerMetric.label}
          tone={ackDisagrees ? "warn" : undefined}
          title={writerMetric.title}
        />
        <MetricCell
          value={droppedRows.toLocaleString()}
          label="Held out"
          tone={droppedRows > 0 ? "warn" : undefined}
          title="Rows held out of the primary table into quarantine — not silently dropped or NULL-invented"
        />
        <MetricCell
          value={coercedNull.toLocaleString()}
          label="Coerced NULL"
          tone={coercedNull > 0 ? "warn" : undefined}
          title="Rows kept with a cell forced to NULL (coerce_null policy only) — ISO→DATETIME normalize is not counted here"
        />
        <MetricCell
          value={reconcileLabel}
          label="Reconcile"
          tone={reconcileTone}
        />
        <MetricCell
          value={throughput != null ? Math.round(Number(throughput)).toLocaleString() : "—"}
          label="Rows / sec"
          title={throughput != null ? `${sourceType} → ${destType} — this job only` : "Throughput not reported for this job"}
        />
      </section>

      {metaChips.length > 0 && (
        <div className="df2-result-meta-row" aria-label="Transfer details">
          {metaChips.map((chip) => (
            <span
              key={`${chip.label}-${chip.value}`}
              className={`df2-result-meta-chip${chip.tone ? ` is-${chip.tone}` : ""}`}
              title={chip.title}
            >
              <em>{chip.label}</em>
              <strong>{chip.value}</strong>
            </span>
          ))}
        </div>
      )}

      <NotificationDeliveryStrip
        notifications={result.notifications}
        className="df2-result-notify"
        compact
      />

      {/* One "How this was checked" section; the full ledger and the Gate-8
          card sit behind its disclosure (lead item 3). Gate-8 runs after the
          write here, so it is told so (afterWrite). */}
      <RunCheckSummary
        rows={runCheckRows({
          reconciliation: (gate8Report ?? result.reconciliation) as Gate8ReconciliationPayload | undefined,
          population: readGate8Population({
            row_accounting: result.row_accounting,
            reconciliation: (gate8Report ?? result.reconciliation) as Gate8ReconciliationPayload | undefined,
          }),
          writerRows: Number((result.row_accounting as { writer_ack?: unknown } | undefined)?.writer_ack) || null,
        })}
        details={(
          <>
            <ConservationLedgerCard
              job={{
                status: result.success
                  ? (rejected > 0 || coercedNull > 0 ? "completed_with_quarantine" : "completed")
                  : "failed",
                records_processed: rec,
                records_transferred: rec,
                row_accounting: result.row_accounting,
              }}
              onOpenValidate={onOpenValidate}
            />
            {(() => {
        const writerChecksum = String(
          ds?.checksum || (ds as Record<string, unknown> | undefined)?.active_checksum || "",
        );
        const serverReconcile = result.reconciliation as Gate8Reconciliation | undefined;
        // Writer checksum alone is not Gate-8 — never invent matching source/target
        // fingerprints that would render as Verified.
        if (!serverReconcile && !writerChecksum) return null;
        const report: Gate8Reconciliation = (serverReconcile ? gate8Report : undefined) || {
          passed: false,
          preview: true,
          phase: "post_write_pending",
          post_write_pending: true,
          message: result.success
            ? "Writer checksum captured — independent Gate-8 source/destination compare still pending"
            : result.error || "Transfer failed before Gate-8 reconcile",
          // Surface writer digest as destination-side evidence only; do not clone it
          // into source_checksum (that falsely looks like a match).
          target_checksum: writerChecksum || undefined,
          rejected_rows: rejected,
          coerced_null_rows: coercedNull,
          source_rows: rec,
          target_rows: Number((ds as Record<string, unknown> | undefined)?.rows_written ?? rec) || rec,
        };
        return (
          <Gate8ProofCard
            report={report}
            explanation={presentStoredExplanation(result.explanation, result)}
            jobId={result.job_id}
            className="df2-result-gate8"
            afterWrite
            onOpenValidate={onOpenValidate}
            onOpenQuarantine={
              showQuarantine
                ? () => document.getElementById("df2-result-quarantine")?.scrollIntoView({ behavior: "smooth" })
                : undefined
            }
          />
        );
      })()}
          </>
        )}
      />

      {streamHealth.length > 0 && (
        <section className="df2-result-streams" aria-label="Per-stream health">
          <h3 className="df2-result-title">Streams</h3>
          <StreamHealthTable streams={streamHealth} />
        </section>
      )}

      <JobTrustScoreCard
        job={servedTrust ? { trust: servedTrust } : {}}
        onOpenValidate={onOpenValidate}
        onResume={onResume}
        onOpenGate8={() => {
          document.querySelector(".df2-run-checks-details")?.setAttribute("open", "");
          document.querySelector(".df2-result-gate8")?.scrollIntoView({ behavior: "smooth", block: "start" });
        }}
        onOpenQuarantine={
          showQuarantine
            ? () => document.getElementById("df2-result-quarantine")?.scrollIntoView({ behavior: "smooth" })
            : undefined
        }
      />

      {resolvedProof && (
        <section className="df2-result-mapping-proof" aria-label="Mapping proof">
          <div>
            <strong>Mapping proof</strong>
            <p className="df2-muted">
              Column match evidence for this run
              {resolvedProof.summary?.mapped_count != null
                ? ` · ${resolvedProof.summary.mapped_count} pairs`
                : ""}
              . Explains mapping decisions — not Gate-8 row fidelity.
            </p>
          </div>
          <div className="df2-result-mapping-proof-actions">
            <button type="button" className="df2-btn df2-btn-sm df2-btn-primary" onClick={() => setProofOpen(true)}>
              <DtIcon name="map" size={14} /> Open mapping proof
            </button>
            {result.job_id && (
              <button
                type="button"
                className="df2-btn df2-btn-sm"
                onClick={() => {
                  const link = `${window.location.origin}${window.location.pathname}${hashForScreen("jobs", {
                    jobId: result.job_id,
                    panel: "mapping-proof",
                  })}`;
                  void navigator.clipboard.writeText(link);
                }}
              >
                <DtIcon name="globe" size={14} /> Copy Jobs deep-link
              </button>
            )}
          </div>
          <MappingProofDrawer
            open={proofOpen}
            onClose={() => setProofOpen(false)}
            proof={resolvedProof}
            sourceLabel={sourceLabel}
            destLabel={destLabel}
          />
        </section>
      )}

      <TransformationsCard report={ds?.transformations} />

      <PhaseProfileCard
        scopeNote={
          multiStream
            ? `Timing is the last stream (${ds?.table || streamNames[streamNames.length - 1]}). A re-read is counted again. These phase rows are not the job total.`
            : null
        }
        profile={ds?.phase_profile}
        engineSeconds={
          ds?.elapsed_seconds != null && Number.isFinite(Number(ds.elapsed_seconds))
            ? Number(ds.elapsed_seconds)
            : null
        }
      />

      <ReplaySafetyCard
        report={ds?.replay_safety}
        scopeNote={
          multiStream
            ? `This verdict is the last stream (${ds?.table || streamNames[streamNames.length - 1]}). It is not a retry guarantee for every table.`
            : null
        }
      />

      <ConnectionReuseCard
        report={ds?.connection_reuse}
        traceId={ds?.trace_id}
        correlationId={ds?.correlation_id}
      />

      {(result.cdc_plugin || result.cdc_delivery || result.cdc_row_filter || result.cdc_shared_reader || result.snapshot_mode || result.watermark || result.cdc_lease_holder || result.source_ha_role) && (
        <section className="df2-result-cdc-strip" aria-label="CDC run summary">
          <header>
            <DtIcon name="live" size={14} />
            <strong>CDC</strong>
            <span>{cdcDeliveryResultCopy({
              cdcDelivery: result.cdc_delivery,
              exactlyOnceActive: Boolean(
                (result as { exactly_once_active?: boolean }).exactly_once_active
                || result.cdc_delivery === "exactly_once",
              ),
              destLsn: (result as { eos_committed_lsn?: string }).eos_committed_lsn,
              fenceEpoch: (result as { eos_fence_epoch?: number }).eos_fence_epoch,
              protocol: (result as { exactly_once_protocol?: string }).exactly_once_protocol,
            })}</span>
          </header>
          <dl>
            {result.cdc_plugin && <div><dt>Plugin</dt><dd>{result.cdc_plugin}</dd></div>}
            {result.cdc_row_filter && (
              <div><dt>Row filter</dt><dd className="df2-mono">{result.cdc_row_filter}</dd></div>
            )}
            {result.snapshot_mode && (
              <div>
                <dt>Snapshot</dt>
                <dd>
                  {result.snapshot_mode}
                  {result.snapshot_plan?.lost_window ? " · lost window (not continuous CDC)" : ""}
                </dd>
              </div>
            )}
            {result.cdc_shared_reader && <div><dt>Topology</dt><dd>Shared log reader</dd></div>}
            {result.source_ha_role && (
              <div>
                <dt>Source HA</dt>
                <dd title={result.source_ha_message || ""}>
                  {result.source_ha_role}
                  {result.source_ha_topology && result.source_ha_topology !== "none"
                    ? ` · ${result.source_ha_topology}`
                    : ""}
                  {result.source_ha_group ? ` · ${result.source_ha_group}` : ""}
                </dd>
              </div>
            )}
            {result.cdc_retention_status && result.cdc_retention_status !== "n_a" && (
              <div>
                <dt>Retention</dt>
                <dd title={result.cdc_retention_message || ""}>{result.cdc_retention_status}</dd>
              </div>
            )}
            {result.cdc_lag_seconds != null && Number.isFinite(Number(result.cdc_lag_seconds)) && (
              <div><dt>Lag</dt><dd>{Number(result.cdc_lag_seconds).toFixed(1)}s</dd></div>
            )}
            {result.cdc_lease_holder && (
              <div><dt>Lease</dt><dd>{result.cdc_lease_holder}{result.cdc_lease_backend ? ` · ${result.cdc_lease_backend}` : ""}</dd></div>
            )}
            {result.watermark && (
              <div className="is-wide"><dt>Watermark</dt><dd className="df2-mono" title={result.watermark}>{result.watermark.slice(0, 64)}{result.watermark.length > 64 ? "…" : ""}</dd></div>
            )}
          </dl>
        </section>
      )}

      {!result.success && (result.cdc_cursor_gap || isCdcGapErrorCode(result.error_code)) && (
        <CdcCursorGapPanel
          job={{
            _id: result.job_id,
            status: "failed",
            cdc_cursor_gap: true,
            cdc_cursor_gap_code: result.cdc_cursor_gap_code,
            cdc_cursor_gap_dialect: result.cdc_cursor_gap_dialect,
            cdc_cursor_gap_resume: result.cdc_cursor_gap_resume,
            cdc_cursor_gap_retained: result.cdc_cursor_gap_retained,
            cdc_lease_cursor_key: result.cdc_lease_cursor_key,
            snapshot_mode: result.snapshot_mode,
            snapshot_plan: result.snapshot_plan,
            error_code: result.error_code,
            error: result.error,
            watermark: result.watermark,
          } as import("../../lib/types").JobProgress}
        />
      )}
      {(result.cdc_retention_status === "gap" || result.cdc_retention_status === "at_risk") && (
        <CdcRetentionPanel
          status={result.cdc_retention_status}
          resume={result.cdc_retention_resume}
          retained={result.cdc_retention_retained}
          message={result.cdc_retention_message}
          dialect={result.cdc_retention_dialect}
          cursorKey={result.cdc_lease_cursor_key}
          hideGap={Boolean(result.cdc_cursor_gap)}
        />
      )}

      <div className="df2-result-body">
        {!result.success && (
          <section className="df2-result-alert is-error" aria-label="What went wrong">
            <header className="df2-result-alert-head">
              <DtIcon name="alert" size={15} />
              <strong>What went wrong</strong>
              {failedPhase ? <span className="df2-result-phase-chip">Phase: {failedPhase}</span> : null}
            </header>
            <p className="df2-result-error-detail">{result.error || "The transfer could not complete."}</p>
            {/preflight|dry-run|integrity|lossy coercion|invalid boolean/i.test(result.error || "") && (
              <p className="df2-result-error-hint">
                Preflight blocked this job — <strong>0 rows were written</strong>.
                Findings labeled quarantine here are for inspection only.
                Fix Map types/targets, re-Validate, then Execute.
              </p>
            )}
            {/incorrect datetime|invalid input syntax for type|data truncation/i.test(result.error || "") && (
              <p className="df2-result-error-hint">
                Destination rejected a typed value (often ISO timestamps). Open Validate to see the
                wire-form probe, or Inspect quarantine below for the exact column and sample.
              </p>
            )}
          </section>
        )}

        {hasIntegrityLoss && (
          <section className="df2-result-alert is-warn" role="alert" aria-label="Data fidelity warning">
            <header className="df2-result-alert-head">
              <DtIcon name="alert" size={15} />
              <strong>Completed, but not full fidelity</strong>
            </header>
            <p>
              {result.reconciliation?.message
                || `${coercedNull > 0 ? `${coercedNull.toLocaleString()} row(s) had a value coerced to NULL. ` : ""}${droppedRows > 0 ? `${droppedRows.toLocaleString()} row(s) were held out in quarantine (not written to the primary table).` : ""}`.trim()
                || "Some rows were affected during this transfer."}
            </p>
            <div className="df2-result-fidelity-inline">
              <span className="is-dropped">
                <strong>{droppedRows.toLocaleString()}</strong> held out (quarantine)
              </span>
              <span className="is-coerced">
                <strong>{coercedNull.toLocaleString()}</strong> coerced to NULL
              </span>
            </div>
          </section>
        )}

        {result.success && (
          <section className="df2-result-proof" aria-label="Transfer proof">
            <header className="df2-result-proof-head">
              <DtIcon name="check" size={14} />
              <strong>Proof</strong>
              {exportTarget?.kind === "browser" && (
                <a
                  href={exportTarget.href}
                  className="df2-btn df2-btn-sm df2-btn-primary"
                  download={exportTarget.filename}
                >
                  <DtIcon name="download" size={14} /> Download export
                </a>
              )}
              {exportTarget?.kind === "job" && (
                <button
                  type="button"
                  className="df2-btn df2-btn-sm df2-btn-primary"
                  disabled={exportBusy}
                  onClick={() => void startJobExportDownload(exportTarget.jobId)}
                >
                  <DtIcon name="download" size={14} /> {exportBusy ? "Preparing download…" : "Download export"}
                </button>
              )}
            </header>
            {(exportError || exportNote) && (
              <p className={exportError ? "df2-result-export-note is-error" : "df2-result-export-note"} role={exportError ? "alert" : undefined}>
                {exportError || exportNote}
              </p>
            )}
            <dl className="df2-result-proof-dl">
              <div>
                <dt>Route</dt>
                <dd>{sourceLabel} → {destLabel}</dd>
              </div>
              {ds?.elapsed_seconds != null && Number.isFinite(Number(ds.elapsed_seconds)) && (
                <div>
                  <dt>Elapsed</dt>
                  <dd>{formatSeconds(Number(ds.elapsed_seconds))} engine time</dd>
                </div>
              )}
              {throughput != null && (
                <div>
                  <dt>Throughput</dt>
                  <dd>
                    {Math.round(Number(throughput)).toLocaleString()} rows/s
                    {" "}({sourceType} → {destType})
                    {ds?.elapsed_seconds != null && Number(ds.elapsed_seconds) > 0
                      ? ` over ${formatSeconds(Number(ds.elapsed_seconds))}`
                      : ""}
                  </dd>
                </div>
              )}
              {ds?.load_method && (
                <div>
                  <dt>Load method</dt>
                  <dd>{loadMethodLabel(String(ds.load_method))}{ds.chunk_size ? ` · batch ${Number(ds.chunk_size).toLocaleString()}` : ""}</dd>
                </div>
              )}
              <div>
                <dt>Reconciliation</dt>
                <dd>
                  {hasIntegrityLoss
                    ? result.reconciliation?.message || "Completed, but not full fidelity — see fidelity note above."
                    : gate8.fullPass
                      ? "Source and destination row counts and checksums matched"
                      : gate8.label === "Writer ack"
                        ? "Writer acknowledged rows — independent source/destination checksum compare not available"
                        : gate8.label === "Failed"
                          ? result.reconciliation?.message || "Reconciliation failed"
                          : gate8.label === "Append delta"
                            ? result.reconciliation?.message
                              || "Append delta verified — whole-table checksums are not comparable"
                            : gate8.label === "Batch verified"
                              ? result.reconciliation?.message
                                || "This run’s keys verified — extra destination rows are outside this proof"
                              : result.reconciliation?.message || `Gate-8 ${gate8.label.toLowerCase()} for this job`}
                </dd>
              </div>
              {droppedRows > 0 && (
                <div>
                  <dt>Rejected</dt>
                  <dd>{droppedRows.toLocaleString()} rows held out in quarantine — not written to the primary table, not silently dropped.</dd>
                </div>
              )}
              {coercedNull > 0 && (
                <div>
                  <dt>Coerced NULL</dt>
                  <dd>{coercedNull.toLocaleString()} rows kept with a value altered to NULL.</dd>
                </div>
              )}
            </dl>
          </section>
        )}

        <EmbeddingUsageSummary destinationSummary={ds} />
        <RunCarryNotes job={{ destination_summary: ds }} />
        <SchemaFidelityNotes job={{ destination_summary: ds }} />
        <IdentityAlignmentNote job={{ destination_summary: ds }} />

        {showMore && (
          <details className="df2-result-more">
            <summary>Checksums &amp; DDL</summary>
            <div className="df2-result-more-body">
              <p className="df2-result-explain-body">
                If reconciliation is <strong>Verified</strong>, source and destination fingerprints match.
                Append delta and batch-verified runs landed rows but whole-table checksums are not comparable.
              </p>
              {(result.reconciliation?.source_checksum || result.reconciliation?.target_checksum) && (
                <dl className="df2-result-checksum-pair">
                  <div>
                    <dt>Source checksum</dt>
                    <dd><code>{(result.reconciliation?.source_checksum || "—").slice(0, 16)}</code></dd>
                  </div>
                  <div>
                    <dt>Destination checksum</dt>
                    <dd><code>{(result.reconciliation?.target_checksum || checksum || "—").slice(0, 16)}</code></dd>
                  </div>
                  <div>
                    <dt>Match</dt>
                    <dd>
                      {isGate8AppendDelta(result.reconciliation as Gate8Reconciliation | undefined)
                        ? "Not comparable — dest-before delta, not whole-table fingerprints"
                        : isGate8KeyedBatch(result.reconciliation as Gate8Reconciliation | undefined)
                          ? "Batch keys only — extra dest rows outside proof"
                        : gate8.fullPass
                        && result.reconciliation?.source_checksum
                        && result.reconciliation?.target_checksum
                        && result.reconciliation.source_checksum === result.reconciliation.target_checksum
                        ? "Yes — fingerprints equal"
                        : gate8.label === "Writer ack"
                          ? "Writer ack only — no independent destination fingerprint"
                          : gate8.label === "Failed"
                            ? "Not matched"
                            : gate8.label === "Passed"
                              ? "Passed (see reconcile message)"
                              : `${gate8.label} — not independent Verified`}
                    </dd>
                  </div>
                </dl>
              )}
              {result.reconciliation?.message && !hasIntegrityLoss && <p>{result.reconciliation.message}</p>}
              {result.ddl_executed && result.ddl_executed.length > 0 && (
                <ul className="df2-result-ddl">
                  {result.ddl_executed.map((d) => <li key={d}><code>{d}</code></li>)}
                </ul>
              )}
              {result.ddl_executed?.some((d) => /NUMBER\s*\(\s*\d+\s*,\s*(1[0-9]|[2-9]\d)\s*\)/i.test(d) || /DEP_TIME|ARR_TIME/i.test(d)) && (
                <p className="df2-result-scale-honesty">{DEST_SCALE_PADDING_HONESTY}</p>
              )}
            </div>
          </details>
        )}

        {loadHistory && (
          <div className="df2-result-section-wrap">
            <LoadHistoryPanel report={loadHistory} title="Compared to prior loads" />
          </div>
        )}

        {(showQuarantine || !result.success) && result.job_id && (
          <div id="df2-result-quarantine" className="df2-result-section-wrap">
            <QuarantinePanel
              jobId={result.job_id}
              rejectedRows={rejected || issueFindings}
              coercedNullRows={coercedNull}
              initialDetails={result.destination_summary?.rejected_details}
              truncatedDetails={Math.max(
                0,
                Number(result.destination_summary?.rejected_details_total ?? 0) -
                  (result.destination_summary?.rejected_details?.length ?? 0),
              )}
              autoLoad
              initiallyOpen
              repairMappings={repairMappings}
              onOpenValidate={onOpenValidate}
              onRepairMappingsApplied={onRepairMappingsApplied}
              onRepairDecided={(proposal) => {
                if (proposal.status === "rejected") return;
                onOpenValidate?.();
              }}
              onReplayComplete={(childJobId) => {
                onOpenChildJob?.(childJobId);
              }}
            />
          </div>
        )}
      </div>

      {!hideActions && (
        <div className="df2-result-actions df2-result-actions-remediate">
          {onOpenValidate && (!result.success || hasIntegrityLoss) && (
            <button type="button" className="df2-btn df2-btn-primary" onClick={onOpenValidate}>
              <DtIcon name="verify" size={14} /> Open Validate
            </button>
          )}
          <button type="button" className="df2-btn df2-btn-primary" onClick={onNewTransfer}>
            New transfer
          </button>
          {onViewJobs && (
            <button type="button" className="df2-btn" onClick={onViewJobs}>
              <DtIcon name="jobs" size={14} /> Job Theater
            </button>
          )}
          {onSchedule && (
            <button type="button" className="df2-btn" onClick={onSchedule}>
              <DtIcon name="schedule" size={14} /> Schedule route
            </button>
          )}
        </div>
      )}

      <section className="df2-job-log-panel is-result" aria-label="Job event log">
        <LiveEventLog
          lines={eventLog}
          variant="result"
          title="Job log"
          empty="No captured events for this job yet. Re-run a transfer to collect a full live event stream."
          collapsible
          defaultOpen={false}
          storageKey="df2-result-log-open"
        />
      </section>
    </div>
  );
}
