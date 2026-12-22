import { formatRowsProcessed } from "../lib/jobRows";
import { PERMISSIONS, useWriteGate } from "../lib/PermissionsContext";
import { loadMethodDescription, loadMethodLabel } from "../lib/loadMethod";
import { useCallback, useEffect, useId, useMemo, useRef, useState } from "react";
import { BookOpen, ClipboardList, Code2, FileText, Gauge, GitCompareArrows, History, Network, PanelRightOpen, ScrollText, Shield, type LucideIcon } from "lucide-react";
import { ConnectorIcon } from "../app/brand-icons";
import { DtIcon, type IconName } from "../components/DtIcon";
import { hashForScreen } from "../lib/appNavigation";
import { JobTheater } from "../components/JobTheater";
import { JobNameEditor } from "../components/jobs/JobNameEditor";
import { JournalsDrawer } from "../components/jobs/JournalsDrawer";
import { JobJournalNote } from "../components/jobs/JobJournalNote";
import { JobDetailPanel } from "../components/jobs/JobDetailPanel";
import { JobsFilterChips } from "../components/jobs/JobsFilterChips";
import { JobsGrid } from "../components/jobs/JobsGrid";
import { JobsGridFooter } from "../components/jobs/JobsGridFooter";
import { JobsToolbar } from "../components/jobs/JobsToolbar";
import { useJobRunActions } from "../components/jobs/useJobRunActions";
import { applyJobsFacets, useJobsGridState } from "../components/jobs/useJobsGridState";
import { useJobsKpis } from "../components/jobs/useJobsKpis";
import { useJobVerdicts } from "../components/jobs/useJobVerdicts";
import { setSelectionActions } from "../lib/commandRegistry";
import { VerdictChip } from "../components/ui/VerdictChip";
import { ExplainPopover } from "../components/ui/ExplainPopover";
import { explainVerdict } from "../lib/explainCatalog";
import { PageMetricsRow } from "../components/ui/PageMetricsRow";
import { ButtonLoader, LoadingBlock } from "../components/LoadingState";
import { EmptyState } from "../components/ui/EmptyState";
import { ErrorState } from "../components/ui/ErrorState";
import { SkeletonTable, SkeletonTiles } from "../components/LoadingState";
import { countsUnknown, listLoadState } from "../lib/listLoadState";
import { plural } from "../lib/plural";
import { Button } from "../components/ui/Button";
import { CopyIdChip } from "../components/ui/CopyIdChip";
import { PageFrame } from "../components/ui/PageFrame";
import { PageShell } from "../components/ui/PageShell";
import { useToast } from "../components/Toast";
import { ContinuityRecoveryForm } from "../components/transfer/ContinuityRecoveryForm";
import {
  ACCEPT_DESTINATION_BASELINE_LABEL,
  continuityRebaselineDestination,
  jobBaselineAcceptOffer,
} from "../lib/scheduleRunStatus";
import { useConfirm } from "../components/ui/ConfirmDialog";
import { useActiveData } from "../lib/DataContext";
import { confirmCopilotAction, fetchJob, fetchJobMappingProof, rebaselineContinuity, renameJob, retryJob, resumeJob, stageJobSync, RetryRefusedError, SyncAlreadyRunningError } from "../lib/api";
import {
  jobFilterCounts,
  jobHistoryFromResponse,
  jobWindowNote,
  type JobHistory,
  type JobHistoryQuery,
  type JobListStatus,
} from "../lib/jobHistory";
import {
  formatJobDuration,
  isDefaultJobsGridSort,
  jobDetailSubtitle,
  jobDisplayName,
  jobNeedsAttention,
  jobVerdict,
  jobVerdictTitle,
  jobRouteLabel,
  LIVE_JOB_STATUSES,
  shortJobId,
  sortJobsForGrid,
} from "../lib/jobGrid";
import { isJobSuccess, isJobTerminal, jobStatusBadgeClass, jobStatusLabel, presentedJobStatus } from "../lib/uiUtils";
import { parseServerTimestampMs } from "../lib/jobTheaterProgress";
import { jobDetailNeedsRefetch } from "../lib/theaterMount";
import { JobProgress, TransferJob } from "../lib/types";
import { QuarantinePanel } from "../components/transfer/QuarantinePanel";
import { Gate8ProofCard } from "../components/transfer/Gate8ProofCard";
import { classifyGate8Status, presentMultiStreamGate8 } from "../components/transfer/gate8Status";
import { CdcLeaseConflictPanel } from "../components/transfer/CdcLeaseConflictPanel";
import { CdcCursorGapPanel } from "../components/transfer/CdcCursorGapPanel";
import { CdcRetentionPanel } from "../components/transfer/CdcRetentionPanel";
import { CdcIncrementalSnapshotPanel } from "../components/transfer/CdcIncrementalSnapshotPanel";
import { JobTrustScoreCard } from "../components/transfer/JobTrustScoreCard";
import { useRunVerification } from "../components/RunResultHeader";
import { ConservationLedgerCard } from "../components/transfer/ConservationLedgerCard";
import { TrustReportTab } from "../components/parity/TrustReportTab";
import { JobReversibilityTab } from "../components/reversibility/ReversibilityPanels";
import { destHeadline, destMetricCompact, destMetricToneClass } from "../lib/conservationLedger";
import { readCoercedNullRows, formatStreamNames, jobDestinationPath, jobEndpointLabels, presentChecksumNote, presentJobPhases, presentStoredEventLog, presentStoredExplanation, readJobMappings, readJobStreamNames, readJobStreams, readRejectedDetails, readRejectedDetailsTotal, readRejectedRows } from "../lib/jobEvidence";
import { StreamHealthTable } from "../components/jobs/StreamHealthTable";
import { IdentityAlignmentNote } from "../components/jobs/IdentityAlignmentNote";
import { RunCarryNotes } from "../components/jobs/RunCarryNotes";
import { SchemaFidelityNotes } from "../components/jobs/SchemaFidelityNotes";
import {
  formatSchemaPolicyLabel,
  formatSyncModeLabel,
  formatValidationModeLabel,
} from "../lib/transferConstants";
import { jobStudioDataRules } from "../lib/studioDataRules";
import { clearStudioRecovery, decideStudioRecovery } from "../lib/studioRecovery";
import { getActiveWorkspaceId } from "../lib/workspace";
import { readSession } from "../lib/session";
import { jobStudioDeliveryGuarantee } from "../lib/cdcExactlyOnce";
import { blockerTitle } from "../lib/preflightGates";
import {
  absentEvidenceLabel,
  deepLinkPending,
  JOB_DETAIL_RETRY_MS,
  type JobDetailRead,
  latchDeepLink,
  nextListSelection,
  shouldApplyInitialJobFocus,
  selectionCommandsEnabled,
} from "../lib/jobSelection";
import { LoadHistoryPanel } from "../components/transfer/LoadHistoryPanel";
import { ConnectionReuseCard } from "../components/transfer/ConnectionReuseCard";
import { EmbeddingUsageSummary } from "../components/transfer/EmbeddingUsageSummary";
import { PhaseProfileCard } from "../components/transfer/PhaseProfileCard";
import { ReplaySafetyCard } from "../components/transfer/ReplaySafetyCard";
import { TransformationsCard } from "../components/transfer/TransformationsCard";
import type {
  ConnectionReuseReport,
  PhaseProfileReport,
  ReplaySafetyReport,
  TransformationsReport,
} from "../lib/types";
import { inferTransferFailureHint } from "../lib/transferFailure";
import { errorCodeOf, isDuplicateKeyError, isUploadExpired } from "../lib/errorCopy";
import { buildJobTimeline, JobTimeline } from "../components/ui/JobTimeline";
import { localizeServerEventLog, readJobEventLog } from "../lib/jobEventLog";
import { MappingProofDrawer, type MappingProof } from "../components/MappingProofDrawer";
import { Drawer } from "../components/ui/Drawer";
import {
  type JobEvidenceLaunchItem,
  JobExplanationView,
  JobLogTable,
  JobOverviewNote,
} from "../components/jobs/JobEvidenceLaunch";
import type { RepairMapping } from "../lib/api";

const evidenceIcons: Record<string, LucideIcon> = {
  gate8: Shield,
  preflight: ClipboardList,
  writer: Gauge,
  "run-meta": FileText,
  timeline: History,
  "mapping-proof": GitCompareArrows,
  "mapping-table": GitCompareArrows,
  "event-log": ScrollText,
  "ddl-log": Code2,
  explanation: BookOpen,
  streams: Network,
};

function JobsEvidenceList({
  label,
  items,
  absentLabel = "Not captured",
}: {
  label: string;
  items: JobEvidenceLaunchItem[];
  /** Status for a disabled item — "Not captured" only once the job record was read. */
  absentLabel?: string;
}) {
  const listId = useId();
  return (
    <section className="df2-jobs-evidence-list" aria-label={label}>
      <h3>{label}</h3>
      <ul>
        {items.map(item => {
          const Icon = evidenceIcons[item.id] || FileText;
          const descriptionId = `${listId}-${item.id}`;
          return (
            <li key={item.id} className={item.disabled ? "is-unavailable" : undefined}>
              <Icon className="df2-jobs-evidence-list-icon" size={18} aria-hidden="true" />
              <div className="df2-jobs-evidence-list-copy">
                <strong>{item.title}</strong>
                <span id={descriptionId}>{item.description}</span>
              </div>
              <span className={`df2-jobs-evidence-list-status tone-${item.disabled ? "default" : item.tone || "default"}`}>
                {item.disabled ? absentLabel : item.meta || "Recorded"}
              </span>
              <button
                type="button"
                className="df2-jobs-evidence-list-open"
                disabled={item.disabled}
                onClick={item.onOpen}
                aria-label={`Open ${item.title}`}
                aria-describedby={descriptionId}
                title={item.disabled ? `${item.title}: ${absentLabel}` : `Open ${item.title}`}
              >
                <PanelRightOpen size={16} aria-hidden="true" />
              </button>
            </li>
          );
        })}
      </ul>
    </section>
  );
}

export type JobsStudioIntent = {
  step?: "validate" | "map" | "source";
  repairProposalId?: string;
  jobId?: string;
  /** Applied or job mappings to seed into Transfer Studio Map/Validate. */
  mappings?: RepairMapping[];
  /** Job-captured preflight so Studio Validate shows real gates, not Pending. */
  preflight?: import("../lib/types").PreflightResult;
  validationMode?: string;
  schemaPolicy?: string;
  deliveryGuarantee?: string;
  /** Schedules → Studio: preload the parked route so Map can persist a contract. */
  sourceConnectorId?: string;
  destConnectorId?: string;
  sourceTable?: string;
  destTable?: string;
  /** Persist mappings onto this draft — do not POST a second empty schedule. */
  scheduleId?: string;
  /**
   * Replace Studio's mounted route. Empty SQL, keys, and tables clear the
   * previous route instead of leaving it on screen.
   */
  replaceRoute?: boolean;
  sourceReadMode?: string;
  sourceSql?: string;
  primaryKey?: string;
  cursorColumn?: string;
  rowLimit?: number;
  destDatabase?: string;
  workspaceId?: string;
  syncMode?: string;
  shapeSteps?: unknown[];
  procedureParams?: Record<string, string>;
  /** A refused open still replaces the mounted route so the previous one cannot run. */
  refused?: "unauthenticated" | "wrong_workspace";
  /** Replay a capture-once journal: Studio's Source becomes this verified journal stream. */
  journalId?: string;
  journalStream?: string;
};

function asMappingProof(raw: unknown): MappingProof | null {
  if (!raw || typeof raw !== "object") return null;
  const proof = raw as MappingProof;
  if (!Array.isArray(proof.mappings) || proof.mappings.length === 0) return null;
  return proof;
}

type JobEvidenceDrawer =
  | null
  | "gate8"
  | "run-meta"
  | "timeline"
  | "mapping-proof"
  | "mapping-table"
  | "event-log"
  | "ddl-log"
  | "explanation"
  | "streams"
  | "preflight"
  | "writer"
  | "quarantine";

interface JobDetailRecord extends JobProgress {
  transfer_request?: {
    /** The destination endpoint the run wrote (secrets masked by the API). */
    destination?: Record<string, unknown> | null;
    mappings?: {
      source?: string;
      target?: string;
      source_column?: string;
      target_column?: string;
      source_type?: string;
      target_type?: string;
      confidence?: number;
    }[];
    column_types?: Record<string, string>;
    sync_mode?: string;
    contract_id?: string;
    validation_mode?: string;
    schema_policy?: string;
    delivery_guarantee?: string;
  };
  phases?: { name: string; status: "pending" | "active" | "done" | "failed" | "skipped"; message?: string }[];
  ddl_log?: string[];
  ddl_executed?: string[];
  explanation?: string;
  triggered_by?: string;
  created_by?: string;
  started_at?: string;
  completed_at?: string;
}

interface JobsPageProps {
  jobs: TransferJob[];
  /** Whole-history counts; the table still shows the recent page in `jobs`. */
  history?: JobHistory;
  onRefresh?: () => void;
  /** Fetch a bounded, server-filtered job page for the Jobs screen. */
  onLoadPage?: (query: JobHistoryQuery) => Promise<JobHistory>;
  /** Open Transfer Studio — optional intent lands on Validate / Map with repair context. */
  onStartTransfer?: (intent?: JobsStudioIntent) => void;
  initialJobId?: string;
  /** False while another screen is shown (the page stays mounted). */
  active?: boolean;
  /** Deep-link panel (e.g. mapping-proof). */
  initialPanel?: string;
}

type JobFilter = "all" | "running" | "completed" | "failed";
type JobDetailTab = "detail" | "mapping" | "quarantine" | "trust" | "reversibility" | "log";

function defaultDetailTab(status: string, rejectedRows: number): JobDetailTab {
  if (status === "completed_with_quarantine" || rejectedRows > 0) return "quarantine";
  if (status === "failed") return "detail";
  return "detail";
}

/** Source side of a route label. Never renders a missing name as "undefined". */
function jobSourceLabel(job: Pick<TransferJob, "source_name" | "source_type">) {
  return (job.source_name || "").trim() || (job.source_type || "").trim() || "source";
}

function checkpointCommittedPhrase(checkpoint: TransferJob["checkpoint"] | null | undefined): string {
  if (checkpoint?.rows_processed == null) return "";
  const rows = `${checkpoint.rows_processed.toLocaleString()} rows committed`;
  const stream = (checkpoint.cdc_stream || "").trim();
  return stream ? `${rows} on ${stream}` : rows;
}

function normalizeJobName(value: string) {
  return value.trim().toLowerCase();
}

/** Returns a conflict message when another job already uses this display name. */
function duplicateJobNameError(
  draft: string,
  jobId: string,
  jobs: TransferJob[],
  overrides: Record<string, string>,
): string | null {
  const needle = normalizeJobName(draft);
  if (!needle) return "Job name cannot be empty";
  for (const other of jobs) {
    if (other._id === jobId) continue;
    const otherName = normalizeJobName(jobDisplayName(other, overrides[other._id]));
    if (otherName === needle) {
      return "This name already exists";
    }
  }
  return null;
}

function JobLineageLinks({
  parentId,
  childId,
  onOpen,
}: {
  parentId?: string;
  childId?: string;
  onOpen: (id: string) => void;
}) {
  const parent = (parentId || "").trim();
  const child = (childId || "").trim();
  if (!parent && !child) return null;
  return (
    <p className="df2-job-lineage">
      {parent ? (
        <button type="button" className="df2-btn df2-btn-ghost df2-btn-sm" onClick={() => onOpen(parent)}>
          Triggered from {shortJobId(parent)}
        </button>
      ) : null}
      {child ? (
        <button type="button" className="df2-btn df2-btn-ghost df2-btn-sm" onClick={() => onOpen(child)}>
          Sync started {shortJobId(child)} (View)
        </button>
      ) : null}
    </p>
  );
}

/** The drawer header's verdict: the same chip and word as the grid row. */
function SelectedVerdict({ row }: { row: TransferJob }) {
  const state = jobVerdict(row);
  return (
    <>
      <VerdictChip state={state} unexplainedRows={row.parity_verdict?.unexplained} title={jobVerdictTitle(row)} />
      <ExplainPopover explanation={explainVerdict(state)} label="Explain this verdict" />
    </>
  );
}

export function JobsPage({ jobs: recentJobs, history: recentHistory, onRefresh, onLoadPage, onStartTransfer, initialJobId, initialPanel, active = true }: JobsPageProps) {
  const { toast } = useToast();
  const { confirm } = useConfirm();
  const { setActiveData } = useActiveData();
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [mobileListOpen, setMobileListOpen] = useState(!initialJobId);
  const mobileBackRef = useRef<HTMLButtonElement>(null);
  const mobileDetailOpenRef = useRef(false);
  const [liveJob, setLiveJob] = useState<JobDetailRecord | null>(null);
  // D204: the table the failed run's continuity check refused (schema included).
  const rebaselineTarget = useMemo(() => continuityRebaselineDestination(liveJob), [liveJob]);
  const [detailNonce, setDetailNonce] = useState(0);
  const [detailLoading, setDetailLoading] = useState(false);
  const [detailRead, setDetailRead] = useState<{ id: string | null; state: JobDetailRead }>({ id: null, state: "pending" });
  const [retrying, setRetrying] = useState(false);
  const [blockingJob, setBlockingJob] = useState<{ id: string; status: string; createdAt: string } | null>(null);
  const [resuming, setResuming] = useState(false);
  const [filter, setFilter] = useState<JobFilter | "attention">("all");
  const [jobSearch, setJobSearch] = useState("");
  const [createdFrom, setCreatedFrom] = useState("");
  const [createdTo, setCreatedTo] = useState("");
  const [dateFilterOpen, setDateFilterOpen] = useState(false);
  const [pageIndex, setPageIndex] = useState(0);
  const [pageSize, setPageSize] = useState(50);
  const [pageHistory, setPageHistory] = useState<JobHistory | null>(null);
  const [pageLoading, setPageLoading] = useState(Boolean(onLoadPage));
  const [pageError, setPageError] = useState("");
  const [pageRefresh, setPageRefresh] = useState(0);
  const [detailTab, setDetailTab] = useState<JobDetailTab>("detail");
  const [renamingId, setRenamingId] = useState<string | null>(null);
  const [renameDraft, setRenameDraft] = useState("");
  const [renameSaving, setRenameSaving] = useState(false);
  const [renameError, setRenameError] = useState<string | null>(null);
  const [nameOverrides, setNameOverrides] = useState<Record<string, string>>({});
  const [mappingProofOpen, setMappingProofOpen] = useState(false);
  const [mappingProof, setMappingProof] = useState<MappingProof | null>(null);
  const [evidenceDrawer, setEvidenceDrawer] = useState<JobEvidenceDrawer>(null);
  const [journalsOpen, setJournalsOpen] = useState(false);
  const grid = useJobsGridState();
  // Run actions (Re-run / Cancel) follow a row the operator picked, never the
  // row selected automatically on arrival.
  const [explicitPick, setExplicitPick] = useState(false);
  // An API that predates the attention filter refuses it (422): fall back.
  const [attentionRefused, setAttentionRefused] = useState(false);
  const appliedFocusRef = useRef<string | null>(null);
  const deepLinkRef = useRef(latchDeepLink({}, initialJobId, initialPanel));
  deepLinkRef.current = latchDeepLink(deepLinkRef.current, initialJobId, initialPanel);
  const focusJobId = deepLinkRef.current.jobId;
  const focusPanel = deepLinkRef.current.panel;
  const pinnedJobRef = useRef<string | null>(null);
  const pageRequestRef = useRef(0);
  // The server page is the row set; the polled recent feed refreshes a row
  // only when its copy was written later (live progress between page reads).
  const jobs = useMemo(() => {
    if (!pageHistory) return recentJobs;
    const fresh = new Map(recentJobs.map((j) => [j._id, j]));
    return pageHistory.jobs.map((row) => {
      const live = fresh.get(row._id);
      if (!live) return row;
      const liveAt = parseServerTimestampMs(live.updated_at || "") ?? 0;
      const rowAt = parseServerTimestampMs(row.updated_at || "") ?? 0;
      return liveAt > rowAt ? live : row;
    });
  }, [pageHistory, recentJobs]);
  // A row whose status moved on may no longer belong to this server query:
  // ask the server for a fresh page instead of filtering it away here.
  const liveStatusChanges = pageHistory
    ? jobs.filter((job, index) => job.status !== pageHistory.jobs[index]?.status).map((job) => `${job._id}:${job.status}`).join(",")
    : "";
  const lastStatusChangesRef = useRef("");
  useEffect(() => {
    if (!liveStatusChanges) {
      lastStatusChangesRef.current = "";
      return;
    }
    // At once for a new change; while the server still disagrees, every 5 s.
    const delay = lastStatusChangesRef.current === liveStatusChanges ? 5000 : 0;
    lastStatusChangesRef.current = liveStatusChanges;
    const timer = window.setTimeout(() => setPageRefresh((value) => value + 1), delay);
    return () => window.clearTimeout(timer);
  }, [liveStatusChanges, pageHistory]);
  const history = pageHistory ?? recentHistory;
  const jobPageQuery = useMemo<JobHistoryQuery>(() => ({
    limit: pageSize,
    offset: pageIndex * pageSize,
    status: filter,
    search: jobSearch.trim() || undefined,
    dateFrom: createdFrom || undefined,
    dateTo: createdTo || undefined,
    sourceType: grid.facets.sourceType || undefined,
    destinationType: grid.facets.destinationType || undefined,
    syncMode: grid.facets.syncMode || undefined,
    verification: grid.facets.verification || undefined,
  }), [pageIndex, pageSize, filter, jobSearch, createdFrom, createdTo, grid.facets]);

  useEffect(() => {
    if (!onLoadPage) return;
    const requestId = ++pageRequestRef.current;
    if (createdFrom && createdTo && createdFrom > createdTo) {
      setPageError("Start date must be on or before end date.");
      setPageLoading(false);
      return;
    }
    const timer = window.setTimeout(() => {
      setPageLoading(true);
      setPageError("");
      void onLoadPage(jobPageQuery)
        .then((result) => {
          if (pageRequestRef.current !== requestId) return;
          setPageHistory(result);
        })
        .catch((error: unknown) => {
          if (pageRequestRef.current !== requestId) return;
          const message = error instanceof Error ? error.message : "Could not load this Jobs page.";
          if (jobPageQuery.status === "attention" && /\b422\b/.test(message)) {
            setAttentionRefused(true);
            setFilter("all");
            return;
          }
          setPageError(message);
        })
        .finally(() => {
          if (pageRequestRef.current === requestId) setPageLoading(false);
        });
    }, jobSearch.trim() ? 250 : 0);
    return () => {
      window.clearTimeout(timer);
      if (pageRequestRef.current === requestId) pageRequestRef.current += 1;
    };
  }, [onLoadPage, jobPageQuery, pageRefresh, createdFrom, createdTo, jobSearch]);

  const changeFilter = (value: JobListStatus) => {
    setPageIndex(0);
    setFilter(value);
  };

  const changeFacets = (value: typeof grid.facets) => {
    setPageIndex(0);
    grid.setFacets(value);
  };

  const changeSearch = (value: string) => {
    setPageIndex(0);
    setJobSearch(value);
  };
  const jobsRef = useRef(jobs);
  jobsRef.current = jobs;

  useEffect(() => {
    const detailOpen = Boolean(selectedId && !mobileListOpen);
    const wasDetailOpen = mobileDetailOpenRef.current;
    mobileDetailOpenRef.current = detailOpen;
    if (detailOpen === wasDetailOpen) return;
    if (detailOpen) {
      // The detail drawer takes focus itself; on a phone the visible back
      // control is the first thing to reach, after the drawer has mounted.
      if (window.matchMedia("(max-width: 720px)").matches) {
        window.requestAnimationFrame(() => mobileBackRef.current?.focus());
      }
    } else if (selectedId) {
      // The row may have left the page while its drawer was open: land on the first row.
      (document.getElementById(`job-item-${selectedId}`)
        ?? document.querySelector<HTMLElement>('[id^="job-item-"]'))?.focus();
    }
  }, [mobileListOpen, selectedId]);

  const openStudio = useCallback((intent?: JobsStudioIntent) => {
    // Leaving for Transfer Studio: the detail drawer must not stay over it.
    setMobileListOpen(true);
    onStartTransfer?.(intent);
  }, [onStartTransfer]);

  const jobRepairMappings = useMemo((): RepairMapping[] => {
    return readJobMappings(liveJob).map((m) => ({
      source: m.source,
      destination: m.target,
      destination_type: m.targetType || m.sourceType,
      target_type: m.targetType || m.sourceType,
      stream: m.stream || undefined,
    })).filter((m) => m.source);
  }, [liveJob]);

  // Counted over the whole history, not the page of rows below: counting the rows
  // showed "All (50)" for a 90-job history and disagreed with Pilot.
  const counts = useMemo(
    () => jobFilterCounts(history || jobHistoryFromResponse({ jobs })),
    [history, jobs],
  );

  const filtered = useMemo(() => {
    // A server page is already filtered; filtering it again here dropped a
    // live row the moment its status changed (it stays until the refetch).
    if (pageHistory) return jobs;
    let list = jobs;
    if (filter === "running") list = jobs.filter((j) => LIVE_JOB_STATUSES.has(j.status));
    else if (filter === "completed") list = jobs.filter((j) => isJobSuccess(presentedJobStatus(j)));
    else if (filter === "attention") list = jobs.filter(jobNeedsAttention);
    else if (filter !== "all") list = jobs.filter((j) => j.status === filter);
    list = applyJobsFacets(list, grid.facets);

    const q = jobSearch.trim().toLowerCase();
    if (!q) return list;
    return list.filter((j) =>
      [
        j.name,
        nameOverrides[j._id],
        j.source_name,
        j.source_type,
        j.destination_type,
        j.destination_database,
        j.destination_collection,
        j._id,
        j.status,
        j.error,
      ]
        .filter(Boolean)
        .some((v) => String(v).toLowerCase().includes(q)),
    );
  }, [jobs, pageHistory, filter, jobSearch, nameOverrides, grid.facets]);

  const filteredTotal = pageHistory?.filteredTotal ?? filtered.length;
  const windowNote = onLoadPage || filter === "attention"
    ? undefined
    : jobWindowNote({
        counts,
        filter,
        loaded: jobs.length,
        shown: jobSearch.trim() ? undefined : filtered.length,
      });

  useEffect(() => {
    const ids = jobs.map((j) => j._id);
    if (!shouldApplyInitialJobFocus(focusJobId, appliedFocusRef.current, ids)) return;
    appliedFocusRef.current = focusJobId!;
    pinnedJobRef.current = focusJobId!;
    setFilter("all");
    setJobSearch("");
    setSelectedId(focusJobId!);
    setExplicitPick(true);
    setMobileListOpen(false);
    if (focusPanel === "mapping-proof") {
      setDetailTab("mapping");
      setEvidenceDrawer("mapping-proof");
      setMappingProofOpen(true);
    } else if (focusPanel === "quarantine") {
      setDetailTab("quarantine");
      setEvidenceDrawer("quarantine");
    } else if (focusPanel === "trust-report") {
      setDetailTab("trust");
    } else if (focusPanel === "reversibility") {
      setDetailTab("reversibility");
    }
    window.requestAnimationFrame(() => {
      document.getElementById(`job-item-${focusJobId}`)?.scrollIntoView({
        behavior: "smooth",
        block: "nearest",
      });
    });
  }, [focusJobId, focusPanel, jobs]);

  useEffect(() => {
    if (!selectedId || !liveJob || detailRead.id !== selectedId || detailRead.state !== "read") {
      setMappingProof(null);
      return;
    }
    const fromJob = asMappingProof(liveJob.mapping_proof);
    if (fromJob) {
      setMappingProof(fromJob);
      return;
    }
    let cancelled = false;
    void fetchJobMappingProof(selectedId)
      .then((res) => {
        if (cancelled) return;
        setMappingProof(asMappingProof(res.mapping_proof));
      })
      .catch(() => {
        if (!cancelled) setMappingProof(null);
      });
    return () => {
      cancelled = true;
    };
  }, [selectedId, liveJob, detailRead]);

  useEffect(() => {
    // A deep link owns the selection: while the requested job has not reached
    // the list, do not auto-pick the newest job in its place.
    if (deepLinkPending(focusJobId, appliedFocusRef.current)) return;
    const pin = pinnedJobRef.current;
    if (pin && pin === focusJobId && selectedId !== pin) return;
    if (pin && selectedId === pin) {
      if (filtered.some((j) => j._id === pin)) {
        pinnedJobRef.current = null;
        window.requestAnimationFrame(() => {
          document.getElementById(`job-item-${pin}`)?.scrollIntoView({
            behavior: "smooth",
            block: "nearest",
          });
        });
      }
      return;
    }
    // The open drawer keeps the run the operator opened, listed or not.
    if (selectedId && !mobileListOpen) return;
    const next = nextListSelection(selectedId, filtered.map((j) => j._id));
    if (next && next !== selectedId) {
      setSelectedId(next);
      setExplicitPick(false);
    }
  }, [filter, filtered, selectedId, focusJobId, mobileListOpen]);

  // Feed the selected job into Datawrap Pilot so NL triage uses the real job ID.
  useEffect(() => {
    const job = jobs.find((j) => j._id === selectedId);
    if (!job) return;
    const dest = job.destination_collection || job.destination_database || job.destination_type || "destination";
    setActiveData((prev) => ({
      name: prev?.name || (job.source_name || "").trim() || "job",
      filename: prev?.filename,
      columns: prev?.columns || [],
      row_count: job.records_processed ?? prev?.row_count ?? 0,
      samples: prev?.samples,
      schema: prev?.schema,
      preflight_run_id: prev?.preflight_run_id,
      job_id: job._id,
      validation_status: job.status,
      route: `${jobSourceLabel(job)} → ${dest}`,
      blockers: job.error ? [job.error] : prev?.blockers,
    }));
  }, [jobs, selectedId, setActiveData]);

  useEffect(() => {
    if (!selectedId) {
      setLiveJob(null);
      setDetailLoading(false);
      setEvidenceDrawer(null);
      return;
    }
    let cancelled = false;
    const listed = jobsRef.current.find((j) => j._id === selectedId);
    // Optimistic hydrate from list so the detail pane never goes blank on slow/404 get.
    if (listed) {
      setLiveJob((prev) => ({
        ...(prev && prev._id === selectedId ? prev : {}),
        ...(listed as unknown as JobDetailRecord),
        _id: listed._id,
        status: listed.status,
        progress_pct: listed.progress_pct ?? 0,
        records_processed: listed.records_processed ?? 0,
        message: listed.message || listed.error || "",
      }));
    } else {
      // A job not in the loaded list (a run the scheduler just fired, a link):
      // the previous job's detail must not stand in for it while this loads.
      // Its actions (Open Validate, Sync now) would act on that other job.
      setLiveJob((prev) => (prev && prev._id === selectedId ? prev : null));
      setDetailLoading(true);
    }
    setDetailRead({ id: selectedId, state: "pending" });
    const readDetail = () => fetchJob(selectedId);
    readDetail()
      .catch(() => new Promise<void>((resolve) => window.setTimeout(resolve, JOB_DETAIL_RETRY_MS)).then(() => {
        if (cancelled) throw new Error("selection changed");
        return readDetail();
      }))
      .then((job) => {
        if (cancelled) return;
        setLiveJob(job);
        setDetailRead({ id: selectedId, state: "read" });
      })
      .catch(() => {
        if (cancelled) return;
        // Keep list snapshot if detail endpoint fails (workspace/isolation edge cases).
        if (!listed) setLiveJob(null);
        setDetailRead({ id: selectedId, state: "failed" });
      })
      .finally(() => {
        if (cancelled) return;
        setDetailLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [selectedId, detailNonce]);

  // Reconciliation / Gate-8 land on the job record at completion; the list
  // row does not carry them, so a run that finishes while selected re-reads.
  const listedStatus = jobs.find((j) => j._id === selectedId)?.status;
  const shownStatusRef = useRef<{ id: string | null; status: string | undefined } | null>(null);
  useEffect(() => {
    const prev = shownStatusRef.current;
    shownStatusRef.current = { id: selectedId, status: listedStatus };
    if (prev && prev.id === selectedId && jobDetailNeedsRefetch(prev.status, listedStatus)) {
      setDetailNonce((n) => n + 1);
    }
  }, [selectedId, listedStatus]);

  const refreshJobsAndDetail = useCallback(() => {
    onRefresh?.();
    setPageRefresh((value) => value + 1);
    setDetailNonce((n) => n + 1);
  }, [onRefresh]);

  useEffect(() => {
    if (!selectedId) return;
    const listed = jobs.find((j) => j._id === selectedId);
    if (!listed) return;
    setLiveJob((prev) => {
      if (!prev || prev._id !== selectedId) return prev;
      return {
        ...prev,
        status: listed.status,
        progress_pct: listed.progress_pct ?? prev.progress_pct,
        records_processed: listed.records_processed ?? prev.records_processed,
        message: listed.message || listed.error || prev.message,
      };
    });
  }, [jobs, selectedId]);

  // The last listed copy of the selected run keeps the open drawer showing it
  // after a refetch drops it from the page.
  const lastSelectedRef = useRef<TransferJob | undefined>(undefined);
  const listedSelected = jobs.find((j) => j._id === selectedId);
  if (listedSelected) lastSelectedRef.current = listedSelected;
  else if (lastSelectedRef.current?._id !== selectedId) lastSelectedRef.current = undefined;
  const selected = listedSelected ?? lastSelectedRef.current;
  const isLive = Boolean(selected && LIVE_JOB_STATUSES.has(selected.status));
  // The drawer's trust score defers to the Trust Report verdict, the same read
  // the Run step makes, so the two screens never disagree about a run.
  const drawerVerification = useRunVerification(
    selected?._id ?? "",
    liveJob ?? selected ?? {},
    Boolean(selected) && !isLive,
  );

  useEffect(() => {
    if (!counts.running || !onRefresh) return;
    const timer = window.setInterval(onRefresh, 5000);
    return () => window.clearInterval(timer);
  }, [counts.running, onRefresh]);

  const handleComplete = useCallback(() => {
    onRefresh?.();
  }, [onRefresh]);

  const handleRetry = useCallback(async (jobId: string | null = selectedId) => {
    if (!jobId) return;
    // Retry starts a new write job: always confirmed in the app dialog (review UI2 #3).
    const target = recentJobs.find((j) => j._id === jobId) ?? pageHistory?.jobs.find((j) => j._id === jobId);
    const accepted = await confirm({
      title: "Retry this job from the start?",
      message: "A new job reads the source again from the beginning and writes to the destination.",
      confirmLabel: "Retry from start",
      cancelLabel: "Keep as is",
      facts: [
        { label: "Job", value: target ? jobDisplayName(target, nameOverrides[target._id]) : shortJobId(jobId) },
        { label: "Job ID", value: shortJobId(jobId) },
      ],
    });
    if (!accepted) return;
    setRetrying(true);
    try {
      const result = await retryJob(jobId);
      toast({ title: "Retry started", message: "Watching new job in Job Theater.", tone: "success" });
      setSelectedId(result.job_id);
      onRefresh?.();
    } catch (e) {
      if (e instanceof RetryRefusedError) {
        // Retry re-reads the source from zero; the rows this attempt already
        // committed would land a second time. Resume is the safe action.
        toast({
          title: "Retry refused \u2014 it would duplicate committed rows",
          message: `${e.message} Use Resume from checkpoint instead.`,
          tone: "warning",
        });
        setRetrying(false);
        return;
      }
      const msg = e instanceof Error ? e.message : "Retry failed";
      // ERR-38: decided on the API's code (object.upload_expired), not on
      // words in the message; the page stays put and the toast names the step.
      if (isUploadExpired(errorCodeOf(e))) {
        toast({ title: "Re-upload required", message: msg, tone: "warning" });
      } else {
        toast({ title: "Retry failed", message: msg, tone: "error" });
      }
    } finally {
      setRetrying(false);
    }
  }, [selectedId, onRefresh, onStartTransfer, toast, confirm, recentJobs, pageHistory, nameOverrides]);

  const focusJob = useCallback((jobId: string) => {
    const id = jobId.trim();
    if (!id) return;
    pinnedJobRef.current = id;
    setFilter("all");
    setJobSearch("");
    setCreatedFrom("");
    setCreatedTo("");
    grid.resetFacets();
    setPageIndex(0);
    setSelectedId(id);
    setExplicitPick(true);
    onRefresh?.();
    setPageRefresh((value) => value + 1);
    window.requestAnimationFrame(() => {
      document.getElementById(`job-item-${id}`)?.scrollIntoView({
        behavior: "smooth",
        block: "nearest",
      });
    });
  }, [onRefresh, grid.resetFacets]);

  const handleSync = useCallback(async (mode: "sync" | "full") => {
    if (!selectedId) return;
    setRetrying(true);
    try {
      const staged = await stageJobSync(selectedId, mode);
      const reason = staged.preview?.confirm_reason || (mode === "full" ? "Full re-sync using the signed contract" : "Sync now using the signed contract");
      const contractId = String(liveJob?.transfer_request?.contract_id || "").trim();
      const labels = jobEndpointLabels(liveJob, {
        source: liveJob?.source_name || "",
        dest: jobDestinationPath(liveJob),
      });
      const accepted = await confirm({
        title: mode === "full" ? "Re-sync from the start" : "Sync now",
        message: [
          staged.preview?.note || "This starts one child job from the signed contract.",
          staged.preview?.destructive ? "This replaces the destination." : "",
        ].filter(Boolean).join(" "),
        confirmLabel: mode === "full" ? "Re-sync" : "Sync now",
        cancelLabel: "Cancel",
        tone: staged.preview?.destructive ? "danger" : "default",
        facts: [
          { label: "Contract", value: contractId || "Signed contract on this job" },
          { label: "Source", value: labels.source || "Source on this job" },
          { label: "Destination", value: labels.dest || "Destination on this job" },
          {
            label: "Mode",
            value: formatSyncModeLabel(staged.preview?.sync_mode || liveJob?.sync_mode || liveJob?.transfer_request?.sync_mode),
          },
        ],
      });
      if (!accepted) return;
      const confirmed = await confirmCopilotAction({ ack_id: staged.ack_id, reason });
      setBlockingJob(null);
      if (confirmed.job_id) focusJob(confirmed.job_id);
      toast({
        title: confirmed.idempotent ? "Sync already started" : (mode === "full" ? "Full re-sync started" : "Sync started"),
        message: confirmed.job_id
          ? `Triggered from ${shortJobId(selectedId)}. Open the new job to follow it.`
          : "One child job. A second click does not start another run.",
        tone: "success",
      });
    } catch (e) {
      if (e instanceof SyncAlreadyRunningError && e.existingJobId) {
        setBlockingJob({
          id: e.existingJobId,
          status: e.existingStatus,
          createdAt: e.existingCreatedAt,
        });
        focusJob(e.existingJobId);
        toast({
          title: "Already running",
          message: `Already running: ${shortJobId(e.existingJobId)} (View)`,
          tone: "warning",
        });
        return;
      }
      const msg = e instanceof Error ? e.message : "Sync failed";
      toast({ title: "Sync failed", message: msg, tone: "error" });
    } finally {
      setRetrying(false);
    }
  }, [selectedId, toast, confirm, liveJob, focusJob]);

  // ── Operations grid: display order, KPIs, command-bar actions ──
  // One load state for the list (P0-3): a failed or unanswered first read is
  // never "No transfer jobs yet", and its counts are never printed as 0.
  const firstPageLoaded = !onLoadPage || pageHistory != null;
  const listState = listLoadState({
    loading: pageLoading,
    error: firstPageLoaded ? "" : pageError,
    loaded: firstPageLoaded,
    count: jobs.length + (firstPageLoaded ? (history?.total ?? 0) : 0),
  });
  const noJobsYet = listState === "empty";
  const listCountsUnknown = countsUnknown(listState);
  const gridName = useCallback(
    (job: TransferJob) => jobDisplayName(job, nameOverrides[job._id]),
    [nameOverrides],
  );
  // The Trust Report's verdict per finished row (one read per page).
  const verdictRows = useJobVerdicts(filtered);
  const gridJobs = useMemo(
    () => sortJobsForGrid(verdictRows, grid.sort, { name: gridName }),
    [verdictRows, grid.sort, gridName],
  );
  const panelOpen = Boolean(selectedId) && !mobileListOpen;
  const openJob = useCallback((jobId: string) => {
    setSelectedId(jobId);
    setExplicitPick(true);
    setMobileListOpen(false);
  }, []);
  const jobRunGate = useWriteGate(PERMISSIONS.jobRun);
  // D204: the rebaseline endpoint enforces connector.write; so does the control.
  const baselineGate = useWriteGate(PERMISSIONS.connectorWrite, "accept the destination as the baseline");
  const baselineOffer = jobBaselineAcceptOffer(liveJob, baselineGate.allowed);
  const pickJob = useCallback((jobId: string) => {
    setSelectedId(jobId);
    setExplicitPick(true);
  }, []);
  // Old APIs neither count nor filter attention and facets: do not offer them.
  const serverFacets = !onLoadPage || (history?.attentionCount !== undefined && !attentionRefused);
  const kpis = useJobsKpis({
    running: counts.running,
    failed: counts.failed,
    attention: history?.attentionCount,
    refreshKey: pageRefresh,
  });
  const runActions = useJobRunActions({
    selected: explicitPick ? jobs.find((j) => j._id === selectedId) : undefined,
    rows: gridJobs,
    displayName: gridName,
    retry: (jobId) => handleRetry(jobId),
    syncNow: () => handleSync("sync"),
    busy: retrying,
    open: openJob,
    onRefresh: refreshJobsAndDetail,
  });
  // The command menu lists what can be done to the selected job first (UI pass 2).
  const runActionsRef = useRef(runActions);
  runActionsRef.current = runActions;
  // Only a job the person picked, on the visible Jobs screen, with its detail open (review UI2 #3).
  const commandJob = selectionCommandsEnabled({ active, explicitPick, panelOpen }) && selected && selectedId === selected._id ? selected : null;
  useEffect(() => {
    if (!commandJob) return undefined;
    const items = runActionsRef.current.rowMenuItems(commandJob).filter((item) => !item.disabled && item.id !== "open");
    return setSelectionActions({
      title: `Selected job · ${gridName(commandJob)}`,
      actions: [
        {
          id: "trust-report",
          label: "Open Trust Report",
          icon: "verify",
          run: () => { window.location.hash = hashForScreen("jobs", { jobId: commandJob._id, panel: "trust-report" }); },
        },
        ...items.map((item) => ({
          id: item.id,
          label: item.label,
          icon: (item.id === "copy" ? "copy" : item.id === "retry" ? "refresh" : item.id === "cancel" ? "x" : undefined) as IconName | undefined,
          tone: item.tone === "danger" ? "danger" as const : undefined,
          run: item.onSelect,
        })),
      ],
    });
    // gridName is stable for a job's name; status changes which actions apply.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [commandJob?._id, commandJob?.status, commandJob?.name]);
  const engineOptions = useMemo(() => {
    const seen = [...recentJobs, ...(pageHistory?.jobs ?? [])];
    return {
      sources: Array.from(new Set(seen.map((j) => j.source_type).filter(Boolean))),
      destinations: Array.from(new Set(seen.map((j) => j.destination_type).filter(Boolean))),
    };
  }, [recentJobs, pageHistory]);

  const handleResume = useCallback(async () => {
    if (!selectedId) return;
    const gapRecovery = Boolean(liveJob?.cdc_cursor_gap);
    if (!liveJob?.checkpoint && !gapRecovery) return;
    setResuming(true);
    try {
      const res = await resumeJob(selectedId);
      // Full refresh restarts rather than continuing; promising a batch offset
      // it will not use is the kind of detail that erodes trust in the report.
      toast({
        title: res.restarted ? "Transfer restarted" : "Resume started",
        message:
          res.message
          || (res.restarted
            ? (gapRecovery
              ? "CDC cursor-gap recovery restarted — not a checkpoint continuation. Purged-window events are gone."
              : "Full refresh re-run from the beginning — it replaces the destination.")
            : `Resuming from batch ${liveJob?.checkpoint?.chunk_index ?? 0} (${checkpointCommittedPhrase(liveJob?.checkpoint) || "no rows committed yet"}).`),
        tone: "success",
      });
      onRefresh?.();
    } catch (e) {
      const msg = e instanceof Error ? e.message : "Resume failed";
      // ERR-38: decided on the API's code (object.upload_expired), not on
      // words in the message; the page stays put and the toast names the step.
      if (isUploadExpired(errorCodeOf(e))) {
        toast({ title: "Re-upload required", message: msg, tone: "warning" });
      } else {
        toast({ title: "Resume failed", message: msg, tone: "error" });
      }
    } finally {
      setResuming(false);
    }
  }, [selectedId, liveJob?.checkpoint, liveJob?.cdc_cursor_gap, onRefresh, onStartTransfer, toast]);

  const beginRename = useCallback((job: TransferJob) => {
    setRenamingId(job._id);
    setRenameDraft(jobDisplayName(job, nameOverrides[job._id]));
    setRenameError(null);
  }, [nameOverrides]);

  const cancelRename = useCallback(() => {
    setRenamingId(null);
    setRenameDraft("");
    setRenameError(null);
  }, []);

  const onRenameDraftChange = useCallback((value: string, jobId: string) => {
    setRenameDraft(value);
    const current = jobs.find((j) => j._id === jobId);
    if (!current) {
      setRenameError(null);
      return;
    }
    const trimmed = value.trim();
    if (!trimmed) {
      setRenameError("Job name cannot be empty");
      return;
    }
    const currentName = jobDisplayName(current, nameOverrides[jobId]);
    if (normalizeJobName(trimmed) === normalizeJobName(currentName)) {
      setRenameError(null);
      return;
    }
    setRenameError(duplicateJobNameError(trimmed, jobId, jobs, nameOverrides));
  }, [jobs, nameOverrides]);

  const commitRename = useCallback(async (jobId: string) => {
    const next = renameDraft.trim();
    if (!next) {
      setRenameError("Job name cannot be empty");
      return;
    }
    const conflict = duplicateJobNameError(next, jobId, jobs, nameOverrides);
    if (conflict) {
      setRenameError(conflict);
      return;
    }
    setRenameSaving(true);
    setRenameError(null);
    try {
      const updated = await renameJob(jobId, next);
      setNameOverrides((prev) => ({ ...prev, [jobId]: updated.name || next }));
      setLiveJob((prev) => (prev && prev._id === jobId ? { ...prev, name: updated.name || next } : prev));
      setRenamingId(null);
      setRenameDraft("");
      toast({ title: "Job renamed", message: `Saved as “${updated.name || next}”.`, tone: "success" });
      onRefresh?.();
    } catch (e) {
      const msg = e instanceof Error ? e.message : "Could not save name";
      if (/already exists/i.test(msg)) {
        setRenameError("This name already exists");
      } else {
        toast({ title: "Rename failed", message: msg, tone: "error" });
      }
    } finally {
      setRenameSaving(false);
    }
  }, [renameDraft, jobs, nameOverrides, onRefresh, toast]);

  // Reset rename when switching jobs (do not clear while editing the same job).
  const prevSelectedRef = useRef<string | null>(null);
  useEffect(() => {
    if (prevSelectedRef.current === selectedId) return;
    prevSelectedRef.current = selectedId;
    setRenamingId(null);
    setRenameDraft("");
    setRenameError(null);
  }, [selectedId]);

  const jobMappings = readJobMappings(liveJob);
  const columnTypes = liveJob?.transfer_request?.column_types ?? {};
  const ddlLog = liveJob?.ddl_executed ?? liveJob?.ddl_log ?? [];
  const sessionEvents = selectedId ? readJobEventLog(selectedId) : [];
  const eventLog = presentStoredEventLog(
    // Server lines are stamped in UTC; the session copy is already local.
    (liveJob?.event_log?.length ? localizeServerEventLog(liveJob.event_log) : sessionEvents) ?? [],
    liveJob,
  );
  const logLineCount = eventLog.length + ddlLog.length;
  // The list row is slim. Its trust, mappings, and posture are not the detail
  // record, and painting them makes the drawer jump when the full read lands.
  const detailEvidence = detailRead.id === selectedId ? detailRead.state : "pending";
  const mappingCount = detailEvidence === "read"
    ? (jobMappings.length || Object.keys(columnTypes).length)
    : 0;
  const streamHealth = readJobStreams(liveJob);
  const streamNames = readJobStreamNames(liveJob);
  const multiStream = streamNames.length >= 2;
  const routeLabels = jobEndpointLabels(liveJob ?? selected, {
    source: liveJob?.source_name || selected?.source_name || "",
    // Only the parts the job has; empty falls back to jobEndpointLabels' own label.
    dest: jobDestinationPath(liveJob ?? selected),
  });
  const explanationText = presentStoredExplanation(liveJob?.explanation, liveJob);
  const rejectedCount = readRejectedRows(liveJob);
  const coercedCount = readCoercedNullRows(liveJob);
  const rejectedDetails = readRejectedDetails(liveJob);
  const recon = presentMultiStreamGate8(
    liveJob?.reconciliation,
    liveJob?.destination_summary,
  );
  const gate8 = classifyGate8Status(recon);
  const destMetric = destHeadline(liveJob);
  const jobDuration = formatJobDuration(liveJob?.started_at, liveJob?.completed_at);
  const triggeredBy = liveJob?.triggered_by || liveJob?.created_by || "";
  const syncModeLabel = formatSyncModeLabel(
    liveJob?.sync_mode || liveJob?.transfer_request?.sync_mode,
  );
  const jobPreflight = liveJob?.preflight;
  const absentLabel = absentEvidenceLabel(detailRead.id === selectedId ? detailRead.state : "pending");
  /**
   * Jobs → Studio for the selected job. Only that job's own record seeds the
   * intent: a detail still loading for it must not lend another job's gates
   * or mappings. A schedule-fired job reopens its own route with its schedule
   * id, so Validate re-signs that schedule (QA 2026-11-06: a failed schedule
   * run opened an unrelated 1M-row transfer, and its recovery was blocked).
   */
  const openJobInStudio = useCallback((step: "validate" | "map", extra?: Partial<JobsStudioIntent>) => {
    const jobId = selectedId || liveJob?._id || undefined;
    const own = liveJob && liveJob._id === jobId ? liveJob : null;
    const rules = jobStudioDataRules(own);
    const decision = decideStudioRecovery({
      job: own,
      activeWorkspaceId: getActiveWorkspaceId(),
      knownConnectorIds: [],
      connectorsLoaded: false,
      authenticated: Boolean(readSession()),
    });
    if (decision.action === "refuse") {
      clearStudioRecovery();
      openStudio({
        step: "source",
        replaceRoute: true,
        refused: decision.reason,
        sourceSql: "",
        primaryKey: "",
        cursorColumn: "",
        sourceTable: "",
        destTable: "",
        destDatabase: "",
        shapeSteps: [],
        procedureParams: {},
      });
      toast({
        title: decision.reason === "unauthenticated" ? "Sign in required" : "Job is in another workspace",
        message: decision.reason === "wrong_workspace"
          ? "Transfer Studio was cleared. Switch workspace before opening this job."
          : "Sign in before opening this job in Transfer Studio.",
        tone: "warning",
      });
      return;
    }
    const fields = decision.fields;
    const mappings: RepairMapping[] = (own ? jobRepairMappings : fields.mappings) as RepairMapping[];
    openStudio({
      step,
      jobId,
      replaceRoute: true,
      mappings,
      preflight: own?.preflight,
      validationMode: rules.validationMode || undefined,
      schemaPolicy: rules.schemaPolicy || undefined,
      deliveryGuarantee: own ? jobStudioDeliveryGuarantee(own) || undefined : undefined,
      scheduleId: fields.scheduleId || undefined,
      sourceConnectorId: fields.sourceConnectorId || undefined,
      destConnectorId: fields.destConnectorId || undefined,
      sourceTable: fields.sourceTable || undefined,
      destTable: fields.destTable || undefined,
      destDatabase: fields.destDatabase || undefined,
      syncMode: fields.syncMode || undefined,
      sourceReadMode: fields.sourceReadMode,
      sourceSql: fields.sourceSql,
      primaryKey: fields.primaryKey,
      cursorColumn: fields.cursorColumn,
      rowLimit: fields.rowLimit,
      workspaceId: fields.workspaceId || undefined,
      shapeSteps: fields.shapeSteps,
      procedureParams: fields.procedureParams,
      ...extra,
    });
  }, [openStudio, selectedId, liveJob, jobRepairMappings, toast]);
  const openValidateInStudio = useCallback(
    (extra?: Partial<JobsStudioIntent>) => openJobInStudio("validate", extra),
    [openJobInStudio],
  );
  const openMapInStudio = useCallback(
    (extra?: Partial<JobsStudioIntent>) => openJobInStudio("map", extra),
    [openJobInStudio],
  );
  const destSummary = (liveJob?.destination_summary ?? {}) as Record<string, unknown>;
  const checksumNote = presentChecksumNote(destSummary.checksum_note, liveJob);
  const loadHistory =
    liveJob?.load_history_report
    || (destSummary.load_history_report && typeof destSummary.load_history_report === "object"
      ? destSummary.load_history_report as NonNullable<JobDetailRecord["load_history_report"]>
      : undefined);
  const writerRps = liveJob?.records_per_second
    ?? (typeof destSummary.records_per_second === "number" ? destSummary.records_per_second : undefined);
  const writerChunkSize = liveJob?.chunk_size
    ?? (typeof destSummary.chunk_size === "number" ? destSummary.chunk_size : undefined);
  const hasWriterEvidence = Boolean(
    Object.keys(destSummary).length
    || writerRps != null
    || writerChunkSize != null
    || loadHistory
    || liveJob?.chunk_current != null
    || liveJob?.checkpoint,
  );
  const showQuarantineTab = Boolean(
    liveJob
    && (
      liveJob.status === "failed"
      || liveJob.status === "completed_with_quarantine"
      || rejectedCount > 0
    ),
  );
  const failureHint = liveJob?.error
    ? inferTransferFailureHint(
      liveJob.error,
      liveJob.error_code,
      liveJob.error_title,
      liveJob.error_fix,
      liveJob.error_confidence,
    )
    : null;
  // Decided on the API's code, never on the error text.
  const duplicateKeyFailure = isDuplicateKeyError(failureHint?.code || liveJob?.error_code);

  // Reset tabs only when the operator picks a different job.
  useEffect(() => {
    if (!selectedId) {
      setDetailTab("detail");
      return;
    }
    const listed = jobs.find((j) => j._id === selectedId);
    setDetailTab(
      defaultDetailTab(listed?.status ?? "completed", listed?.status === "completed_with_quarantine" ? 1 : 0),
    );
    // jobs intentionally omitted — list polling must not yank the active tab
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [selectedId]);

  useEffect(() => {
    if (detailTab === "quarantine" && !showQuarantineTab) {
      setDetailTab("detail");
    }
  }, [detailTab, showQuarantineTab]);

  const timelineEntries = useMemo(
    () =>
      liveJob && selected
        ? buildJobTimeline({
            createdAt: selected.created_at,
            startedAt: liveJob.started_at,
            completedAt: liveJob.completed_at,
            status: selected.status,
            retryOf: selected.retry_of,
            phases: presentJobPhases(liveJob.phases, liveJob),
            notifications: liveJob.notifications,
            rejectedRows: liveJob.rejected_rows,
            coercedNullRows: coercedCount,
          })
        : [],
    [liveJob, selected],
  );

  return (
    <PageShell
      fit
      className="df2-page-jobs"
      title="Jobs"
      kicker="Operations"
      description="Live progress, phases, quarantine, and Gate-8 proof for every transfer."
    >
      <PageFrame className="df2-jobs-workspace df2-jobs-workspace-v3 df2-jobs-workspace-grid">
        {noJobsYet ? (
          <EmptyState
            page
            icon="jobs"
            title="No transfer jobs yet"
            description="Run a transfer from Transfer Studio — live batch progress, phases, and proof reports appear here."
            action={
              onStartTransfer ? (
                <Button
                  variant="primary"
                  onClick={() => openStudio()}
                  leadingIcon={<DtIcon name="transfer" size={14} />}
                >
                  Open Transfer Studio
                </Button>
              ) : undefined
            }
          />
        ) : (
          <>
            {/* Counts the list has not read are never printed: tiles load as skeletons, and a failed read shows the error below instead. */}
            {listState === "loading" ? (
              <SkeletonTiles count={4} label="Loading job counts" className="df2-jobs-kpis" />
            ) : listState === "error" ? null : (
              <PageMetricsRow className="df2-jobs-kpis" metrics={kpis} columns={4} compact />
            )}
            <JobsToolbar
              search={jobSearch}
              onSearch={changeSearch}
              pivot={filter}
              onPivot={changeFilter}
              counts={listCountsUnknown ? {} : {
                all: counts.all,
                running: counts.running,
                completed: counts.completed,
                failed: counts.failed,
                attention: history?.attentionCount,
              }}
              showAttention={serverFacets}
              onRefresh={onRefresh ? refreshJobsAndDetail : undefined}
              rerun={runActions.rerun}
              cancel={runActions.cancel}
              exportCsv={runActions.exportCsv}
              columns={grid.columns}
              onToggleColumn={grid.toggleColumn}
              density={grid.density}
              onDensity={grid.setDensity}
              onJournals={() => setJournalsOpen(true)}
            />
            <JobsFilterChips
              facets={grid.facets}
              onFacets={changeFacets}
              sourceTypes={engineOptions.sources}
              destinationTypes={engineOptions.destinations}
              dateFrom={createdFrom}
              dateTo={createdTo}
              onDates={(from, to) => { setPageIndex(0); setCreatedFrom(from); setCreatedTo(to); }}
              onCustomDates={() => setDateFilterOpen(true)}
              showFacets={serverFacets}
            />

            {dateFilterOpen && (
              <section className="df2-jobs-date-filter" aria-label="Filter jobs by creation date">
                <label>
                  <span>Created from (UTC)</span>
                  <input
                    type="date"
                    className="df2-input"
                    value={createdFrom}
                    max={createdTo || undefined}
                    onChange={(event) => { setPageIndex(0); setCreatedFrom(event.target.value); }}
                  />
                </label>
                <label>
                  <span>Created to (UTC)</span>
                  <input
                    type="date"
                    className="df2-input"
                    value={createdTo}
                    min={createdFrom || undefined}
                    onChange={(event) => { setPageIndex(0); setCreatedTo(event.target.value); }}
                  />
                </label>
                <span className="df2-jobs-date-filter-note">Dates use UTC calendar days.</span>
                <Button
                  size="sm"
                  variant="ghost"
                  disabled={!createdFrom && !createdTo}
                  onClick={() => { setPageIndex(0); setCreatedFrom(""); setCreatedTo(""); }}
                >
                  Clear dates
                </Button>
              </section>
            )}

            {listState === "loading" ? (
              <SkeletonTable rows={6} columns={5} label="Loading job history" />
            ) : listState === "error" ? (
              <ErrorState
                title="Couldn't load job history"
                message={pageError}
                onRetry={() => setPageRefresh((value) => value + 1)}
                retrying={pageLoading}
              />
            ) : (
            <JobsGrid
              jobs={gridJobs}
              displayName={gridName}
              selectedId={explicitPick ? selectedId : null}
              columns={grid.columns}
              density={grid.density}
              sort={grid.sort}
              onSortChange={grid.setSort}
              onSelect={pickJob}
              onOpen={openJob}
              rowActions={{ menuItems: runActions.rowMenuItems }}
              loading={pageLoading}
              error={pageError}
              onRetry={() => setPageRefresh((value) => value + 1)}
              emptyTitle={jobSearch || createdFrom || createdTo ? "No matches" : "No jobs in this view"}
              emptyDescription={
                jobSearch
                  ? `No jobs match "${jobSearch}".`
                  : createdFrom || createdTo
                    ? "No jobs were created in this date range."
                    : filter === "attention"
                      ? "Nothing needs attention: no failed runs and no failed verification in this filter."
                      : `No ${filter === "all" ? "" : filter} jobs in this filter.`
              }
              sortNote={isDefaultJobsGridSort(grid.sort) ? undefined : "Sorted within this page. Paging stays newest first."}
              totalRows={onLoadPage && pageHistory ? filteredTotal : undefined}
              notice={attentionRefused ? "Needs attention is not available on this server. Showing all jobs." : undefined}
              rowOffset={onLoadPage && pageHistory ? pageIndex * pageSize : 0}
              footer={
                <>
                  {windowNote && <p className="df2-jobs-v3-window-note">{windowNote}</p>}
                  {onLoadPage && pageHistory && !pageError && (
                    <JobsGridFooter
                      filteredTotal={filteredTotal}
                      pageIndex={pageIndex}
                      pageSize={pageSize}
                      shown={filtered.length}
                      loading={pageLoading}
                      onPageSize={(size) => { setPageIndex(0); setPageSize(size); }}
                      onPage={setPageIndex}
                    />
                  )}
                </>
              }
            />
            )}
            <JobDetailPanel
              open={panelOpen}
              onClose={() => setMobileListOpen(true)}
              title={selected ? jobDisplayName({ ...selected, name: liveJob?.name || selected.name }, nameOverrides[selected._id]) : "Job"}
              subtitle={selected ? jobDetailSubtitle(selected) : undefined}
              headerExtra={selected ? (
                <>
                  <span className={jobStatusBadgeClass(presentedJobStatus(selected))}>
                    {jobStatusLabel(presentedJobStatus(selected))}
                  </span>
                  <SelectedVerdict row={verdictRows.find((row) => row._id === selected._id) ?? selected} />
                </>
              ) : undefined}
            >
              <section className="df2-jobs-v3-detail" aria-label="Job detail">
                {selectedId && (
                  <button
                    ref={mobileBackRef}
                    type="button"
                    className="df2-jobs-v3-back"
                    onClick={() => setMobileListOpen(true)}
                  >
                    <DtIcon name="jobs" size={14} /> All jobs
                  </button>
                )}
                {blockingJob && (
                  <p className="df2-job-sync-block" role="status">
                    Already running: <span title={blockingJob.id}>{shortJobId(blockingJob.id)}</span>
                    {blockingJob.status ? ` (${jobStatusLabel(blockingJob.status)})` : ""}
                    {blockingJob.createdAt ? ` · ${blockingJob.createdAt}` : ""}
                    {" "}
                    <button type="button" className="df2-btn df2-btn-ghost df2-btn-sm" onClick={() => focusJob(blockingJob.id)}>
                      View
                    </button>
                  </p>
                )}
                {detailLoading && !selected && !liveJob ? (
                  <LoadingBlock title="Loading job details" size="md" variant="glass" />
                ) : isLive && selected ? (
                  <div className="df2-jobs-v3-live">
                    <div className="df2-jobs-v3-detail-identity">
                      <JobNameEditor
                        displayName={jobDisplayName(
                          { ...selected, name: liveJob?.name || selected.name },
                          nameOverrides[selected._id],
                        )}
                        editing={renamingId === selected._id}
                        draft={renameDraft}
                        error={renameError}
                        saving={renameSaving}
                        onBegin={() => beginRename({ ...selected, name: liveJob?.name || selected.name })}
                        onDraftChange={(v) => onRenameDraftChange(v, selected._id)}
                        onSave={() => void commitRename(selected._id)}
                        onCancel={cancelRename}
                      />
                      <JobLineageLinks
                        parentId={liveJob?.parent_job_id || selected.parent_job_id}
                        childId={liveJob?.last_sync_job_id || selected.last_sync_job_id}
                        onOpen={focusJob}
                      />
                    </div>
                    <JobTheater
                      jobId={selectedId!}
                      sourceLabel={routeLabels.source}
                      destLabel={routeLabels.dest}
                      sourceType={selected.source_type}
                      destType={selected.destination_type}
                      onComplete={handleComplete}
                      onFailed={handleComplete}
                      onCancelled={handleComplete}
                      onOpenJob={(jobId) => setSelectedId(jobId)}
                      onReplayJournal={onStartTransfer ? (journalId, journalStream) => openStudio({ step: "source", journalId, journalStream: journalStream || undefined }) : undefined}
                    />
                  </div>
                ) : liveJob && selected ? (
                  <div className={`df2-jobs-v3-summary ${selected.status === "failed" ? "is-failed" : "is-done"}`}>
                    <header className="df2-jobs-v3-summary-head">
                      <div className="df2-jobs-v3-summary-identity">
                        <div className="df2-jobs-v3-summary-title-line">
                          <JobNameEditor
                            displayName={jobDisplayName(
                              { ...selected, name: liveJob.name || selected.name },
                              nameOverrides[selected._id],
                            )}
                            editing={renamingId === selected._id}
                            draft={renameDraft}
                            error={renameError}
                            saving={renameSaving}
                            onBegin={() => beginRename({ ...selected, name: liveJob.name || selected.name })}
                            onDraftChange={(v) => onRenameDraftChange(v, selected._id)}
                            onSave={() => void commitRename(selected._id)}
                            onCancel={cancelRename}
                          />
                          <div className="df2-jobs-v3-summary-ids">
                            <span className={jobStatusBadgeClass(presentedJobStatus(liveJob))}>{jobStatusLabel(presentedJobStatus(liveJob))}</span>
                            <span
                              className={`df2-jobs-v3-summary-dest ${destMetricToneClass(destMetric)}`}
                              title={destMetric.title}
                            >
                              {destMetricCompact(destMetric)}
                            </span>
                            <CopyIdChip id={selected._id} label="Job" />
                          </div>
                        </div>
                        <div className="df2-jobs-v3-summary-route">
                          <ConnectorIcon id={selected.source_type} size={22} />
                          <div className="df2-jobs-v3-summary-endpoint">
                            <span>Source</span>
                            <strong title={routeLabels.source}>
                              {routeLabels.source}
                            </strong>
                          </div>
                          <DtIcon name="transfer" size={14} />
                          <ConnectorIcon id={selected.destination_type} size={22} />
                          <div className="df2-jobs-v3-summary-endpoint">
                            <span>Destination</span>
                            <strong title={routeLabels.dest}>
                              {routeLabels.dest}
                            </strong>
                          </div>
                        </div>
                        <JobLineageLinks
                          parentId={liveJob.parent_job_id || selected.parent_job_id}
                          childId={liveJob.last_sync_job_id || selected.last_sync_job_id}
                          onOpen={focusJob}
                        />
                      </div>
                    </header>

                    <div className="df2-jobs-detail-card">
                      <div className="df2-jobs-detail-tabs" role="tablist" aria-label="Job detail sections">
                        {(
                          [
                            { id: "detail" as const, label: "Detail", icon: "activity" },
                            { id: "mapping" as const, label: "Mapping", icon: "connectors", count: mappingCount || undefined },
                            { id: "quarantine" as const, label: "Quarantine", icon: "alert", count: rejectedCount || undefined, hidden: !showQuarantineTab },
                            { id: "trust" as const, label: "Trust Report", icon: "shield" },
                            { id: "reversibility" as const, label: "Reversibility", icon: "refresh" },
                            { id: "log" as const, label: "Log", icon: "jobs", count: logLineCount || undefined },
                          ] as const
                        ).filter((t) => !("hidden" in t && t.hidden)).map((tab) => (
                          <button
                            key={tab.id}
                            type="button"
                            role="tab"
                            id={`job-tab-${tab.id}`}
                            aria-selected={detailTab === tab.id}
                            aria-controls={`job-panel-${tab.id}`}
                            className={`df2-jobs-detail-tab${detailTab === tab.id ? " is-active" : ""}`}
                            onClick={() => setDetailTab(tab.id)}
                          >
                            <DtIcon name={tab.icon} size={14} />
                            <span>{tab.label}</span>
                            {"count" in tab && tab.count != null && tab.count > 0 && (
                              <em className="df2-jobs-detail-tab-count">{tab.count.toLocaleString()}</em>
                            )}
                          </button>
                        ))}
                      </div>

                      <div
                        className="df2-jobs-detail-panel"
                        role="tabpanel"
                        id={`job-panel-${detailTab}`}
                        aria-labelledby={`job-tab-${detailTab}`}
                      >
                        {detailTab === "detail" && (
                          <div className="df2-jobs-detail-pane">
                            <ConservationLedgerCard
                              job={liveJob}
                              onOpenValidate={() => openValidateInStudio()}
                            />
                            <RunCarryNotes job={liveJob} />
                            <JobJournalNote
                              job={liveJob}
                              onReplay={onStartTransfer ? (journalId, journalStream) => openStudio({ step: "source", journalId, journalStream: journalStream || undefined }) : undefined}
                            />
                            <SchemaFidelityNotes job={liveJob} />
                            <IdentityAlignmentNote job={liveJob} />
                            <JobTrustScoreCard
                              job={detailEvidence === "read" ? liveJob : {}}
                              unavailable={detailEvidence === "failed"}
                              verified={detailEvidence === "read" ? drawerVerification.verification.supportsSuccess : undefined}
                              onOpenGate8={recon ? () => setEvidenceDrawer("gate8") : undefined}
                              onOpenQuarantine={
                                showQuarantineTab ? () => setDetailTab("quarantine") : undefined
                              }
                              onOpenValidate={() => openValidateInStudio()}
                              onResume={
                                liveJob.checkpoint || liveJob.chunk_current != null
                                  ? () => void handleResume()
                                  : undefined
                              }
                            />
                              {(liveJob.cdc_plugin || liveJob.watermark || liveJob.cdc_delivery || liveJob.sync_mode === "cdc") && (
                                <CdcIncrementalSnapshotPanel jobId={selected._id} enabled />
                              )}

                            <JobsEvidenceList
                              absentLabel={absentLabel}
                              label="Evidence panels"
                              items={[
                                {
                                  id: "gate8",
                                  title: "Gate-8 reconcile",
                                  description: "Dest-before delta, row counts, and checksums",
                                  icon: "shield",
                                  meta: recon
                                    ? gate8.label
                                    : "Not captured",
                                  tone: recon
                                    ? (gate8.tone === "ok" ? "ok" : gate8.tone === "danger" ? "warn" : "warn")
                                    : "default",
                                  disabled: !recon,
                                  onOpen: () => setEvidenceDrawer("gate8"),
                                },
                                {
                                  id: "preflight",
                                  title: "Validate / preflight",
                                  description: "Gate results captured when this job ran",
                                  icon: "gate",
                                  meta: jobPreflight
                                    ? `${jobPreflight.passed_count}/${jobPreflight.total_gates} · ${jobPreflight.readiness_score}%`
                                    : "Not on job",
                                  tone: jobPreflight
                                    ? (jobPreflight.passed ? "ok" : "warn")
                                    : "default",
                                  disabled: !jobPreflight?.gates?.length,
                                  onOpen: () => setEvidenceDrawer("preflight"),
                                },
                                {
                                  id: "writer",
                                  title: "Writer & throughput",
                                  description: "RPS, phase timing, destination summary, load history",
                                  icon: "speed",
                                  meta: (() => {
                                    const phase =
                                      destSummary.phase_profile &&
                                      typeof destSummary.phase_profile === "object"
                                        ? (destSummary.phase_profile as PhaseProfileReport)
                                            .dominant_phase
                                        : "";
                                    if (writerRps != null && phase) {
                                      return `${Math.round(writerRps).toLocaleString()} r/s · ${phase}`;
                                    }
                                    if (writerRps != null) {
                                      return `${Math.round(writerRps).toLocaleString()} r/s`;
                                    }
                                    if (phase) return `bottleneck: ${phase}`;
                                    return loadHistory ? "Load history" : undefined;
                                  })(),
                                  disabled: !hasWriterEvidence,
                                  onOpen: () => setEvidenceDrawer("writer"),
                                },
                                {
                                  id: "run-meta",
                                  title: "Run metadata",
                                  description: "Operator, duration, sync mode, CDC lease & watermark",
                                  icon: "activity",
                                  meta: syncModeLabel !== "—" ? syncModeLabel : undefined,
                                  onOpen: () => setEvidenceDrawer("run-meta"),
                                },
                                {
                                  id: "timeline",
                                  title: "Phase timeline",
                                  description: "Queued → read → gates → write → reconcile",
                                  icon: "clock",
                                  meta: `${timelineEntries.length} events`,
                                  disabled: timelineEntries.length === 0,
                                  onOpen: () => setEvidenceDrawer("timeline"),
                                },
                                {
                                  id: "mapping-proof",
                                  title: mappingProof || mappingCount === 0 ? "Mapping proof" : "Column mappings",
                                  description: mappingProof
                                    ? "Column match evidence for this job"
                                    : "Stored column mappings; match proof not captured",
                                  icon: "layers",
                                  meta: mappingProof?.summary?.mapped_count != null
                                    ? `${mappingProof.summary.mapped_count} pairs`
                                    : mappingCount
                                      ? `${mappingCount} columns`
                                      : undefined,
                                  disabled: !mappingProof && mappingCount === 0,
                                  onOpen: () => {
                                    setDetailTab("mapping");
                                    setEvidenceDrawer(mappingProof ? "mapping-proof" : "mapping-table");
                                  },
                                },
                                {
                                  id: "event-log",
                                  title: "Event log",
                                  description: "Durable operator events for this job",
                                  icon: "activity",
                                  meta: eventLog.length ? `${eventLog.length} lines` : "Empty",
                                  disabled: eventLog.length === 0,
                                  onOpen: () => setEvidenceDrawer("event-log"),
                                },
                                {
                                  id: "ddl-log",
                                  title: "DDL & stream log",
                                  description: "Schema statements and stream progress lines",
                                  icon: "code",
                                  meta: ddlLog.length ? `${ddlLog.length} lines` : "Empty",
                                  disabled: ddlLog.length === 0,
                                  onOpen: () => setEvidenceDrawer("ddl-log"),
                                },
                                {
                                  id: "explanation",
                                  title: "Pipeline explanation",
                                  description: "Plain-language summary of what this transfer did",
                                  icon: "book",
                                  disabled: !liveJob.explanation,
                                  onOpen: () => setEvidenceDrawer("explanation"),
                                },
                              ]}
                            />

                            {liveJob.message && (
                              <dl className="df2-jobs-v3-summary-dl">
                                <div><dt>Latest message</dt><dd>{liveJob.message}</dd></div>
                              </dl>
                            )}

                            {liveJob.error && (
                              <div className="df2-jobs-v3-failure-panel" role="alert">
                                <header className="df2-jobs-v3-failure-head">
                                  <DtIcon name="alert" size={18} />
                                  <div>
                                    <strong>{failureHint?.title || liveJob.error_title || "What went wrong"}</strong>
                                    <span>
                                      {failureHint?.code === "destination_table_full" || failureHint?.code === "destination_disk_full"
                                        ? "Destination capacity blocked the load — quarantined cells below are separate data-quality findings, not the cause of this stop."
                                        : "Job stopped before completion — review the failure below and quarantined rows if any."}
                                    </span>
                                  </div>
                                </header>
                                <p className="df2-jobs-v3-failure-message">{liveJob.error}</p>
                                {(failureHint?.fix || liveJob.error_fix) && (
                                  <p className="df2-jobs-v3-failure-fix">
                                    <strong>
                                      {(failureHint?.confidence || "low") === "high"
                                        ? "Likely checks: "
                                        : (failureHint?.confidence || "low") === "medium"
                                          ? "Suggested checks: "
                                          : "Next step: "}
                                    </strong>
                                    {failureHint?.fix || liveJob.error_fix}
                                  </p>
                                )}
                                <dl className="df2-jobs-v3-failure-meta">
                                  {(liveJob.failed_at_phase || liveJob.phase) && (
                                    <div>
                                      <dt>Failed during</dt>
                                      <dd>
                                        {liveJob.failed_at_phase
                                          && !["failed", "cancelled"].includes(String(liveJob.failed_at_phase).toLowerCase())
                                          ? liveJob.failed_at_phase
                                          : (liveJob.phase === "failed" ? "load" : liveJob.phase)}
                                      </dd>
                                    </div>
                                  )}
                                  {(failureHint?.code || liveJob.error_code) && (
                                    <div>
                                      <dt>Error code</dt>
                                      <dd className="df2-mono">{failureHint?.code || liveJob.error_code}</dd>
                                    </div>
                                  )}
                                  {rejectedCount > 0 && (
                                    <div>
                                      <dt>Quarantined rows</dt>
                                      <dd>{rejectedCount.toLocaleString()} — validation findings isolated, not the load-stop cause unless noted above</dd>
                                    </div>
                                  )}
                                  {liveJob.records_processed_unknown && (
                                    <div>
                                      <dt>Rows kept</dt>
                                      <dd>Unknown — the destination count could not be attributed to this run</dd>
                                    </div>
                                  )}
                                  {!liveJob.records_processed_unknown && liveJob.records_processed != null && liveJob.records_processed > 0 && (
                                    <div>
                                      <dt>Progress before failure</dt>
                                      <dd>{liveJob.records_processed.toLocaleString()} rows processed</dd>
                                    </div>
                                  )}
                                </dl>
                                {showQuarantineTab && (
                                  <button
                                    type="button"
                                    className="df2-btn df2-btn-sm"
                                    onClick={() => setDetailTab("quarantine")}
                                  >
                                    Open Quarantine tab
                                  </button>
                                )}
                              </div>
                            )}

                            {liveJob.cdc_lease_conflict && (
                              <CdcLeaseConflictPanel
                                job={liveJob}
                                onResume={
                                  liveJob.checkpoint || liveJob.chunk_current != null
                                    ? () => void handleResume()
                                    : undefined
                                }
                                onOpenJob={(jobId) => setSelectedId(jobId)}
                              />
                            )}

                            <CdcCursorGapPanel
                              job={liveJob}
                              onResume={() => void handleResume()}
                            />
                            <CdcRetentionPanel
                              status={liveJob.cdc_retention_status}
                              resume={liveJob.cdc_retention_resume}
                              retained={liveJob.cdc_retention_retained}
                              message={liveJob.cdc_retention_message}
                              dialect={liveJob.cdc_retention_dialect}
                              cursorKey={liveJob.cdc_lease_cursor_key}
                              onResume={
                                liveJob.checkpoint || liveJob.chunk_current != null
                                  ? () => void handleResume()
                                  : undefined
                              }
                              hideGap={Boolean(liveJob.cdc_cursor_gap)}
                            />
                            {isJobSuccess(presentedJobStatus(selected)) && ((rejectedCount - coercedCount) > 0 || coercedCount > 0) && (
                              <div className="df2-data-integrity" role="note">
                                <header className="df2-data-integrity-head">
                                  <DtIcon name="alert" size={16} />
                                  <div>
                                    <strong>Completed with quarantine — not full fidelity</strong>
                                    <span>The transfer finished and data landed, but some rows were affected.</span>
                                  </div>
                                </header>
                                <div className="df2-data-integrity-metrics">
                                  <article className="df2-data-integrity-metric is-dropped">
                                    <strong>{Math.max(rejectedCount - coercedCount, 0).toLocaleString()}</strong>
                                    <span>Rows held out (quarantine)</span>
                                    <small>Not written to the primary table — not silently dropped or NULL-invented.</small>
                                  </article>
                                  <article className="df2-data-integrity-metric is-coerced">
                                    <strong>{coercedCount.toLocaleString()}</strong>
                                    <span>Values coerced to NULL</span>
                                    <small>coerce_null policy only — row kept with a NULL cell; original value not in primary.</small>
                                  </article>
                                </div>
                              </div>
                            )}

                            {selected.status === "failed" && (
                              <p className="df2-jobs-detail-actions-hint">
                                Recovery actions are pinned in the bar below this card.
                              </p>
                            )}
                          </div>
                        )}

                        {detailTab === "mapping" && (
                          <div className="df2-jobs-detail-pane">
                            <div className="df2-drawer-facts df2-jobs-map-overview">
                              <div className="df2-drawer-fact">
                                <span>Columns</span>
                                <strong>{detailEvidence === "read" ? mappingCount.toLocaleString() : detailEvidence === "failed" ? "—" : "Pending"}</strong>
                              </div>
                              <div className="df2-drawer-fact">
                                <span>Proof pairs</span>
                                <strong>
                                  {detailEvidence !== "read"
                                    ? (detailEvidence === "failed" ? "—" : "Pending")
                                    : mappingProof?.summary?.mapped_count != null
                                      ? mappingProof.summary.mapped_count
                                      : mappingProof
                                        ? (mappingProof.mappings?.length ?? 0)
                                        : "—"}
                                </strong>
                              </div>
                              <div className="df2-drawer-fact">
                                <span>Risks / review</span>
                                <strong>
                                  {mappingProof?.summary?.risk_count != null && mappingProof.summary.review_count != null
                                    ? `${mappingProof.summary.risk_count} / ${mappingProof.summary.review_count}`
                                    : "Not captured"}
                                </strong>
                              </div>
                            </div>
                            <JobsEvidenceList
                              absentLabel={absentLabel}
                              label="Mapping evidence"
                              items={[
                                {
                                  id: "mapping-proof",
                                  title: "Mapping proof",
                                  description: "Confidence, fidelity, and per-column match evidence",
                                  icon: "layers",
                                  disabled: !mappingProof,
                                  onOpen: () => setEvidenceDrawer("mapping-proof"),
                                },
                                {
                                  id: "mapping-table",
                                  title: "Column map table",
                                  description: "Source → target → type for every mapped column",
                                  icon: "connectors",
                                  meta: mappingCount ? `${mappingCount} columns` : undefined,
                                  disabled: mappingCount === 0,
                                  onOpen: () => setEvidenceDrawer("mapping-table"),
                                },
                              ]}
                            />
                            {detailEvidence === "read" && mappingCount === 0 && !mappingProof && (
                              <EmptyState
                                compact
                                icon="connectors"
                                title="No mapping recorded"
                                description="This job has no persisted column mappings to display."
                              />
                            )}
                          </div>
                        )}

                        {detailTab === "quarantine" && (
                          <div className="df2-jobs-detail-pane">
                            <section className="df2-jobs-quarantine-overview" aria-label="Quarantine overview">
                              <JobOverviewNote>
                                Quarantine is a small slice of bad cells — not the whole transfer.
                              </JobOverviewNote>
                              <p className="df2-jobs-quarantine-meaning">
                                <strong>What “quarantined” means:</strong>{" "}
                                {formatRowsProcessed(liveJob)} {liveJob.records_processed === 1 ? "row was" : "rows were"} processed.
                                {" "}
                                {rejectedCount > 0
                                  ? `Only ${plural(rejectedCount, "finding")} failed type/integrity checks and were isolated — they were not written as clean destination rows. Inspect details for source row #, column, value, and reason. The rest of the load succeeded.`
                                  : "No write-time quarantine count on this job yet — open details to inspect preflight / integrity findings."}
                                {" "}
                                Example: 37,000 transferred + 30 quarantined = 30 bad findings with reasons — not silent data loss.
                              </p>
                              <div className="df2-jobs-quarantine-metrics">
                                <article className="df2-jobs-quarantine-metric">
                                  <span>Processed</span>
                                  <strong>{liveJob.records_processed_unknown ? "unknown" : (liveJob.records_processed ?? 0).toLocaleString()}</strong>
                                </article>
                                <article className={`df2-jobs-quarantine-metric${rejectedCount > 0 ? " is-warn" : ""}`}>
                                  <span>Quarantined</span>
                                  <strong>{rejectedCount.toLocaleString()}</strong>
                                </article>
                                <article className="df2-jobs-quarantine-metric">
                                  <span>Coerced to NULL</span>
                                  <strong>{coercedCount.toLocaleString()}</strong>
                                </article>
                              </div>
                            </section>
                            <QuarantinePanel
                              jobId={selectedId || liveJob._id}
                              rejectedRows={rejectedCount}
                              coercedNullRows={coercedCount}
                              initialDetails={rejectedDetails}
                              truncatedDetails={Math.max(0, readRejectedDetailsTotal(liveJob) - (rejectedDetails?.length ?? 0))}
                              autoLoad
                              initiallyOpen
                              repairMappings={jobRepairMappings}
                              onOpenValidate={() => openValidateInStudio()}
                              onRepairDecided={(proposal) => {
                                if (proposal.status === "rejected") return;
                                const applied = proposal.apply_result?.mappings;
                                const maps = Array.isArray(applied) && applied.length
                                  ? (applied as RepairMapping[])
                                  : jobRepairMappings;
                                const reopen =
                                  proposal.status === "proposed"
                                  || (proposal.status === "approved" && maps.length > 0);
                                openValidateInStudio({
                                  repairProposalId: reopen ? proposal.id : undefined,
                                  mappings: maps,
                                  step: "validate",
                                });
                              }}
                              onReplayComplete={(childJobId) => {
                                void onRefresh?.();
                                if (childJobId) setSelectedId(childJobId);
                              }}
                            />
                          </div>
                        )}

                        {detailTab === "trust" && (
                          <div className="df2-jobs-detail-pane">
                            <TrustReportTab
                              jobId={selected._id}
                              jobStatus={presentedJobStatus(liveJob)}
                              onOpenGate8={recon ? () => setEvidenceDrawer("gate8") : undefined}
                              onOpenDetail={() => setDetailTab("detail")}
                            />
                          </div>
                        )}

                        {detailTab === "reversibility" && (
                          <div className="df2-jobs-detail-pane">
                            <JobReversibilityTab jobId={selected._id} />
                          </div>
                        )}

                        {detailTab === "log" && (
                          <div className="df2-jobs-detail-pane">
                            <JobsEvidenceList
                              absentLabel={absentLabel}
                              label="Logs"
                              items={[
                                {
                                  id: "event-log",
                                  title: "Event log",
                                  description: "Phase / message / row milestones",
                                  icon: "activity",
                                  meta: eventLog.length ? `${eventLog.length}` : "0",
                                  disabled: eventLog.length === 0,
                                  onOpen: () => setEvidenceDrawer("event-log"),
                                },
                                {
                                  id: "ddl-log",
                                  title: "DDL & stream",
                                  description: "CREATE/ALTER and stream progress",
                                  icon: "code",
                                  meta: ddlLog.length ? `${ddlLog.length}` : "0",
                                  disabled: ddlLog.length === 0,
                                  onOpen: () => setEvidenceDrawer("ddl-log"),
                                },
                                {
                                  id: "explanation",
                                  title: "Explanation",
                                  description: "Human-readable pipeline summary",
                                  icon: "book",
                                  meta: liveJob.explanation ? "Open" : undefined,
                                  disabled: !liveJob.explanation,
                                  onOpen: () => setEvidenceDrawer("explanation"),
                                },
                                {
                                  id: "streams",
                                  title: "Streams",
                                  description: "Per-stream dest COUNT(*) and watermarks",
                                  icon: "zap",
                                  meta: streamHealth.length ? `${streamHealth.length}` : undefined,
                                  disabled: streamHealth.length === 0,
                                  onOpen: () => setEvidenceDrawer("streams"),
                                },
                              ]}
                            />
                            {eventLog.length === 0 && ddlLog.length === 0 && !liveJob.explanation && streamHealth.length === 0 && (
                              <EmptyState
                                compact
                                icon="jobs"
                                title="No log yet"
                                description="Run a transfer to capture event and DDL logs. Older jobs may not have a durable log stored."
                              />
                            )}
                          </div>
                        )}
                      </div>

                      <div className="df2-jobs-detail-footer" role="navigation" aria-label="Job actions">
                        {detailTab === "detail" && isJobSuccess(presentedJobStatus(selected)) && (
                          <div className="df2-jobs-v3-actions">
                            <button
                              type="button"
                              className="df2-btn df2-btn-primary"
                              onClick={() => void handleSync("sync")}
                              disabled={retrying || !jobRunGate.allowed}
                              title={jobRunGate.reason || "Reuses the signed contract. One confirm. A second click does not start another run."}
                            >
                              <DtIcon name="activity" size={16} /> Sync now
                            </button>
                            <button
                              type="button"
                              className="df2-btn"
                              onClick={() => void handleSync("full")}
                              disabled={retrying || !jobRunGate.allowed}
                              title="Re-reads from the start on the signed contract. Upserts when a key exists."
                            >
                              Re-sync (full)
                            </button>
                            {!jobRunGate.allowed && (
                              // UX-22: say why on the page, not only in a tooltip.
                              <p className="df2-permission-inline" data-testid="jobs-sync-refusal">{jobRunGate.reason}</p>
                            )}
                          </div>
                        )}
                        {detailTab === "detail" && selected.status === "failed" && baselineOffer === "refused" && (
                          <p className="df2-permission-inline" data-testid="jobs-baseline-refusal" {...baselineGate.attrs}>
                            {baselineGate.reason}
                          </p>
                        )}
                        {detailTab === "detail" && selected.status === "failed" && baselineOffer === "offer" && rebaselineTarget && (
                          <ContinuityRecoveryForm
                            missing={liveJob?.error_details?.mismatch === "destination_missing"}
                            acceptLabel={ACCEPT_DESTINATION_BASELINE_LABEL}
                            onAccept={async (reason) => {
                              // The server requires and audits the reason too.
                              const out = await rebaselineContinuity(rebaselineTarget, reason);
                              const released = Array.isArray(out.released_schedules) ? out.released_schedules.length : 0;
                              toast({
                                title: "Destination accepted as the baseline",
                                message: released
                                  ? "The schedule can run again. The reason is in the audit log."
                                  : "Recorded in the audit log. The destination was not changed.",
                                tone: "success",
                              });
                            }}
                          />
                        )}
                        {detailTab === "detail" && selected.status === "failed" && (
                          <div className="df2-jobs-v3-actions">
                            {duplicateKeyFailure && onStartTransfer && (
                              <button
                                type="button"
                                className="df2-btn df2-btn-primary"
                                onClick={() => openMapInStudio()}
                              >
                                <DtIcon name="layers" size={16} /> Open Map · set primary key
                              </button>
                            )}
                            {liveJob?.checkpoint && (liveJob.checkpoint.rows_processed ?? 0) > 0 && !duplicateKeyFailure && (
                              <button
                                type="button"
                                className="df2-btn df2-btn-primary"
                                onClick={() => void handleResume()}
                                disabled={resuming}
                              >
                                {resuming ? <ButtonLoader label="Resuming…" /> : <><DtIcon name="play" size={16} /> Resume from batch {liveJob.checkpoint.chunk_index ?? 0}</>}
                              </button>
                            )}
                            <button
                              type="button"
                              className={
                                duplicateKeyFailure
                                  || (liveJob?.checkpoint && (liveJob.checkpoint.rows_processed ?? 0) > 0)
                                  ? "df2-btn"
                                  : "df2-btn df2-btn-primary"
                              }
                              onClick={() => void handleRetry()}
                              disabled={retrying}
                              title="Starts a new job and re-reads the source from the beginning. Use Resume to continue from the last committed batch."
                            >
                              {retrying
                                ? <ButtonLoader label="Retrying…" />
                                : (
                                  <><DtIcon name="transfer" size={16} /> Retry from start</>
                                )}
                            </button>
                            <button
                              type="button"
                              className="df2-btn"
                              onClick={() => void handleSync("sync")}
                              disabled={retrying}
                              title="Reuses the signed contract. One confirm. A second click does not start another run."
                            >
                              Sync now
                            </button>
                            <button
                              type="button"
                              className="df2-btn"
                              onClick={() => void handleSync("full")}
                              disabled={retrying}
                              title="Re-reads from the start on the signed contract. Upserts when a key exists."
                            >
                              Re-sync (full)
                            </button>
                            {onStartTransfer && (
                              <button
                                type="button"
                                className="df2-btn"
                                onClick={() => openValidateInStudio()}
                              >
                                Open Validate in Studio
                              </button>
                            )}
                          </div>
                        )}
                        {detailTab === "quarantine" && (
                          <div className="df2-jobs-quarantine-actions">
                            <Button
                              variant="primary"
                              onClick={() => setEvidenceDrawer("quarantine")}
                              leadingIcon={<DtIcon name="alert" size={14} />}
                            >
                              Inspect quarantine details
                            </Button>
                            <Button
                              variant="secondary"
                              onClick={() => openValidateInStudio()}
                              leadingIcon={<DtIcon name="gate" size={14} />}
                            >
                              Open Validate in Studio
                            </Button>
                          </div>
                        )}
                        {detailTab === "mapping" && onStartTransfer && (
                          <div className="df2-jobs-v3-actions">
                            <button
                              type="button"
                              className="df2-btn df2-btn-primary"
                              onClick={() => openMapInStudio()}
                            >
                              <DtIcon name="layers" size={16} /> Open Map in Studio
                            </button>
                            <button
                              type="button"
                              className="df2-btn"
                              onClick={() => openValidateInStudio()}
                            >
                              Open Validate in Studio
                            </button>
                          </div>
                        )}
                        {detailTab === "log" && onStartTransfer && (
                          <div className="df2-jobs-v3-actions">
                            <button
                              type="button"
                              className="df2-btn"
                              onClick={() => openValidateInStudio()}
                            >
                              Open Validate in Studio
                            </button>
                          </div>
                        )}
                      </div>
                    </div>
                  </div>
                ) : (
                  <EmptyState
                    compact
                    icon="jobs"
                    title="Select a job"
                    description="Choose a transfer from the list to view live progress or the final summary."
                  />
                )}
              </section>
            </JobDetailPanel>
          </>
        )}
      </PageFrame>

      {liveJob && evidenceDrawer === "gate8" && recon && (
        <Drawer
          open
          onClose={() => setEvidenceDrawer(null)}
          title="Gate-8 reconcile"
          subtitle="Source vs destination row counts and content fingerprints"
          icon={<DtIcon name="shield" size={18} />}
          size="lg"
        >
          <Gate8ProofCard
            report={recon}
            explanation={explanationText}
            jobId={selectedId || liveJob._id}
            afterWrite={isJobTerminal(liveJob.status)}
            onOpenValidate={() => {
              setEvidenceDrawer(null);
              openValidateInStudio();
            }}
            onOpenQuarantine={
              showQuarantineTab
                ? () => {
                    setEvidenceDrawer(null);
                    setDetailTab("quarantine");
                  }
                : undefined
            }
          />
        </Drawer>
      )}

      {liveJob && evidenceDrawer === "preflight" && jobPreflight && (
        <Drawer
          open
          onClose={() => setEvidenceDrawer(null)}
          title="Validate / preflight"
          subtitle={
            jobPreflight.run_id
              ? `Run ${jobPreflight.run_id} · ${jobPreflight.passed_count}/${jobPreflight.total_gates} · ${jobPreflight.readiness_score}%`
              : `${jobPreflight.passed_count}/${jobPreflight.total_gates} gates · ${jobPreflight.readiness_score}% readiness`
          }
          icon={<DtIcon name="gate" size={18} />}
          size="lg"
        >
          <div className="df2-drawer-facts" style={{ marginBottom: 14 }}>
            <div className="df2-drawer-fact">
              <span>Decision</span>
              <strong>{jobPreflight.passed ? "Passed" : "Blocked"}</strong>
            </div>
            <div className="df2-drawer-fact">
              <span>Readiness</span>
              <strong>{jobPreflight.readiness_score}%</strong>
            </div>
            <div className="df2-drawer-fact">
              <span>Blockers</span>
              <strong>{jobPreflight.blockers?.length ?? 0}</strong>
            </div>
          </div>
          <div className="df2-jobs-log-table-wrap">
            <table className="df2-table">
              <thead>
                <tr>
                  <th>Gate</th>
                  <th>Status</th>
                  <th>Duration</th>
                  <th>Message</th>
                </tr>
              </thead>
              <tbody>
                {(jobPreflight.gates || []).map((g) => (
                  <tr key={g.id}>
                    <td className="df2-cell-mono">{g.id}</td>
                    <td>{g.status}</td>
                    <td className="df2-cell-mono">
                      {g.duration_ms != null && g.duration_ms > 0 ? `${g.duration_ms} ms` : "—"}
                    </td>
                    <td>{g.message || "—"}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          {(jobPreflight.blockers?.length ?? 0) > 0 && (
            <ul className="df2-jobs-preflight-blockers">
              {jobPreflight.blockers.slice(0, 8).map((b) => (
                <li key={b.id}>
                  <strong title={b.id}>{blockerTitle(b.id, b.message)}</strong> — {b.message}
                  {b.guidance?.fix ? <span className="df2-muted"> Fix: {b.guidance.fix}</span> : null}
                </li>
              ))}
            </ul>
          )}
        </Drawer>
      )}

      {liveJob && evidenceDrawer === "writer" && (
        <Drawer
          open
          onClose={() => setEvidenceDrawer(null)}
          title="Writer & throughput"
          subtitle="Destination write path, batching, and prior-load comparison"
          icon={<DtIcon name="speed" size={18} />}
          size="lg"
        >
          <dl className="df2-jobs-v3-summary-dl">
            {writerRps != null && (
              <div><dt>Throughput</dt><dd>{Math.round(writerRps).toLocaleString()} rows/s</dd></div>
            )}
            {writerChunkSize != null && writerChunkSize > 0 && (
              <div><dt>Chunk size</dt><dd>{writerChunkSize.toLocaleString()}</dd></div>
            )}
            {(liveJob.chunk_current != null || liveJob.chunk_total != null) && (
              <div>
                <dt>Chunk progress</dt>
                <dd>
                  {liveJob.chunk_current != null ? liveJob.chunk_current.toLocaleString() : "—"}
                  {" / "}
                  {liveJob.chunk_total != null ? liveJob.chunk_total.toLocaleString() : "—"}
                </dd>
              </div>
            )}
            {liveJob.checkpoint && (
              <div>
                <dt>Checkpoint</dt>
                <dd>
                  batch {liveJob.checkpoint.chunk_index ?? 0}
                  {liveJob.checkpoint.rows_processed != null
                    ? ` · ${checkpointCommittedPhrase(liveJob.checkpoint)}`
                    : ""}
                  {liveJob.checkpoint.updated_at
                    ? ` · updated ${String(liveJob.checkpoint.updated_at)}`
                    : ""}
                  {" · at-least-once resume"}
                </dd>
              </div>
            )}
            {typeof destSummary.load_method === "string" && destSummary.load_method && (
              <div>
                <dt>Load method</dt>
                <dd title={loadMethodDescription(String(destSummary.load_method))}>
                  {loadMethodLabel(String(destSummary.load_method))}
                </dd>
              </div>
            )}
            {typeof destSummary.copy_decline_reason === "string" && destSummary.copy_decline_reason && (
              <div>
                <dt>COPY declined</dt>
                <dd title={destSummary.copy_decline_reason}>
                  {destSummary.copy_decline_reason}
                </dd>
              </div>
            )}
            {typeof destSummary.chunk_policy === "object" && destSummary.chunk_policy !== null ? (
              <div>
                <dt>Chunk policy</dt>
                <dd>
                  {String((destSummary.chunk_policy as { reason?: string }).reason || "adaptive")}
                  {" · final "}
                  {String((destSummary.chunk_policy as { final?: number }).final
                    ?? destSummary.chunk_size
                    ?? "—")}
                  {(destSummary.chunk_policy as { proxy_capped?: boolean }).proxy_capped
                    ? " · proxy-capped"
                    : ""}
                </dd>
              </div>
            ) : null}
            {typeof destSummary.database === "string" && destSummary.database && (
              <div><dt>Database</dt><dd>{String(destSummary.database)}</dd></div>
            )}
            {(typeof destSummary.table === "string" || typeof destSummary.collection === "string") && (
              <div>
                <dt>{multiStream ? "Last stream table" : "Table / collection"}</dt>
                <dd>
                  {String(destSummary.table || destSummary.collection)}
                  {multiStream ? ` · job is ${formatStreamNames(streamNames)}` : ""}
                </dd>
              </div>
            )}
            {typeof destSummary.checksum === "string" && destSummary.checksum && (
              <div>
                <dt>{multiStream ? "Last stream writer checksum" : "Writer checksum"}</dt>
                <dd className="df2-mono">{String(destSummary.checksum)}</dd>
              </div>
            )}
            {checksumNote && (
              <div>
                <dt>{multiStream ? "Last stream checksum note" : "Checksum note"}</dt>
                <dd>{checksumNote}</dd>
              </div>
            )}
          </dl>
          <EmbeddingUsageSummary destinationSummary={destSummary} />
          <PhaseProfileCard
            scopeNote={
              multiStream
                ? `Timing is the last stream (${typeof destSummary.table === "string" && destSummary.table ? destSummary.table : streamNames[streamNames.length - 1]}). A re-read is counted again. These phase rows are not the job total.`
                : null
            }
            profile={
              destSummary.phase_profile && typeof destSummary.phase_profile === "object"
                ? (destSummary.phase_profile as PhaseProfileReport)
                : null
            }
            engineSeconds={
              typeof destSummary.elapsed_seconds === "number" && Number.isFinite(destSummary.elapsed_seconds)
                ? destSummary.elapsed_seconds
                : null
            }
          />
          <ReplaySafetyCard
            scopeNote={
              multiStream
                ? `This verdict is the last stream (${typeof destSummary.table === "string" && destSummary.table ? destSummary.table : streamNames[streamNames.length - 1]}). It is not a retry guarantee for every table.`
                : null
            }
            report={
              destSummary.replay_safety && typeof destSummary.replay_safety === "object"
                ? (destSummary.replay_safety as ReplaySafetyReport)
                : null
            }
          />
          <ConnectionReuseCard
            report={
              destSummary.connection_reuse && typeof destSummary.connection_reuse === "object"
                ? (destSummary.connection_reuse as ConnectionReuseReport)
                : null
            }
            traceId={typeof destSummary.trace_id === "string" ? destSummary.trace_id : null}
            correlationId={
              typeof destSummary.correlation_id === "string" ? destSummary.correlation_id : null
            }
          />
          <TransformationsCard
            report={
              destSummary.transformations && typeof destSummary.transformations === "object"
                ? (destSummary.transformations as TransformationsReport)
                : null
            }
          />
          {Object.keys(destSummary).length > 0 && (
            <details className="df2-jobs-writer-raw">
              <summary>Raw destination summary</summary>
              <pre className="df2-jobs-writer-json">{JSON.stringify(destSummary, null, 2)}</pre>
            </details>
          )}
          {loadHistory && (
            <div style={{ marginTop: 16 }}>
              <LoadHistoryPanel report={loadHistory} title="Compared to prior loads" />
            </div>
          )}
        </Drawer>
      )}

      {liveJob && evidenceDrawer === "run-meta" && (
        <Drawer
          open
          onClose={() => setEvidenceDrawer(null)}
          title="Run metadata"
          subtitle={jobRouteLabel(liveJob)}
          icon={<DtIcon name="activity" size={18} />}
          size="lg"
        >
          <dl className="df2-jobs-v3-summary-dl df2-jobs-operator-meta">
            {triggeredBy && (
              <div><dt>Run by</dt><dd>{triggeredBy}</dd></div>
            )}
            {jobDuration && (
              <div><dt>Duration</dt><dd>{jobDuration}</dd></div>
            )}
            {liveJob.started_at && (
              <div><dt>Started</dt><dd>{new Date(liveJob.started_at).toLocaleString()}</dd></div>
            )}
            {liveJob.completed_at && (
              <div><dt>Completed</dt><dd>{new Date(liveJob.completed_at).toLocaleString()}</dd></div>
            )}
            {syncModeLabel !== "—" && (
              <div><dt>Sync mode</dt><dd>{syncModeLabel}</dd></div>
            )}
            {(liveJob.schema_policy || liveJob.transfer_request?.schema_policy) && (
              <div>
                <dt>Schema policy</dt>
                <dd>{formatSchemaPolicyLabel(liveJob.schema_policy || liveJob.transfer_request?.schema_policy)}</dd>
              </div>
            )}
            {(liveJob.validation_mode || liveJob.transfer_request?.validation_mode) && (
              <div>
                <dt>Validation</dt>
                <dd>{formatValidationModeLabel(liveJob.validation_mode || liveJob.transfer_request?.validation_mode)}</dd>
              </div>
            )}
            {liveJob.watermark && (
              <div><dt>CDC watermark</dt><dd className="df2-mono">{liveJob.watermark}</dd></div>
            )}
            {liveJob.cdc_plugin && (
              <div><dt>CDC plugin</dt><dd>{liveJob.cdc_plugin}</dd></div>
            )}
            {liveJob.cdc_row_filter && (
              <div>
                <dt>CDC row filter</dt>
                <dd className="df2-mono" title="SQL Server CDC TVF row_filter_option used for this run">
                  {liveJob.cdc_row_filter}
                </dd>
              </div>
            )}
            {liveJob.cdc_delivery && (
              <div><dt>CDC delivery</dt><dd>{liveJob.cdc_delivery}</dd></div>
            )}
            {liveJob.source_ha_role && (
              <div>
                <dt>Source HA</dt>
                <dd title={liveJob.source_ha_message || ""}>
                  {liveJob.source_ha_role}
                  {liveJob.source_ha_topology && liveJob.source_ha_topology !== "none"
                    ? ` · ${liveJob.source_ha_topology}`
                    : ""}
                  {liveJob.source_ha_group ? ` · ${liveJob.source_ha_group}` : ""}
                </dd>
              </div>
            )}
            {liveJob.cdc_shared_reader && (
              <div><dt>CDC topology</dt><dd>Shared log reader (one slot / server_id)</dd></div>
            )}
            {liveJob.snapshot_mode && (
              <div>
                <dt>Snapshot mode</dt>
                <dd>
                  {liveJob.snapshot_mode}
                  {liveJob.snapshot_plan?.lost_window ? " · lost window (not continuous CDC)" : ""}
                </dd>
              </div>
            )}
            {(liveJob.cdc_lease_holder || liveJob.cdc_lease_conflict) && (
              <div>
                <dt>CDC lease</dt>
                <dd>
                  {liveJob.cdc_lease_conflict
                    ? `Conflict — held by ${liveJob.cdc_lease_holder || "another worker"}`
                    : `${liveJob.cdc_lease_holder || "—"}${liveJob.cdc_lease_backend ? ` · ${liveJob.cdc_lease_backend}` : ""}${liveJob.cdc_lease_stale ? " (stale)" : ""}`}
                </dd>
              </div>
            )}
            {liveJob.cdc_lease_resource && (
              <div><dt>Lease resource</dt><dd className="df2-mono">{liveJob.cdc_lease_resource}</dd></div>
            )}
            {liveJob.cdc_lease_generation != null && (
              <div><dt>Lease generation</dt><dd>{liveJob.cdc_lease_generation}</dd></div>
            )}
            {liveJob.cdc_lease_cursor_key && (
              <div><dt>Lease cursor</dt><dd className="df2-mono">{liveJob.cdc_lease_cursor_key}</dd></div>
            )}
            {liveJob.message && (
              <div><dt>Latest message</dt><dd>{liveJob.message}</dd></div>
            )}
          </dl>
        </Drawer>
      )}

      {liveJob && evidenceDrawer === "timeline" && (
        <Drawer
          open
          onClose={() => setEvidenceDrawer(null)}
          title="Phase timeline"
          subtitle="Job phase history for this run"
          icon={<DtIcon name="clock" size={18} />}
          size="lg"
        >
          <JobTimeline entries={timelineEntries} />
        </Drawer>
      )}

      {liveJob && evidenceDrawer === "mapping-table" && (
        <Drawer
          open
          onClose={() => setEvidenceDrawer(null)}
          title="Column map"
          subtitle={`${mappingCount.toLocaleString()} columns`}
          icon={<DtIcon name="connectors" size={18} />}
          size="lg"
        >
          {mappingCount > 0 ? (
            <div className="df2-jobs-v3-mappings is-drawer">
              <table className="df2-table">
                <thead>
                  <tr>
                    {jobMappings.some((m) => m.stream) ? <th>Stream</th> : null}
                    <th>Source</th>
                    <th>Target</th>
                    <th>Type</th>
                    <th>Confidence</th>
                  </tr>
                </thead>
                <tbody>
                  {jobMappings.length > 0
                    ? jobMappings.map((m, i) => {
                        const src = m.source || "—";
                        const tgt = m.target || "—";
                        const typ =
                          columnTypes[src]
                          || m.sourceType
                          || m.targetType
                          || columnTypes[tgt]
                          || columnTypes[src.toLowerCase()]
                          || columnTypes[tgt.toLowerCase()]
                          || "—";
                        const conf = m.confidence != null
                          ? `${Math.round(m.confidence * 100)}%`
                          : "—";
                        return (
                          <tr key={`${m.stream}-${src}-${tgt}-${i}`}>
                            {jobMappings.some((row) => row.stream) ? <td>{m.stream || "—"}</td> : null}
                            <td title={src}>{src}</td>
                            <td title={tgt}>{tgt}</td>
                            <td className="df2-cell-mono" title={typ}>{typ}</td>
                            <td className="df2-cell-mono">{conf}</td>
                          </tr>
                        );
                      })
                    : Object.entries(columnTypes).map(([col, typ]) => (
                        <tr key={col}>
                          <td title={col}>{col}</td>
                          <td title={col}>{col}</td>
                          <td className="df2-cell-mono" title={String(typ)}>{String(typ)}</td>
                          <td className="df2-cell-mono">—</td>
                        </tr>
                      ))}
                </tbody>
              </table>
            </div>
          ) : (
            <p className="df2-muted">No column mappings recorded on this job.</p>
          )}
        </Drawer>
      )}

      {liveJob && mappingProof && (evidenceDrawer === "mapping-proof" || mappingProofOpen) && (
        <MappingProofDrawer
          open
          onClose={() => {
            setEvidenceDrawer(null);
            setMappingProofOpen(false);
          }}
          proof={mappingProof}
          sourceLabel={routeLabels.multi ? routeLabels.source : liveJob.source_name}
          destLabel={
            routeLabels.multi
              ? routeLabels.dest
              : (
                liveJob.destination_collection
                || liveJob.destination_database
                || liveJob.destination_type
              )
          }
        />
      )}

      {liveJob && evidenceDrawer === "event-log" && (
        <Drawer
          open
          onClose={() => setEvidenceDrawer(null)}
          title="Event log"
          subtitle={`${eventLog.length.toLocaleString()} durable operator events`}
          icon={<DtIcon name="activity" size={18} />}
          size="lg"
        >
          <JobLogTable lines={eventLog} empty="No events yet" />
        </Drawer>
      )}

      {liveJob && evidenceDrawer === "ddl-log" && (
        <Drawer
          open
          onClose={() => setEvidenceDrawer(null)}
          title="DDL & stream log"
          subtitle={`${ddlLog.length.toLocaleString()} schema / stream lines`}
          icon={<DtIcon name="code" size={18} />}
          size="lg"
        >
          <JobLogTable lines={ddlLog.map(String)} empty="No DDL lines" />
        </Drawer>
      )}

      {liveJob && evidenceDrawer === "explanation" && liveJob.explanation && (
        <Drawer
          open
          onClose={() => setEvidenceDrawer(null)}
          title="Pipeline explanation"
          subtitle="Plain-language summary from the transfer engine"
          icon={<DtIcon name="book" size={18} />}
          size="lg"
        >
          <JobExplanationView text={explanationText} />
        </Drawer>
      )}

      {liveJob && evidenceDrawer === "streams" && streamHealth.length > 0 && (
        <Drawer
          open
          onClose={() => setEvidenceDrawer(null)}
          title="Stream conservation"
          subtitle={plural(streamHealth.length, "stream")}
          icon={<DtIcon name="zap" size={18} />}
          size="lg"
        >
          <StreamHealthTable streams={streamHealth} />
        </Drawer>
      )}

      {liveJob && selectedId && evidenceDrawer === "quarantine" && (
        <Drawer
          open
          onClose={() => setEvidenceDrawer(null)}
          title="Quarantine details"
          subtitle={
            rejectedCount > 0
              ? `${plural(rejectedCount, "finding")} — bad cells isolated; other rows already transferred`
              : "Inspect findings, propose repair, or promote / replay"
          }
          icon={<DtIcon name="alert" size={18} />}
          size="lg"
        >
          <QuarantinePanel
            jobId={selectedId}
            rejectedRows={rejectedCount}
            coercedNullRows={coercedCount}
            initialDetails={rejectedDetails}
            truncatedDetails={Math.max(0, readRejectedDetailsTotal(liveJob) - (rejectedDetails?.length ?? 0))}
            autoLoad
            initiallyOpen
            repairMappings={jobRepairMappings}
            onOpenValidate={() => {
              setEvidenceDrawer(null);
              openValidateInStudio();
            }}
            onRepairDecided={(proposal) => {
              setEvidenceDrawer(null);
              if (proposal.status === "rejected") return;
              const applied = proposal.apply_result?.mappings;
              const maps = Array.isArray(applied) && applied.length
                ? (applied as RepairMapping[])
                : jobRepairMappings;
              // Only reopen the drawer when the proposal can still be decided/applied.
              const reopen =
                proposal.status === "proposed"
                || (proposal.status === "approved" && maps.length > 0);
              // Closed-loop: always land on Validate so operator re-runs G1–G9 after repair.
              openValidateInStudio({
                repairProposalId: reopen ? proposal.id : undefined,
                mappings: maps,
                step: "validate",
              });
            }}
            onReplayComplete={(childJobId) => {
              void onRefresh?.();
              if (childJobId) {
                // Open the child job so Gate-8 / trust score from replay are visible.
                setSelectedId(childJobId);
                setEvidenceDrawer(null);
              }
            }}
          />
        </Drawer>
      )}
      <JournalsDrawer
        open={journalsOpen}
        onClose={() => setJournalsOpen(false)}
        onReplay={onStartTransfer ? (journalId, journalStream) => {
          setJournalsOpen(false);
          openStudio({ step: "source", journalId, journalStream: journalStream || undefined });
        } : undefined}
      />
    </PageShell>
  );
}
