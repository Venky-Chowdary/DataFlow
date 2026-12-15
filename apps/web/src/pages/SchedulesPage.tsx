import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { schedulesPollMs } from "../lib/scheduleRunStatus";
import { createPoller, type Poller } from "../lib/poller";
import { SectionLoader } from "../components/LoadingState";
import { Button } from "../components/ui/Button";
import { HiddenFileInput } from "../components/ui/HiddenFileInput";
import { EmptyState } from "../components/ui/EmptyState";
import { PipelineCard } from "../components/ui/PipelineCard";
import { PageFrame } from "../components/ui/PageFrame";
import { FilterBar } from "../components/ui/FilterBar";
import { FilterTabs } from "../components/ui/FilterTabs";
import { PageSection } from "../components/ui/PageSection";
import { PageShell } from "../components/ui/PageShell";
import { PageToolbar } from "../components/ui/PageToolbar";
import { ScheduleForm } from "../components/schedules/ScheduleForm";
import { ApprovalInbox } from "../components/schedules/ApprovalInbox";
import {
  PIPELINE_TABS,
  PipelineDetailDrawer,
  type PipelineTab,
} from "../components/PipelineDetailDrawer";
import { useToast } from "../components/Toast";
import { PERMISSIONS, useWriteGate } from "../lib/PermissionsContext";
import { PermissionNotice } from "../components/PermissionNotice";
import { useConfirm } from "../components/ui/ConfirmDialog";
import { recoveryConfirmOptions } from "../lib/scheduleRecovery";
import {
  ACTIVATE_PREVIEW_TIMEOUT_MS,
  activatePreviewInstant,
  scheduleActivateConfirm,
  schedulePreviewRequest,
  scheduleToggleResult,
} from "../lib/scheduleToggle";
import {
  applyGitopsManifest,
  createSchedule,
  planScheduleMappings,
  deleteSchedule,
  exportDatawrapManifest,
  exportScheduleYaml,
  fetchContractBreaker,
  fetchOpenScheduleApprovals,
  fetchOpsFreshness,
  previewScheduleNextRuns,
  fetchScheduleIntervals,
  fetchSchedules,
  planGitopsManifest,
  resetContractBreaker,
  confirmCopilotAction,
  recoverScheduleDestination,
  runScheduleNow,
  stageScheduleSync,
  SyncAlreadyRunningError,
  updateSchedule,
} from "../lib/api";
import { formatSyncModeLabel } from "../lib/transferConstants";
import { breakerBlocksRuns } from "../lib/contractBreakerUi";
import { fleetExportBlockedReason } from "../lib/schedulesGitops";
import {
  inboxNeedsStudio,
  NO_MAPPINGS_RUN_MESSAGE,
  scheduleCreateOpensStudio,
  scheduleNeedsStudio,
  studioIntentFromSchedule,
} from "../lib/scheduleApprovalCta";
import { clearStudioRecovery } from "../lib/studioRecovery";
import { readSession } from "../lib/session";
import { getActiveWorkspaceId } from "../lib/workspace";
import { scheduleCadenceLabel } from "../lib/scheduleCadence";
import {
  Connector,
  PipelineSchedule,
  ScheduleApprovalInboxItem,
  ScheduleInput,
  ScheduleIntervals,
} from "../lib/types";
import type { JobsStudioIntent } from "./JobsPage";
import { ConnectorListStatus, type ConnectorListStatusProps } from "../components/ConnectorListStatus";

interface SchedulesPageProps extends ConnectorListStatusProps {
  connectors: Connector[];
  onViewJobs?: () => void;
  onOpenJob?: (jobId: string) => void;
  onSchedulesChange?: () => void | Promise<void>;
  highlightScheduleId?: string;
  /** Open Transfer Studio with a schedule's route so Map can persist a contract. */
  onStartTransfer?: (intent?: JobsStudioIntent) => void;
}

type ScheduleFilter = "all" | "active" | "paused";

export function SchedulesPage({
  connectors,
  connectorsError = "",
  onRetryConnectors,
  onViewJobs,
  onOpenJob,
  onSchedulesChange,
  highlightScheduleId,
  onStartTransfer,
}: SchedulesPageProps) {
  const { toast } = useToast();
  const scheduleManage = useWriteGate(PERMISSIONS.scheduleManage);
  const jobRun = useWriteGate(PERMISSIONS.jobRun);
  const { confirm, revise } = useConfirm();
  const [schedules, setSchedules] = useState<PipelineSchedule[]>([]);
  const [intervals, setIntervals] = useState<ScheduleIntervals | null>(null);
  const [loading, setLoading] = useState(true);
  /** Why the fleet could not be read, when it could not — never drawn as empty. */
  const [loadError, setLoadError] = useState("");
  const [showForm, setShowForm] = useState(false);
  const [editing, setEditing] = useState<PipelineSchedule | null>(null);
  const [saving, setSaving] = useState(false);
  const [togglingId, setTogglingId] = useState<string | null>(null);
  const [toggleActivating, setToggleActivating] = useState(false);
  const togglingRef = useRef<string | null>(null);
  const activateGen = useRef(0);
  const previewAbortRef = useRef<AbortController | null>(null);
  const selectedIdRef = useRef<string | null>(null);
  const drawerOpenRef = useRef(false);
  const [runningId, setRunningId] = useState<string | null>(null);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [drawerOpen, setDrawerOpen] = useState(false);
  const [resumeDrawerAfterEdit, setResumeDrawerAfterEdit] = useState(false);
  const [pipelineTab, setPipelineTab] = useState<PipelineTab>(PIPELINE_TABS[0]);
  const [filter, setFilter] = useState<ScheduleFilter>("all");
  const [pipelineSearch, setPipelineSearch] = useState("");
  const [breakers, setBreakers] = useState<Record<string, string>>({});
  /** schedule_id -> worst lag seconds when stale/critical */
  const [freshnessLag, setFreshnessLag] = useState<Record<string, { lag: number; severity: string }>>({});
  /** Schedules parked on a deterministic finding, waiting on a named decision. */
  const [approvals, setApprovals] = useState<ScheduleApprovalInboxItem[]>([]);
  const [approvalInboxHidden, setApprovalInboxHidden] = useState(false);
  const approvalQueueKey = approvals
    .map((item) => `${item.schedule_id}:${item.approval.id}:${item.approval.occurrences}:${item.approval.last_seen_at || ""}`)
    .sort()
    .join("|");
  useEffect(() => {
    setApprovalInboxHidden(false);
  }, [approvalQueueKey]);

  /**
   * Refuse in words rather than firing a request the API will reject.
   * Returns true when the caller may proceed.
   */
  const allowOrExplain = (gate: { allowed: boolean; reason: string }) => {
    if (gate.allowed) return true;
    toast({ title: "No write permission", message: gate.reason, tone: "warning" });
    return false;
  };

  const loadApprovals = useCallback(async () => {
    try {
      setApprovals(await fetchOpenScheduleApprovals());
    } catch {
      // A viewer without schedule.read, or an older API: show no inbox rather than
      // implying nothing is parked.
      setApprovals([]);
    }
  }, []);

  const loadBreakers = useCallback(async (rows: PipelineSchedule[]) => {
    const ids = [...new Set(rows.map((s) => s.contract_id).filter(Boolean))] as string[];
    if (ids.length === 0) {
      setBreakers({});
      return;
    }
    const map: Record<string, string> = {};
    await Promise.all(
      ids.slice(0, 40).map(async (id) => {
        try {
          const b = await fetchContractBreaker(id);
          map[id] = b.state;
        } catch {
          /* breaker optional */
        }
      }),
    );
    setBreakers(map);
  }, []);

  const loadFreshness = useCallback(async () => {
    try {
      const f = await fetchOpsFreshness(60);
      const map: Record<string, { lag: number; severity: string }> = {};
      for (const p of f.pipelines || []) {
        if (!p.schedule_id || p.schedule_id === "_") continue;
        if (!(p.stale || p.severity === "warn" || p.severity === "critical")) continue;
        const prev = map[p.schedule_id];
        const sev = p.severity || (p.stale ? "warn" : "ok");
        // Proven seconds may be null when only WAL/binlog bytes prove behind.
        const lag = typeof p.lag_seconds === "number" && Number.isFinite(p.lag_seconds)
          ? p.lag_seconds
          : typeof p.lag_bytes === "number" && Number.isFinite(p.lag_bytes)
            ? Math.max(0, p.lag_bytes / 1_048_576) // MB as display proxy when seconds unknown
            : 0;
        if (!prev || lag > prev.lag) {
          map[p.schedule_id] = { lag, severity: sev };
        }
      }
      setFreshnessLag(map);
    } catch {
      setFreshnessLag({});
    }
  }, []);

  const load = useCallback(async () => {
    setLoading(true);
    try {
      const rows = await fetchSchedules();
      setSchedules(rows);
      setLoadError("");
      void loadBreakers(rows);
      void loadFreshness();
      void loadApprovals();
    } catch (e) {
      // A list that could not be read is not an empty fleet. Drawing "No
      // schedules yet" over a refused or failed read told a viewer that
      // schedules they cannot see do not exist.
      setSchedules([]);
      setLoadError(e instanceof Error ? e.message : "Could not read this workspace's schedules.");
      console.error(e);
    }
    setLoading(false);
  }, [loadApprovals, loadBreakers, loadFreshness]);

  useEffect(() => {
    load();
  }, [load]);

  // Loaded once, the list showed whatever status each schedule had when the
  // page opened: a run that failed, was skipped or lost its worker stayed
  // invisible until a manual reload. Re-read quietly — fast while a run is
  // open, slower at rest — and again when the tab regains focus.
  // The poller re-arms after a failed read too: one failed request used to
  // stop this refresh (and the open drawer's last/next run) until a reload.
  const schedulesRef = useRef(schedules);
  schedulesRef.current = schedules;
  const schedulesPollerRef = useRef<Poller | null>(null);
  useEffect(() => {
    if (loading || loadError) return;
    const poller = createPoller({
      read: fetchSchedules,
      delayMs: (rows) => schedulesPollMs(rows ?? schedulesRef.current),
      onResult: setSchedules,
    });
    schedulesPollerRef.current = poller;
    const onVisible = () => {
      if (document.visibilityState === "visible") poller.poke();
    };
    document.addEventListener("visibilitychange", onVisible);
    return () => {
      poller.stop();
      schedulesPollerRef.current = null;
      document.removeEventListener("visibilitychange", onVisible);
    };
  }, [loading, loadError]);

  // A run started from this page (Run now / Sync): switch to the fast cadence now.
  const pollCadence = schedulesPollMs(schedules);
  useEffect(() => {
    schedulesPollerRef.current?.poke();
  }, [pollCadence]);

  useEffect(() => {
    fetchScheduleIntervals()
      .then(setIntervals)
      .catch((e) => console.error(e));
  }, []);

  useEffect(() => {
    if (!highlightScheduleId || loading) return;
    setSelectedId(highlightScheduleId);
    setPipelineTab("Overview");
    setDrawerOpen(true);
    window.requestAnimationFrame(() => {
      document.getElementById(`pipeline-card-${highlightScheduleId}`)?.scrollIntoView({
        behavior: "smooth",
        block: "nearest",
      });
    });
  }, [highlightScheduleId, loading, schedules.length]);

  useEffect(() => {
    if (!selectedId) return;
    if (!schedules.some((s) => s.id === selectedId)) {
      setSelectedId(null);
      setDrawerOpen(false);
    }
  }, [schedules, selectedId]);

  const selectedSchedule = schedules.find((s) => s.id === selectedId) ?? null;
  const selectedApprovals = selectedSchedule
    ? approvals.filter((item) => item.schedule_id === selectedSchedule.id)
    : [];

  const refreshAfterDecision = async () => {
    await load();
    void onSchedulesChange?.();
  };

  const openDrawer = (id: string, tab: PipelineTab = "Overview") => {
    setSelectedId(id);
    setPipelineTab(tab);
    setDrawerOpen(true);
  };

  const closeDrawer = () => setDrawerOpen(false);

  const openStudioFromSchedule = (id: string) => {
    const sched = schedules.find((s) => s.id === id);
    if (!sched || !onStartTransfer) return;
    const intent = studioIntentFromSchedule(sched, getActiveWorkspaceId(), Boolean(readSession()));
    if (intent.refused) {
      clearStudioRecovery();
      onStartTransfer(intent);
      toast({
        title: intent.refused === "unauthenticated" ? "Sign in required" : "Schedule is in another workspace",
        message: intent.refused === "unauthenticated"
          ? "Transfer Studio was cleared. Sign in before opening this pipeline."
          : "Transfer Studio was cleared. Switch workspace before opening this pipeline.",
        tone: "warning",
      });
      return;
    }
    onStartTransfer(intent);
  };

  const enabledCount = schedules.filter((s) => s.enabled).length;
  const pausedCount = schedules.length - enabledCount;
  const filteredSchedules = useMemo(() => {
    let list = schedules;
    if (filter === "active") list = schedules.filter((s) => s.enabled);
    else if (filter === "paused") list = schedules.filter((s) => !s.enabled);
    const q = pipelineSearch.trim().toLowerCase();
    if (!q) return list;
    return list.filter((s) =>
      [s.name, s.source_table, s.dest_table, scheduleCadenceLabel(s), s.interval, s.sync_mode, s.cron]
        .filter(Boolean)
        .some((v) => String(v).toLowerCase().includes(q)),
    );
  }, [schedules, filter, pipelineSearch]);

  const openCreate = () => {
    if (!allowOrExplain(scheduleManage)) return;
    setResumeDrawerAfterEdit(false);
    setEditing(null);
    setShowForm(true);
  };

  const openEdit = (sched: PipelineSchedule) => {
    if (!allowOrExplain(scheduleManage)) return;
    setEditing(sched);
    setShowForm(true);
    window.requestAnimationFrame(() => {
      document.querySelector(".df2-pipeline-form")?.scrollIntoView({ behavior: "smooth", block: "start" });
    });
  };

  const closeForm = () => {
    setShowForm(false);
    setEditing(null);
    if (resumeDrawerAfterEdit && selectedId && schedules.some((s) => s.id === selectedId)) {
      setResumeDrawerAfterEdit(false);
      setDrawerOpen(true);
      return;
    }
    setResumeDrawerAfterEdit(false);
  };

  const handleSubmit = async (input: Partial<ScheduleInput>) => {
    if (!allowOrExplain(scheduleManage)) return;
    setSaving(true);
    try {
      let created: PipelineSchedule | null = null;
      if (editing) {
        await updateSchedule(editing.id, input);
        toast({ title: "Schedule updated", message: `"${input.name ?? editing.name}" saved.`, tone: "success" });
      } else {
        created = await createSchedule(input as ScheduleInput);
        const mapped = created?.mapping_count ?? created?.mappings?.length ?? 0;
        toast({
          title: input.enabled === false ? "Schedule saved paused" : "Schedule created",
          message:
            input.enabled === false
              ? `"${input.name}" has no Validate mappings — opening Transfer Studio so the beat does not invent an auto-map.`
              : input.plan_mappings && mapped
                ? `"${input.name}" is scheduled: ${mapped} column${mapped === 1 ? "" : "s"} mapped and Validate passed.`
                : `"${input.name}" is scheduled.`,
          tone: "success",
        });
      }
      closeForm();
      await load();
      void onSchedulesChange?.();
      if (created && scheduleCreateOpensStudio(created) && onStartTransfer) {
        const intent = studioIntentFromSchedule(created, getActiveWorkspaceId());
        if (!intent.refused) onStartTransfer(intent);
      }
    } catch (err) {
      toast({
        title: editing ? "Could not update schedule" : "Could not create schedule",
        message: err instanceof Error ? err.message : undefined,
        tone: "error",
      });
      console.error(err);
    }
    setSaving(false);
  };

  /**
   * Run now on a schedule with no column mappings (QA batch 1, PR 435): no
   * job starts. The fix is Plan mappings (server-side mapping + Validate);
   * Transfer Studio for that schedule is the second way out.
   */
  const explainNoMappings = async (sched: PipelineSchedule) => {
    const plan = await confirm({
      title: "Run now did not start a job",
      message: NO_MAPPINGS_RUN_MESSAGE,
      confirmLabel: "Plan mappings",
      cancelLabel: "Not now",
      secondaryLabel: "Open Transfer Studio",
      onSecondary: () => openStudioFromSchedule(sched.id),
      facts: [{ label: "Schedule", value: sched.name || sched.id }],
    });
    if (plan) await handlePlanMappings(sched);
  };

  /** QA batch 1: arm a mapping-less schedule with the server-side plan. */
  const handlePlanMappings = async (sched: PipelineSchedule) => {
    if (!allowOrExplain(scheduleManage)) return;
    setSaving(true);
    try {
      const planned = await planScheduleMappings(sched.id);
      const mapped = planned.mapping_count ?? planned.mappings?.length ?? 0;
      toast({
        title: "Mappings planned",
        message: `"${sched.name}": ${mapped} column${mapped === 1 ? "" : "s"} mapped and Validate passed. Run now can start it; enable it to resume its cadence.`,
        tone: "success",
      });
      closeForm();
      await load();
      void onSchedulesChange?.();
    } catch (err) {
      toast({
        title: "Could not plan mappings",
        message: err instanceof Error ? err.message : undefined,
        tone: "error",
      });
    }
    setSaving(false);
  };

  selectedIdRef.current = selectedId;
  drawerOpenRef.current = drawerOpen;
  useEffect(() => {
    if (!togglingRef.current) return;
    if (selectedId === togglingRef.current && drawerOpen) return;
    activateGen.current += 1;
    if (previewAbortRef.current && !previewAbortRef.current.signal.aborted) {
      previewAbortRef.current.abort("closed");
    }
  }, [selectedId, drawerOpen]);

  const toggleEnabled = async (sched: PipelineSchedule) => {
    if (!allowOrExplain(scheduleManage)) return;
    if (togglingRef.current) return;
    const activating = !sched.enabled;
    const clicked = sched;
    togglingRef.current = clicked.id;
    setToggleActivating(activating);
    setTogglingId(clicked.id);
    const generation = ++activateGen.current;
    const preview = new AbortController();
    previewAbortRef.current = preview;
    try {
      if (activating) {
        const stillThisDialog = () => activateGen.current === generation
          && selectedIdRef.current === clicked.id
          && drawerOpenRef.current;
        const timer = window.setTimeout(() => {
          if (!preview.signal.aborted) preview.abort("timeout");
        }, ACTIVATE_PREVIEW_TIMEOUT_MS);
        void previewScheduleNextRuns(schedulePreviewRequest(clicked), { signal: preview.signal })
          .then((answer) => {
            if (!stillThisDialog()) return;
            revise(scheduleActivateConfirm(clicked, activatePreviewInstant(answer)).facts ?? []);
          })
          .catch((error: unknown) => {
            // Drawer closed or another schedule selected: the confirm is still
            // up, so replace Calculating… instead of leaving it spinning.
            if (preview.signal.reason === "closed") {
              revise(scheduleActivateConfirm(clicked, null).facts ?? []);
              return;
            }
            if (!stillThisDialog()) return;
            if (preview.signal.reason === "cancel" || preview.signal.reason === "confirmed") return;
            if (error instanceof Error && error.name !== "AbortError" && preview.signal.reason !== "timeout") {
              console.error(error);
            }
            revise(scheduleActivateConfirm(clicked, null).facts ?? []);
          })
          .finally(() => window.clearTimeout(timer));
        const ok = await confirm(scheduleActivateConfirm(clicked, "calculating"));
        activateGen.current += 1;
        if (!preview.signal.aborted) preview.abort(ok ? "confirmed" : "cancel");
        if (!ok) return;
        if (togglingRef.current !== clicked.id) return;
      }
      await updateSchedule(clicked.id, { enabled: activating });
      const result = scheduleToggleResult(activating, clicked.name || "");
      toast({ title: result.title, message: result.message, tone: "success" });
      try {
        await load();
        void onSchedulesChange?.();
      } catch (e) {
        console.error(e);
      }
    } catch (e) {
      toast({
        title: "Update failed",
        message: e instanceof Error ? e.message : undefined,
        tone: "error",
      });
      console.error(e);
    } finally {
      if (togglingRef.current === clicked.id) {
        togglingRef.current = null;
        setTogglingId(null);
      }
    }
  };

  const handleDelete = async (id: string) => {
    if (!allowOrExplain(scheduleManage)) return;
    const target = schedules.find((s) => s.id === id);
    const ok = await confirm({
      title: target ? `Delete schedule “${target.name}”?` : "Delete this schedule?",
      message: "This cannot be undone. Scheduled runs for this schedule will stop.",
      confirmLabel: "Delete schedule",
      cancelLabel: "Keep schedule",
      tone: "danger",
    });
    if (!ok) return;
    try {
      await deleteSchedule(id);
      if (selectedId === id) {
        setSelectedId(null);
        setDrawerOpen(false);
      }
      await load();
      void onSchedulesChange?.();
      toast({ title: "Schedule deleted", tone: "success" });
    } catch (e) {
      toast({ title: "Delete failed", tone: "error" });
      console.error(e);
    }
  };

  const handleScheduleSync = async (id: string, mode: "sync" | "full") => {
    if (!allowOrExplain(jobRun)) return;
    const sched = schedules.find((row) => row.id === id);
    if (sched && scheduleNeedsStudio(sched)) {
      await explainNoMappings(sched);
      return;
    }
    const source = connectors.find((row) => row.id === sched?.source_connector_id);
    const dest = connectors.find((row) => row.id === sched?.dest_connector_id);
    setRunningId(id);
    try {
      const staged = await stageScheduleSync(id, mode);
      const reason = staged.preview?.confirm_reason || (mode === "full" ? "Full re-sync using the signed contract" : "Run now using the signed contract");
      const accepted = await confirm({
        title: mode === "full" ? "Re-sync from the start" : "Run now",
        message: [
          staged.preview?.note || "This starts one child job from the signed contract.",
          staged.preview?.destructive ? "This replaces the destination." : "",
        ].filter(Boolean).join(" "),
        confirmLabel: mode === "full" ? "Re-sync" : "Run now",
        cancelLabel: "Cancel",
        tone: staged.preview?.destructive || mode === "full" ? "danger" : "default",
        facts: [
          { label: "Schedule", value: sched?.name || id },
          { label: "Contract", value: sched?.contract_id || "Signed contract on this schedule" },
          {
            label: "Source",
            value: [source?.name, sched?.source_table].filter(Boolean).join(" · ") || "Source on this schedule",
          },
          {
            label: "Destination",
            value: [dest?.name, sched?.dest_table].filter(Boolean).join(" · ") || "Destination on this schedule",
          },
          {
            label: "Mode",
            value: mode === "full" ? "Full re-sync" : formatSyncModeLabel(sched?.sync_mode),
          },
        ],
      });
      if (!accepted) return;
      const confirmed = await confirmCopilotAction({ ack_id: staged.ack_id, reason });
      await load();
      const childId = (confirmed.job_id || "").trim();
      const shortId = childId.length > 8 ? `${childId.slice(0, 8)}…` : childId;
      toast({
        title: confirmed.idempotent
          ? "Sync already started"
          : (mode === "full" ? "Full re-sync started" : "Sync started"),
        message: childId
          ? `Triggered from ${sched?.name || "this schedule"}. Job ${shortId}.`
          : "Track the child job in Job Theater.",
        tone: "success",
      });
      if (childId) onOpenJob?.(childId);
      else onViewJobs?.();
    } catch (e) {
      if (e instanceof SyncAlreadyRunningError && e.existingJobId) {
        const shortId = e.existingJobId.length > 8 ? `${e.existingJobId.slice(0, 8)}…` : e.existingJobId;
        toast({
          title: "Already running",
          message: `Already running: ${shortId} (View)`,
          tone: "warning",
        });
        onOpenJob?.(e.existingJobId);
        return;
      }
      toast({
        title: mode === "full" ? "Re-sync failed" : "Sync failed",
        message: e instanceof Error ? e.message : undefined,
        tone: "error",
      });
    } finally {
      setRunningId(null);
    }
  };

  const handleRecoverDestination = async (
    id: string,
    action: "rebaseline" | "rebuild",
    reason: string,
  ) => {
    if (!allowOrExplain(scheduleManage)) return;
    try {
      // Ask the server what this will do, say it (naming the table), then act.
      const dry = await recoverScheduleDestination(id, action, reason, { dryRun: true });
      const sched = schedules.find((row) => row.id === id);
      const accepted = await confirm(
        recoveryConfirmOptions(dry.plan, { name: sched?.name ?? "", dest_table: sched?.dest_table ?? "" }),
      );
      if (!accepted) return;
      const out = await recoverScheduleDestination(id, action, reason, {
        confirmReplace: dry.plan.destructive,
      });
      await load();
      toast({
        title: action === "rebuild" ? "Destination rebuild started" : "Destination rebaselined",
        message: out.job_id
          ? `The schedule is armed again. Rebuild job ${out.job_id.slice(0, 8)}…`
          : "The schedule is armed again; the next run appends from the cursor.",
        tone: "success",
      });
      if (out.job_id) onOpenJob?.(out.job_id);
    } catch (e) {
      toast({
        title: "Could not recover the destination",
        message: e instanceof Error ? e.message : undefined,
        tone: "error",
      });
    }
  };

  /**
   * UX-36: one "Run now" per schedule. A schedule with a signed contract runs
   * through the confirmed sync (the confirm names what will run); one without
   * runs directly. Schedules no longer offer "Run now" and "Sync now" side by side.
   */
  const runSchedule = (id: string) => {
    const sched = schedules.find((row) => row.id === id);
    // No mapping contract: say why no job starts and offer the fix before
    // asking the API (which refuses it with 409 and the same sentence).
    if (sched && scheduleNeedsStudio(sched)) return explainNoMappings(sched);
    return sched?.contract_id ? handleScheduleSync(id, "sync") : handleRunNow(id);
  };

  const handleRunNow = async (id: string) => {
    if (!allowOrExplain(jobRun)) return;
    const sched = schedules.find((s) => s.id === id);
    const contractId = sched?.contract_id;
    if (contractId && breakerBlocksRuns(breakers[contractId])) {
      toast({
        title: "Contract breaker is open",
        message: "Reset the breaker on this schedule (or Contracts) before running.",
        tone: "error",
      });
      return;
    }
    setRunningId(id);
    try {
      await runScheduleNow(id);
      await load();
      onViewJobs?.();
      toast({ title: "Schedule run started", message: "Track progress in Job Theater.", tone: "success" });
    } catch (e) {
      toast({
        title: "Run failed",
        message: e instanceof Error ? e.message : undefined,
        tone: "error",
      });
      console.error(e);
    }
    setRunningId(null);
  };

  const handleResetBreaker = async (contractId: string) => {
    try {
      const b = await resetContractBreaker(contractId);
      setBreakers((prev) => ({ ...prev, [contractId]: b.state }));
      toast({ title: "Breaker reset", message: `Contract breaker is now ${b.state}.`, tone: "success" });
    } catch (e) {
      toast({
        title: "Could not reset breaker",
        message: e instanceof Error ? e.message : undefined,
        tone: "error",
      });
    }
  };

  const [gitopsBusy, setGitopsBusy] = useState(false);
  const [gitopsRequireSigned, setGitopsRequireSigned] = useState(false);

  const downloadBlob = (blob: Blob, filename: string) => {
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = filename;
    a.rel = "noopener";
    document.body.appendChild(a);
    a.click();
    a.remove();
    window.setTimeout(() => URL.revokeObjectURL(url), 1500);
  };

  const handleExportFleet = async () => {
    const emptyReason = fleetExportBlockedReason(schedules.length);
    if (emptyReason) {
      toast({
        title: "Nothing to export",
        message: emptyReason,
        tone: "info",
      });
      return;
    }
    setGitopsBusy(true);
    try {
      const blob = await exportDatawrapManifest();
      downloadBlob(blob, "datawrap.yaml");
      toast({
        title: "Exported datawrap.yaml",
        message: "Schedules + contracts — review in git before apply.",
        tone: "success",
      });
    } catch (e) {
      toast({
        title: "Export failed",
        message: e instanceof Error ? e.message : undefined,
        tone: "error",
      });
    } finally {
      setGitopsBusy(false);
    }
  };

  const handleExportOne = async (id: string) => {
    setGitopsBusy(true);
    try {
      const blob = await exportScheduleYaml(id);
      downloadBlob(blob, `schedule-${id}.yaml`);
      toast({ title: "Schedule YAML exported", tone: "success" });
    } catch (e) {
      toast({
        title: "Export failed",
        message: e instanceof Error ? e.message : undefined,
        tone: "error",
      });
    } finally {
      setGitopsBusy(false);
    }
  };

  const handleImportFile = async (file: File) => {
    if (!allowOrExplain(scheduleManage)) return;
    setGitopsBusy(true);
    try {
      const text = await file.text();
      const payload = { yaml: text };
      const plan = await planGitopsManifest(payload);
      const ok = await confirm({
        title: "Apply GitOps manifest?",
        message: gitopsRequireSigned
          ? `Plan: ${plan.creates} create · ${plan.updates} update · ${plan.skips} skip (${plan.resource_count} resources).\n\nSigned-contract gate ON: every schedule must reference a SIGNED contract. Contracts in this file still import as DRAFT.`
          : `Plan: ${plan.creates} create · ${plan.updates} update · ${plan.skips} skip (${plan.resource_count} resources). Contracts import as DRAFT — sign before require-signed schedules run.`,
        confirmLabel: gitopsRequireSigned ? "Apply (signed gate)" : "Apply",
        cancelLabel: "Cancel",
        tone: "danger",
      });
      if (!ok) return;
      const applied = await applyGitopsManifest(payload, false, {
        requireSignedContracts: gitopsRequireSigned,
      });
      await load();
      void onSchedulesChange?.();
      toast({
        title: "GitOps apply complete",
        message: `${applied.applied ?? 0} applied · ${applied.failed ?? 0} failed${
          gitopsRequireSigned ? " · signed-contract gate" : ""
        }`,
        tone: (applied.failed ?? 0) > 0 ? "error" : "success",
      });
    } catch (e) {
      toast({
        title: "Import failed",
        message: e instanceof Error ? e.message : undefined,
        tone: "error",
      });
    } finally {
      setGitopsBusy(false);
    }
  };

  return (
    <PageShell
      wide
      className="df2-page-pipelines"
      title="Schedules"
      description="Recurring syncs between your connections: each run replays a Validate-approved route on a cadence. New schedule plans the mapping and runs Validate before it saves; a draft without mappings stays paused until it is planned."
    >
      <PageFrame className="df2-pipeline-page">
      <PermissionNotice
        allowed={scheduleManage.allowed}
        reason={scheduleManage.reason}
        what="Schedules are read-only for you."
      />
      {/* D410: route names come from the connector list; say when it could not be read. */}
      {connectorsError && connectors.length === 0 && (
        <ConnectorListStatus compact connectorsError={connectorsError} onRetryConnectors={onRetryConnectors} />
      )}
      {!loading && (
        <PageToolbar
          className={showForm ? "df2-toolbar--creating" : ""}
          searchValue={schedules.length > 0 ? pipelineSearch : undefined}
          onSearchChange={schedules.length > 0 && !showForm ? setPipelineSearch : undefined}
          searchPlaceholder="Search schedules by name, table, cadence, or sync mode…"
          filters={
            schedules.length > 0 ? (
              <FilterBar variant="inline" ariaLabel="Filter schedules">
                {showForm ? (
                  <span className="df2-toolbar-status" role="status">
                    {editing ? "Editing schedule" : "Creating schedule"}
                  </span>
                ) : null}
                <FilterTabs
                  ariaLabel="Filter schedules"
                  value={filter}
                  onChange={setFilter}
                  disabled={showForm}
                  items={[
                    { id: "all", label: "All", count: schedules.length },
                    { id: "active", label: "Active", count: enabledCount },
                    { id: "paused", label: "Paused", count: pausedCount },
                  ]}
                />
              </FilterBar>
            ) : showForm ? (
              <span className="df2-toolbar-status" role="status">
                Creating your first schedule
              </span>
            ) : undefined
          }
          actions={
            !showForm ? (
              <>
                <HiddenFileInput
                  id="df2-schedule-import"
                  accept=".yaml,.yml,.json,application/x-yaml,text/yaml,application/json"
                  disabled={!scheduleManage.allowed || gitopsBusy}
                  onChange={(e) => {
                    const f = e.target.files?.[0];
                    e.target.value = "";
                    if (f) void handleImportFile(f);
                  }}
                />
                <div className="df2-toolbar-actions-cluster" role="group" aria-label="Schedule actions">
                  {approvalInboxHidden && approvals.length > 0 && (
                    <Button
                      size="sm"
                      variant="secondary"
                      aria-label={`Show ${approvals.length} schedule decisions`}
                      onClick={() => setApprovalInboxHidden(false)}
                    >
                      Decisions ({approvals.length})
                    </Button>
                  )}
                  <Button
                    size="sm"
                    variant="ghost"
                    loading={gitopsBusy}
                    disabled={gitopsBusy || schedules.length === 0}
                    onClick={() => void handleExportFleet()}
                    title={
                      fleetExportBlockedReason(schedules.length)
                      || "Export schedules + contracts as datawrap.yaml"
                    }
                  >
                    Export YAML
                  </Button>
                  <label
                    className="df2-toolbar-gitops-toggle"
                    title="CD/staging: refuse schedules unless contract_id is SIGNED"
                  >
                    <input
                      type="checkbox"
                      checked={gitopsRequireSigned}
                      onChange={(e) => setGitopsRequireSigned(e.target.checked)}
                    />
                    <span>Require signed</span>
                  </label>
                  <label
                    htmlFor="df2-schedule-import"
                    className="df2-btn df2-btn-sm df2-btn-ghost"
                    aria-disabled={!scheduleManage.allowed || gitopsBusy}
                    title={
                      scheduleManage.reason ||
                      (gitopsRequireSigned
                        ? "Plan then apply with signed-contract gate"
                        : "Plan then apply a datawrap.yaml manifest")
                    }
                  >
                    Import YAML
                  </label>
                  <Button
                    size="sm"
                    variant="primary"
                    disabled={!scheduleManage.allowed}
                    title={scheduleManage.reason || undefined}
                    onClick={openCreate}
                  >
                    New schedule
                  </Button>
                </div>
              </>
            ) : undefined
          }
        />
      )}

      {showForm && (
        <div className="df2-pipeline-form is-active">
          <PageSection
            title={editing ? "Edit schedule" : "Create recurring sync"}
            subtitle={editing ? editing.name : "Cadence only — Transfer Studio persists the mapping contract. This is not a DAG."}
            className="df2-pipeline-form-card"
            actions={
              <button type="button" className="df2-btn df2-btn-ghost df2-btn-sm" onClick={closeForm}>
                Cancel
              </button>
            }
          >
            <ScheduleForm
              key={editing?.id ?? "new"}
              connectors={connectors}
              intervals={intervals}
              initial={editing}
              saving={saving}
              onSubmit={handleSubmit}
              onCancel={closeForm}
              onOpenStudio={
                editing
                  ? () => openStudioFromSchedule(editing.id)
                  : () => onStartTransfer?.()
              }
              onPlanMappings={editing ? () => void handlePlanMappings(editing) : undefined}
            />
          </PageSection>
        </div>
      )}

      {!loading && !showForm && !approvalInboxHidden && approvals.length > 0 && (
        <ApprovalInbox
          items={approvals}
          onDismiss={() => setApprovalInboxHidden(true)}
          onDecided={refreshAfterDecision}
          onOpenSchedule={(id) => openDrawer(id, "Overview")}
          onReviewMapping={(id) => {
            const sched = schedules.find((s) => s.id === id);
            if (sched) openEdit(sched);
          }}
          onOpenStudio={openStudioFromSchedule}
          onRunNow={(id) => void handleRunNow(id)}
        />
      )}

      <div className="df2-pipeline-workspace">
      {loading ? (
        <SectionLoader title="Loading schedules" hint="Fetching schedules…" />
      ) : showForm && schedules.length === 0 ? null : (
      <div className="df2-pipeline-list df2-pipeline-scroll">
        {loadError ? (
          <EmptyState
            page
            icon="alert"
            title="Schedules could not be read"
            description={loadError}
            action={
              <Button variant="secondary" onClick={() => void load()}>
                Try again
              </Button>
            }
          />
        ) : schedules.length === 0 ? (
          <EmptyState
            page
            icon="activity"
            title="No schedules yet"
            description="Unattended runs replay a Validate-approved mapping contract. New schedule here plans the mapping and runs Validate for the route, and saves only a schedule that would run; to review the mapping yourself, open Transfer Studio, Map → Validate, then Schedule from the footer."
            action={
              !showForm ? (
                <>
                  <Button
                    variant="primary"
                    onClick={() => onStartTransfer?.()}
                  >
                    Open Transfer Studio
                  </Button>
                  <Button
                    variant="secondary"
                    disabled={!scheduleManage.allowed}
                    title={scheduleManage.reason || undefined}
                    onClick={openCreate}
                  >
                    Draft cadence only
                  </Button>
                </>
              ) : undefined
            }
          />
        ) : filteredSchedules.length === 0 ? (
          <EmptyState
            compact
            icon="activity"
            title={`No ${filter === "active" ? "active" : "paused"} schedules`}
            description="Try another filter or create a new schedule."
          />
        ) : (
          <div className="df2-pipeline-rows" role="list" aria-label="Schedules">
            <div className="df2-pipeline-rows-head" aria-hidden>
              <span className="df2-pipeline-rows-head-name">Schedule</span>
              <span className="df2-pipeline-rows-head-cadence">Cadence</span>
              <span className="df2-pipeline-rows-head-sync">Mode</span>
              <span>Last run</span>
              <span>Status</span>
              <span />
            </div>
            {filteredSchedules.map((sched) => (
              <PipelineCard
                key={sched.id}
                compact
                schedule={sched}
                source={connectors.find((c) => c.id === sched.source_connector_id)}
                dest={connectors.find((c) => c.id === sched.dest_connector_id)}
                running={runningId === sched.id}
                highlighted={highlightScheduleId === sched.id}
                selected={drawerOpen && selectedId === sched.id}
                breakerState={sched.contract_id ? breakers[sched.contract_id] : null}
                freshnessLagSeconds={freshnessLag[sched.id]?.lag ?? null}
                freshnessSeverity={freshnessLag[sched.id]?.severity ?? null}
                onSelect={() => openDrawer(sched.id)}
                // UX-22: no Run now a viewer can press only to be refused.
                onSync={jobRun.allowed ? () => void runSchedule(sched.id) : undefined}
              />
            ))}
          </div>
        )}
      </div>
      )}
      </div>

      <PipelineDetailDrawer
        open={drawerOpen && Boolean(selectedSchedule)}
        schedule={selectedSchedule}
        source={
          selectedSchedule
            ? connectors.find((c) => c.id === selectedSchedule.source_connector_id)
            : undefined
        }
        dest={
          selectedSchedule
            ? connectors.find((c) => c.id === selectedSchedule.dest_connector_id)
            : undefined
        }
        tab={pipelineTab}
        setTab={setPipelineTab}
        running={selectedSchedule ? runningId === selectedSchedule.id : false}
        breakerHint={
          selectedSchedule?.contract_id
            ? breakers[selectedSchedule.contract_id] ?? null
            : null
        }
        onClose={closeDrawer}
        approvalItems={selectedApprovals}
        onApprovalDecided={refreshAfterDecision}
        onReviewMapping={() => selectedSchedule && openEdit(selectedSchedule)}
        onRun={() => selectedSchedule && void runSchedule(selectedSchedule.id)}
        onRecoverDestination={(action, reason) =>
          selectedSchedule ? handleRecoverDestination(selectedSchedule.id, action, reason) : undefined}
        onFullResync={() => selectedSchedule && void handleScheduleSync(selectedSchedule.id, "full")}
        onEdit={() => {
          if (!selectedSchedule) return;
          setResumeDrawerAfterEdit(true);
          closeDrawer();
          openEdit(selectedSchedule);
        }}
        onDelete={() => selectedSchedule && void handleDelete(selectedSchedule.id)}
        onToggle={() => selectedSchedule && void toggleEnabled(selectedSchedule)}
        toggleBusy={Boolean(selectedSchedule && togglingId === selectedSchedule.id)}
        toggleBusyLabel={toggleActivating ? "Activating…" : "Pausing…"}
        runRefusal={jobRun.allowed ? "" : jobRun.reason}
        manageRefusal={scheduleManage.allowed ? "" : scheduleManage.reason}
        onResetBreaker={handleResetBreaker}
        onExportYaml={
          selectedSchedule
            ? () => void handleExportOne(selectedSchedule.id)
            : undefined
        }
        onOpenJob={(jobId) => {
          setResumeDrawerAfterEdit(false);
          closeDrawer();
          onOpenJob?.(jobId);
        }}
        onOpenStudio={
          selectedSchedule && (
            scheduleNeedsStudio(selectedSchedule)
            || selectedApprovals.some(inboxNeedsStudio)
          )
            ? () => openStudioFromSchedule(selectedSchedule.id)
            : undefined
        }
      />
      </PageFrame>
    </PageShell>
  );
}
