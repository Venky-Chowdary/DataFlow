/**
 * Datawrap — Universal Data Platform
 */

import { Suspense, useCallback, useEffect, useRef, useState, type ReactNode } from "react";
import { DtIcon, type IconName } from "./components/DtIcon";
import { BrandWordmark } from "./components/BrandWordmark";
import { PageErrorBoundary } from "./components/PageErrorBoundary";
import { ToastProvider, useToast } from "./components/Toast";
import { ConfirmProvider, useConfirm } from "./components/ui/ConfirmDialog";
import { Button } from "./components/ui/Button";
import { WorkspaceSearch, type SearchNavigateTarget } from "./components/ui/WorkspaceSearch";
import { CommandMenu } from "./components/ui/CommandMenu";
import { ShortcutsSheet } from "./components/ui/ShortcutsSheet";
import { shellShortcut } from "./lib/commandRegistry";
import { WorkspaceSwitcher } from "./components/ui/WorkspaceSwitcher";
import { FirstRunWorkspace } from "./components/ui/FirstRunWorkspace";
import { StatusPopover } from "./components/StatusPopover";
import { DataProvider } from "./lib/DataContext";
import { ForcePasswordChange } from "./components/ForcePasswordChange";
import { MfaSessionGate } from "./components/MfaChallenge";
import { PERMISSIONS, PermissionsProvider, useWriteGate } from "./lib/PermissionsContext";
import { StudioActionsProvider } from "./lib/StudioActionsContext";
import { AUTH_REQUIRED_EVENT, ConnectorInUseError, deleteConnector, fetchConnectors, fetchJobs, fetchSchedules, fetchTransferCapabilities, noteApiSuccess, probeApiHealth, shouldMarkApiOffline } from "./lib/api";
import { EMPTY_JOB_HISTORY, type JobHistory } from "./lib/jobHistory";
import { clearSession, readSession, sessionDisplayName, writeSession } from "./lib/session";
import { loadStudioRecovery } from "./lib/studioRecovery";
import { WORKSPACE_CHANGED_EVENT, getActiveWorkspaceId, setActiveWorkspaceId } from "./lib/workspace";
import { WORKSPACE_HYDRATE_FALLBACK_MS, isStaleGeneration } from "./lib/workspaceHydrate";
import { connectorListFailed, connectorListLoaded, connectorListPageState, connectorListPatched, connectorListStarted, connectorListView, initialConnectorList } from "./lib/connectorListLoad";
import { loadSidebarNavCompact, saveSidebarNavCompact } from "./lib/pilotChatStore";
import { useTheme } from "./lib/useTheme";
import { loadTransferLiveCatalog, resolveCatalogIdToType } from "./lib/connectorTypes";
import { Connector, PipelineSchedule, Screen, TransferJob } from "./lib/types";
import { LoginPage } from "./pages/LoginPage";
import { AcceptInvitePage, ForgotPasswordPage, ResetPasswordPage, SignupPage } from "./pages/SignupPage";
import { fetchSignupConfig } from "./lib/signupApi";
import { getStartedStage } from "./lib/getStarted";
import { MarketingSite } from "./pages/marketing/MarketingSite";
import { PilotRail } from "./components/PilotRail";
import { ConnectorModal } from "./components/ConnectorModal";
import { LoadingBlock } from "./components/LoadingState";
import { emailedJobLinkUrl, focusFromHash, inviteLinkToken, isInviteLinkRoute, isResetLinkRoute, isSignedInHelpHash, readAppHash, resetLinkToken, signedInHelpArticleFromHash, signedInScreenFromHash, writeAppHash, writeJobsDeepLink, exitFocusFromHash, type ExitFocus } from "./lib/appNavigation";
import {
  PUBLIC_PAGE_META,
  publicRouteFromHash,
  type PublicRoute,
  writePublicHash,
} from "./lib/publicNavigation"; // help article routes
import { apiOfflineMessage } from "./lib/runtimeEnv";
import { staleDataLabel, useConnectivity } from "./lib/connectivity";
import { usePageMeta } from "./lib/usePageMeta";
import { metaForLogin, metaForScreen } from "./lib/seo";
import type { JobsStudioIntent } from "./pages/JobsPage";
import { DashboardPage } from "./pages/DashboardPage";
import { expireAfterLoad, lazyNamed } from "./lib/lazyPage";

/** Overview is the signed-in home screen — never a separate hashed chunk.
 * Other routes stay lazy; stale Vite hashes reload once (see lazyPage). */
const PilotPage = lazyNamed(() => import("./pages/PilotPage"), "PilotPage");
const TransferPage = lazyNamed(() => import("./pages/TransferPage"), "TransferPage");
const ConnectorsPage = lazyNamed(() => import("./pages/ConnectorsPage"), "ConnectorsPage");
const SchedulesPage = lazyNamed(() => import("./pages/SchedulesPage"), "SchedulesPage");
const TransformsPage = lazyNamed(() => import("./pages/TransformsPage"), "TransformsPage");
const TransformLibraryPage = lazyNamed(() => import("./pages/TransformLibraryPage"), "TransformLibraryPage");
const JobsPage = lazyNamed(() => import("./pages/JobsPage"), "JobsPage");
const ContractsPage = lazyNamed(() => import("./pages/ContractsPage"), "ContractsPage");
const ExitReadinessPage = lazyNamed(() => import("./pages/ExitReadinessPage"), "ExitReadinessPage");
const McpPage = lazyNamed(() => import("./pages/McpPage"), "McpPage");
const QueryPage = lazyNamed(() => import("./pages/QueryPage"), "QueryPage");
const SettingsPage = lazyNamed(() => import("./pages/SettingsPage"), "SettingsPage");
const DocsPage = lazyNamed(() => import("./pages/DocsPage"), "DocsPage");
const BenchmarksPage = lazyNamed(() => import("./pages/BenchmarksPage"), "BenchmarksPage");

/** Each lazy screen by the screen id that opens it, so its code can be fetched early (UX-43). */
const SCREEN_CHUNKS: Partial<Record<Screen, { preload: () => void; whenLoaded: () => Promise<void> }>> = {
  pilot: PilotPage,
  transfer: TransferPage,
  connectors: ConnectorsPage,
  schedules: SchedulesPage,
  transforms: TransformsPage,
  "transform-library": TransformLibraryPage,
  jobs: JobsPage,
  contracts: ContractsPage,
  exit: ExitReadinessPage,
  mcp: McpPage,
  query: QueryPage,
  settings: SettingsPage,
  docs: DocsPage,
  benchmarks: BenchmarksPage,
};

function LazyScreen({ label, children }: { label: string; children: ReactNode }) {
  return (
    <Suspense
      fallback={
        <div className="df2-page df2-route-loading" aria-busy="true">
          <LoadingBlock title={`Loading ${label}…`} />
        </div>
      }
    >
      {children}
    </Suspense>
  );
}

const NAV: { id: Screen; label: string; icon: IconName; desc: string; group: "platform" | "ops" | "system" }[] = [
  { id: "dashboard", label: "Overview", icon: "dashboard", desc: "Health, throughput, and recent jobs", group: "platform" },
  { id: "transfer", label: "Transfer", icon: "transfer", desc: "Move data with preflight gates", group: "platform" },
  { id: "connectors", label: "Connectors", icon: "connectors", desc: "Saved sources & destinations", group: "platform" },
  { id: "contracts", label: "Contracts", icon: "contract", desc: "Schema agreements and breakers", group: "platform" },
  { id: "exit", label: "Exit readiness", icon: "arrow-up-right", desc: "Rehearsed exits and evidence", group: "platform" },
  { id: "jobs", label: "Jobs", icon: "jobs", desc: "Live progress and history", group: "ops" },
  { id: "schedules", label: "Schedules", icon: "schedule", desc: "Recurring syncs", group: "ops" },
  { id: "transforms", label: "Transforms", icon: "transform", desc: "Post-load SQL models", group: "ops" },
  { id: "transform-library", label: "Library", icon: "library", desc: "Reusable pre-load transforms", group: "ops" },
  { id: "query", label: "Query", icon: "search", desc: "Ad-hoc SQL and export", group: "ops" },
  { id: "pilot", label: "Pilot", icon: "ai", desc: "Natural-language assistant", group: "ops" },
  { id: "settings", label: "Settings", icon: "settings", desc: "Security, team, SSO", group: "system" },
  { id: "mcp", label: "MCP", icon: "zap", desc: "IDE tool integrations", group: "system" },
  { id: "docs", label: "Help", icon: "help", desc: "How Datawrap works", group: "system" },
  { id: "benchmarks", label: "Proofs", icon: "speed", desc: "Scale and fidelity benchmarks", group: "system" },
];

const PLATFORM_NAV = NAV.filter((item) => item.group === "platform");
const OPS_NAV = NAV.filter((item) => item.group === "ops");
const SYSTEM_NAV = NAV.filter((item) => item.group === "system");
const DEVELOPER_NAV = SYSTEM_NAV;
/** Move focus to the page content (skip link, WCAG 2.4.1). */
function focusMainContent() {
  const main = document.getElementById("datawrap-main-content");
  if (!main) return;
  main.focus();
}

function readStoredUser() {
  return readSession()?.email ?? "";
}

function AppShell({
  initialScreen = "dashboard",
  userEmail,
  onSignOut,
}: {
  initialScreen?: Screen;
  userEmail: string;
  onSignOut: () => void;
}) {
  const { toast } = useToast();
  useTheme();
  const connectorWrite = useWriteGate(PERMISSIONS.connectorWrite);
  const { confirm } = useConfirm();
  const [screen, setScreenState] = useState<Screen>(() => {
    const signed = signedInScreenFromHash(window.location.hash);
    if (signed) return signed;
    const fromHash = readAppHash();
    if (fromHash) return fromHash;
    return initialScreen === "landing" ? "dashboard" : initialScreen;
  });
  const [helpArticle, setHelpArticle] = useState<ReturnType<typeof signedInHelpArticleFromHash>>(
    () => signedInHelpArticleFromHash(window.location.hash),
  );
  // One source of truth for the list, its loading/error state and the nav badge (D410).
  const [connectorList, setConnectorList] = useState(initialConnectorList<Connector>);
  const connectors = connectorList.rows;
  const connectorView = connectorListView(connectorList);
  const [jobHistory, setJobHistory] = useState<JobHistory>(EMPTY_JOB_HISTORY);
  const jobs = jobHistory.jobs;
  const [schedules, setSchedules] = useState<PipelineSchedule[]>([]);
  const [schedulesLoading, setSchedulesLoading] = useState(true);
  const [schedulesLoadError, setSchedulesLoadError] = useState("");
  const [bootLoading, setBootLoading] = useState(true);
  /** False while no list has loaded and a request may still answer — never a false “no connectors”. */
  const connectorsReady = connectorView.kind !== "loading";
  const connectorsError = connectorView.kind === "error" ? connectorView.message : "";
  const [apiOnline, setApiOnline] = useState(true);
  const [showModal, setShowModal] = useState(false);
  const [modalType, setModalType] = useState("");
  const [editingConnector, setEditingConnector] = useState<Connector | null>(null);
  const [copilotOpen, setCopilotOpen] = useState(false);
  // Stable, so the memoised Pilot does not re-render with every shell render.
  const closeCopilot = useCallback(() => setCopilotOpen(false), []);
  const [commandOpen, setCommandOpen] = useState(false);
  const [shortcutsOpen, setShortcutsOpen] = useState(false);
  const [mobileNavOpen, setMobileNavOpen] = useState(false);
  const [mobileShell, setMobileShell] = useState(() => window.matchMedia("(max-width: 1023px)").matches);
  const [sidebarNavCompact, setSidebarNavCompact] = useState(() => loadSidebarNavCompact());
  const [searchQuery, setSearchQuery] = useState("");
  const [searchFocus, setSearchFocus] = useState<SearchNavigateTarget | null>(() => {
    const focus = focusFromHash(window.location.hash);
    return focus?.jobId || focus?.panel
      ? { screen: focus.screen, jobId: focus.jobId, panel: focus.panel }
      : null;
  });
  /** Exit readiness deep link (`#/exit?system=…&rehearsal=…`); kept until the lazy page applies it. */
  const [exitFocus, setExitFocus] = useState<(ExitFocus & { token: number }) | null>(() => {
    const focus = exitFocusFromHash(window.location.hash);
    return focus && (focus.system || focus.rehearsal) ? { ...focus, token: Date.now() } : null;
  });
  const [connectorsViewToken, setConnectorsViewToken] = useState(0);
  const [firstScreenPaint, setFirstScreenPaint] = useState(true);
  /** Bump to remount Transfer Studio and clear prior job/source/map cache. */
  const [transferStudioKey, setTransferStudioKey] = useState(0);
  /** Seed Transfer Studio source from Connectors drawer (id + token so re-clicks re-apply). */
  const [transferSeedSource, setTransferSeedSource] = useState<{ connectorId: string; token: number } | null>(null);
  /** Jobs → Studio deep-link (Validate / repair proposal / seeded mappings). */
  const [transferStudioIntent, setTransferStudioIntent] = useState<(JobsStudioIntent & { token: number }) | null>(() => {
    const saved = loadStudioRecovery(getActiveWorkspaceId());
    if (!saved?.jobId && !saved?.scheduleId) return null;
    return {
      token: 1,
      step: "source",
      replaceRoute: true,
      jobId: saved.jobId || undefined,
      scheduleId: saved.scheduleId || undefined,
      workspaceId: saved.workspaceOfRoute,
    };
  });
  const searchRef = useRef<HTMLInputElement>(null);
  const mobileNavRef = useRef<HTMLElement>(null);
  const mobileNavButtonRef = useRef<HTMLButtonElement>(null);
  const mobileNavWasOpenRef = useRef(false);
  const mobileNavFocusFrameRef = useRef<number | null>(null);
  /** Keep heavy workspaces mounted after first visit so wizard/query/pilot state is not wiped on nav. */
  const [mountedScreens, setMountedScreens] = useState<Set<Screen>>(() => new Set([screen]));
  const connectorsGen = useRef(0);
  const jobsGen = useRef(0);
  const schedulesGen = useRef(0);

  const setScreen = useCallback((next: Screen) => {
    // Mount keep-alive screens synchronously so the first paint after navigate
    // is not an empty content hole (useEffect mount races Save → Contracts).
    setMountedScreens((prev) => {
      if (prev.has(next)) return prev;
      const nextSet = new Set(prev);
      nextSet.add(next);
      return nextSet;
    });
    setScreenState(next);
    writeAppHash(next);
  }, []);

  const openFreshTransfer = useCallback(() => {
    setTransferSeedSource(null);
    setTransferStudioIntent(null);
    setTransferStudioKey((k) => k + 1);
    setScreen("transfer");
  }, [setScreen]);

  useEffect(() => {
    const onHash = () => {
      const hash = window.location.hash;
      const article = signedInHelpArticleFromHash(hash);
      setHelpArticle(article);
      if (article) {
        setScreenState("docs");
        setMountedScreens((prev) => {
          if (prev.has("docs")) return prev;
          const nextSet = new Set(prev);
          nextSet.add("docs");
          return nextSet;
        });
        return;
      }
      const focus = focusFromHash(hash);
      if (!focus) return;
      // Read before setScreen rewrites the address to the bare screen.
      const exit = exitFocusFromHash(hash);
      if (exit && (exit.system || exit.rehearsal)) setExitFocus({ ...exit, token: Date.now() });
      setScreen(focus.screen);
      if (focus.jobId || focus.panel) {
        setSearchFocus({
          screen: focus.screen,
          jobId: focus.jobId,
          panel: focus.panel,
        });
      }
    };
    window.addEventListener("hashchange", onHash);
    return () => window.removeEventListener("hashchange", onHash);
  }, [setScreen]);

  const showScreen = (id: Screen) => (mountedScreens.has(id) ? (screen === id ? "is-active" : "is-kept") : "");

  usePageMeta(metaForScreen(screen));

  useEffect(() => {
    if (!bootLoading) {
      const t = window.setTimeout(() => setFirstScreenPaint(false), 400);
      return () => window.clearTimeout(t);
    }
    return undefined;
  }, [bootLoading]);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      const action = shellShortcut(e);
      if (action === "menu") {
        // The command menu (UI pass 2): actions for the selection, pages, records.
        e.preventDefault();
        setShortcutsOpen(false);
        setCommandOpen((open) => !open);
      } else if (action === "shortcuts") {
        e.preventDefault();
        setShortcutsOpen(true);
      } else if (e.key === "Escape" && document.activeElement === searchRef.current) {
        searchRef.current?.blur();
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);

  const patchConnector = useCallback((id: string, patch: Partial<Connector>) => {
    setConnectorList((state) => connectorListPatched(state, id, patch));
  }, []);

  const loadConnectors = useCallback(async (notifyOnError = true) => {
    const gen = ++connectorsGen.current;
    // Tagged with the workspace it is for: an answer for another workspace is
    // never shown, and an older success is kept when a newer request fails.
    const workspaceId = getActiveWorkspaceId();
    setConnectorList((state) => connectorListStarted(state, { gen, workspaceId }));
    try {
      const rows = await fetchConnectors();
      setConnectorList((state) => connectorListLoaded(state, { gen, workspaceId, rows }));
      noteApiSuccess();
      setApiOnline(true);
    } catch (err) {
      const msg = err instanceof Error ? err.message : "";
      setConnectorList((state) => connectorListFailed(state, { gen, workspaceId, message: msg }));
      if (isStaleGeneration(gen, connectorsGen.current)) return;
      const authOnly = /authentication required|sign in|401/i.test(msg);
      const timedOut = /timed out|abort/i.test(msg);
      // 401/session is not an outage — Railway /health can still be green.
      const up = await probeApiHealth();
      if (up || authOnly) {
        noteApiSuccess();
        setApiOnline(true);
        if (notifyOnError && authOnly) {
          toast({
            title: "Could not load connectors",
            message: "Sign in again or check connector permissions.",
            tone: "warning",
          });
        } else if (notifyOnError && timedOut && up) {
          // Slow control-plane response, not offline — don't scare the user.
          toast({
            title: "Connectors took longer than usual",
            message: "The API is healthy; retrying in the background.",
            tone: "warning",
          });
        }
      } else if (shouldMarkApiOffline(false)) {
        setApiOnline(false);
        if (notifyOnError) {
          toast({
            title: "Can't reach Datawrap's server",
            message: "Check your network connection, then try again. If it persists, contact your administrator.",
            tone: "error",
          });
        }
      }
      // Below threshold: keep previous online state (no flicker).
    }
  }, [toast]);

  const loadJobs = useCallback(async (notifyOnError = true) => {
    const gen = ++jobsGen.current;
    try {
      const next = await fetchJobs();
      if (isStaleGeneration(gen, jobsGen.current)) return;
      setJobHistory(next);
      noteApiSuccess();
      setApiOnline(true);
    } catch (err) {
      if (isStaleGeneration(gen, jobsGen.current)) return;
      const msg = err instanceof Error ? err.message : "";
      const timedOut = /timed out|abort/i.test(msg);
      if (notifyOnError) {
        const up = await probeApiHealth();
        if (up || timedOut) {
          toast({
            title: timedOut ? "Jobs list took longer than usual" : "Could not refresh jobs",
            message: up
              ? "API is healthy — retrying in the background. Open a job for full detail."
              : "Job history may be temporarily unavailable.",
            tone: "warning",
          });
        } else if (shouldMarkApiOffline(false)) {
          setApiOnline(false);
        }
      }
    }
  }, [toast]);

  const loadSchedules = useCallback(async () => {
    const gen = ++schedulesGen.current;
    setSchedulesLoading(true);
    setSchedulesLoadError("");
    try {
      const rows = await fetchSchedules();
      if (isStaleGeneration(gen, schedulesGen.current)) return;
      setSchedules(rows);
      setSchedulesLoadError("");
      noteApiSuccess();
      setApiOnline(true);
    } catch (err) {
      if (isStaleGeneration(gen, schedulesGen.current)) return;
      const message = err instanceof Error && err.message ? err.message : "Couldn't load schedules";
      setSchedulesLoadError(message);
    } finally {
      if (!isStaleGeneration(gen, schedulesGen.current)) setSchedulesLoading(false);
    }
  }, []);

  useEffect(() => {
    let cancelled = false;
    let started = false;
    const hydrate = async () => {
      started = true;
      if (!cancelled) setBootLoading(true);
      await Promise.allSettled([
        loadConnectors(false),
        loadJobs(false),
        loadSchedules(),
        // Catalog SSOT for transfer-ready drivers — before Transfer Studio paints.
        loadTransferLiveCatalog(fetchTransferCapabilities),
      ]);
      if (!cancelled) setBootLoading(false);
    };

    // First-load Overview undercount: Permissions names the workspace after
    // paint. An immediate fetch has no X-Workspace-Id and counts only unscoped
    // (legacy) jobs. Hard refresh already has the id in localStorage.
    if (getActiveWorkspaceId()) {
      void hydrate();
    }
    const onWorkspaceChanged = () => {
      setTransferStudioKey((k) => k + 1);
      setTransferSeedSource(null);
      setTransferStudioIntent(null);
      void hydrate();
    };
    window.addEventListener(WORKSPACE_CHANGED_EVENT, onWorkspaceChanged);
    const fallback = window.setTimeout(() => {
      if (!started) void hydrate();
    }, WORKSPACE_HYDRATE_FALLBACK_MS);

    return () => {
      cancelled = true;
      window.clearTimeout(fallback);
      window.removeEventListener(WORKSPACE_CHANGED_EVENT, onWorkspaceChanged);
    };
  }, [loadConnectors, loadJobs, loadSchedules]);

  useEffect(() => {
    if (screen !== "jobs" && screen !== "dashboard") return;
    // Same race as boot: a dashboard mount used to list jobs before
    // X-Workspace-Id existed, so Overview painted the unscoped page.
    if (!getActiveWorkspaceId()) return;
    loadJobs(false);
  }, [screen, loadJobs]);

  useEffect(() => {
    const onResize = () => {
      setMobileShell(window.innerWidth < 1024);
      if (window.innerWidth >= 1024) setMobileNavOpen(false); // matches --df-bp-lg / CSS 1023 overlay shell
      if (window.innerWidth < 1280) setCopilotOpen(false);
    };
    window.addEventListener("resize", onResize);
    return () => window.removeEventListener("resize", onResize);
  }, []);

  useEffect(() => {
    if (!mobileShell || !mobileNavOpen) {
      if (mobileShell && mobileNavWasOpenRef.current) mobileNavButtonRef.current?.focus();
      mobileNavWasOpenRef.current = false;
      return;
    }

    mobileNavWasOpenRef.current = true;
    mobileNavFocusFrameRef.current = window.requestAnimationFrame(() => {
      mobileNavFocusFrameRef.current = null;
      const candidates = mobileNavRef.current?.querySelectorAll<HTMLElement>(
        'button:not([disabled]), a[href], [tabindex]:not([tabindex="-1"])',
      );
      const firstVisible = candidates && [...candidates].find((candidate) => {
        const style = window.getComputedStyle(candidate);
        return style.display !== "none"
          && style.visibility !== "hidden"
          && candidate.getClientRects().length > 0;
      });
      firstVisible?.focus({ preventScroll: true });
    });
    const closeOnEscape = (event: KeyboardEvent) => {
      if (event.key !== "Escape") return;
      event.preventDefault();
      setMobileNavOpen(false);
    };
    document.addEventListener("keydown", closeOnEscape);
    return () => {
      if (mobileNavFocusFrameRef.current !== null) {
        window.cancelAnimationFrame(mobileNavFocusFrameRef.current);
        mobileNavFocusFrameRef.current = null;
      }
      document.removeEventListener("keydown", closeOnEscape);
    };
  }, [mobileNavOpen, mobileShell]);

  // Soft poll — avoid hammering the API during Transfer Studio introspect/map.
  useEffect(() => {
    const poll = window.setInterval(() => {
      if (document.hidden) return;
      if (screen === "transfer" || screen === "pilot") return;
      void loadConnectors(false);
    }, 60_000);
    return () => window.clearInterval(poll);
  }, [loadConnectors, screen]);

  // Dedicated health pulse — recovers the banner when Railway is green again,
  // and only flips offline after repeated health failures (not one slow request).
  useEffect(() => {
    const pulse = window.setInterval(async () => {
      if (document.hidden) return;
      const up = await probeApiHealth();
      if (up) {
        noteApiSuccess();
        setApiOnline(true);
      } else if (shouldMarkApiOffline(false)) {
        setApiOnline(false);
      }
    }, 30_000);
    return () => window.clearInterval(pulse);
  }, []);

  useEffect(() => {
    const onConnectorsChanged = () => {
      void loadConnectors(false);
    };
    window.addEventListener("df2:connectors-changed", onConnectorsChanged);
    return () => window.removeEventListener("df2:connectors-changed", onConnectorsChanged);
  }, [loadConnectors]);

  useEffect(() => {
    const onAuthRequired = () => {
      toast({
        title: "Session expired",
        message: "Sign in again to load connectors, jobs, and transfers.",
        tone: "warning",
      });
      onSignOut();
    };
    window.addEventListener(AUTH_REQUIRED_EVENT, onAuthRequired);
    return () => window.removeEventListener(AUTH_REQUIRED_EVENT, onAuthRequired);
  }, [onSignOut, toast]);

  const navigateFromSearch = (target: SearchNavigateTarget) => {
    setScreen(target.screen);
    setSearchFocus(target);
    if (target.screen === "connectors") setConnectorsViewToken((n) => n + 1);
    setSearchQuery("");
    searchRef.current?.blur();
  };

  useEffect(() => {
    if (!searchFocus) return;
    // The focus is a prop of a lazy screen: drop it only once that screen's code
    // has loaded, or a slow chunk mounts the page after the link is gone.
    const loaded = SCREEN_CHUNKS[searchFocus.screen]?.whenLoaded() ?? Promise.resolve();
    return expireAfterLoad(loaded, 800, () => setSearchFocus(null));
  }, [searchFocus]);

  const userInitial = userEmail ? userEmail.charAt(0).toUpperCase() : "U";
  const userShort = sessionDisplayName(readSession(), userEmail);

  /** Refuse in words: a viewer must never see a silent no-op. */
  const refuseConnectorWrite = () => {
    toast({ title: "No write permission", message: connectorWrite.reason, tone: "warning" });
  };

  const openModal = (type?: string) => {
    if (!connectorWrite.allowed) {
      refuseConnectorWrite();
      return;
    }
    setEditingConnector(null);
    setModalType(type ? resolveCatalogIdToType(type) : "");
    setShowModal(true);
  };

  const openEditModal = (connector: Connector) => {
    if (!connectorWrite.allowed) {
      refuseConnectorWrite();
      return;
    }
    setEditingConnector(connector);
    setModalType(connector.type);
    setShowModal(true);
  };

  const contentInnerClass =
    screen === "pilot"
      ? "df2-content-flush"
      : screen === "transfer"
        ? "df2-content-studio"
        : screen === "jobs"
          ? "df2-content-viewport"
          : "df2-content-document";

  /** Document pages own the scroll on the host; immersive/viewport pages lock it
      and scroll internally. Deterministic class beats the legacy :has() toggles. */
  const contentScrolls = contentInnerClass === "df2-content-document";
  const contentModeClass = contentScrolls ? "df2-content-scroll" : "df2-content-fixed";

  useEffect(() => {
    const scrollHost = document.querySelector<HTMLElement>(".df2-content");
    if (!scrollHost) return;

    // Reset to top on every route / keep-alive swap. Overflow is governed purely
    // by the .df2-content-scroll / .df2-content-fixed class (no inline mutation
    // that could get stuck fighting !important rules).
    scrollHost.scrollTop = 0;
    const raf = window.requestAnimationFrame(() => {
      void scrollHost.offsetHeight; // force reflow so scrollHeight is recomputed
      scrollHost.scrollTop = 0;
    });
    return () => window.cancelAnimationFrame(raf);
  }, [screen, bootLoading]);

  const showCopilotRail = screen !== "pilot" && copilotOpen;
  const showCopilotEdge = screen !== "pilot" && !copilotOpen;
  const currentNav = NAV.find((n) => n.id === screen);
  const offlineCopy = apiOfflineMessage();
  const net = useConnectivity();
  const retryConnection = async () => {
    const up = await probeApiHealth();
    if (up) {
      noteApiSuccess();
      setApiOnline(true);
      await Promise.allSettled([loadConnectors(false), loadJobs(false), loadSchedules()]);
    }
  };
  const runningJobsCount = jobs.filter((j) => j.status === "running" || j.status === "pending").length;
  const failedJobsCount = jobs.filter((j) => j.status === "failed").length;
  // D410: every page that lists connectors gets the list's own load state, so
  // [] reads as "no connections" only after a successful answer.
  const retryConnectors = useCallback(() => void loadConnectors(), [loadConnectors]);
  const connectorStatus = connectorListPageState(connectorView, retryConnectors);
  const unhealthyConnectorsCount = connectors.filter((c) => c.last_test_ok === false).length;
  return (
    <div
      className={`df2-app ${showCopilotRail ? "df2-app-with-rail" : ""} ${
        showCopilotEdge ? "df2-app-with-edge" : ""
      } ${sidebarNavCompact ? "df2-sidebar-nav-compact" : ""}`}
    >
      {/* UX-13 (WCAG 2.4.1): the first tab stop skips the chrome. A hash link
          would be read as a route, so it moves focus itself. */}
      <a
        className="df2-skip-link"
        href="#datawrap-main-content"
        onClick={(e) => {
          e.preventDefault();
          focusMainContent();
        }}
      >
        Skip to main content
      </a>
      {mobileNavOpen && (
        <div className="df2-overlay" onClick={() => setMobileNavOpen(false)} role="presentation" />
      )}

      <aside
        ref={mobileNavRef}
        id="df2-sidebar-navigation"
        className={`df2-sidebar ${mobileNavOpen ? "open" : ""}`}
        aria-label="Main navigation"
        aria-hidden={mobileShell ? !mobileNavOpen : undefined}
        inert={mobileShell && !mobileNavOpen}
      >
        <div className="df2-sidebar-brand">
          <BrandWordmark
            markSize={sidebarNavCompact ? 32 : 34}
            word={!sidebarNavCompact}
            title=""
          />
          <button
            type="button"
            className="df2-sidebar-collapse-btn"
            onClick={() => {
              setSidebarNavCompact((c) => {
                const next = !c;
                saveSidebarNavCompact(next);
                return next;
              });
            }}
            aria-label={sidebarNavCompact ? "Expand navigation" : "Collapse navigation"}
            title={sidebarNavCompact ? "Expand navigation" : "Collapse navigation"}
            aria-pressed={!sidebarNavCompact}
          >
            <DtIcon name="panel-left" size={16} />
          </button>
        </div>

        <nav className="df2-nav">
          <div className="df2-nav-group-label">Platform</div>
          {PLATFORM_NAV.map((item) => (
            <button
              key={item.id}
              type="button"
              className={`df2-nav-item ${screen === item.id ? "active" : ""}`}
              onClick={() => { setScreen(item.id); setMobileNavOpen(false); }}
              aria-current={screen === item.id ? "page" : undefined}
              aria-label={item.label}
              title={item.desc}
            >
              <span className="dt-nav-icon" aria-hidden>
                <DtIcon name={item.icon} size={18} />
              </span>
              <span>{item.label}</span>
              {item.id === "connectors" && connectors.length > 0 && (
                <span className="df2-nav-badge" aria-hidden="true"> {connectors.length}</span>
              )}
            </button>
          ))}

          <div className="df2-nav-group-label">Operations</div>
          {OPS_NAV.map((item) => (
            <button
              key={item.id}
              type="button"
              className={`df2-nav-item ${screen === item.id ? "active" : ""}`}
              onClick={() => { setScreen(item.id); setMobileNavOpen(false); }}
              aria-current={screen === item.id ? "page" : undefined}
              aria-label={item.label}
              title={item.desc}
            >
              <span className="dt-nav-icon" aria-hidden>
                <DtIcon name={item.icon} size={18} />
              </span>
              <span>{item.label}</span>
              {item.id === "jobs" && jobHistory.total > 0 && (
                <span className="df2-nav-badge" aria-hidden="true"> {jobHistory.total}</span>
              )}
            </button>
          ))}

          <div className="df2-nav-group-label">System</div>
          {SYSTEM_NAV.map((item) => (
            <button
              key={item.id}
              type="button"
              className={`df2-nav-item ${screen === item.id ? "active" : ""}`}
              onClick={() => { setScreen(item.id); setMobileNavOpen(false); }}
              aria-current={screen === item.id ? "page" : undefined}
              aria-label={item.label}
              title={item.desc}
            >
              <span className="dt-nav-icon" aria-hidden>
                <DtIcon name={item.icon} size={18} />
              </span>
              <span>{item.label}</span>
            </button>
          ))}
        </nav>

        <div className="df2-sidebar-foot">
          {/* New transfer lives in the topbar only — one CTA, one place. */}
          <div className="df2-sidebar-user">
            <button
              type="button"
              className="df2-user-row"
              onClick={() => setScreen("settings")}
              title={userEmail || "Account settings"}
              aria-label={userEmail || "Account settings"}
            >
              <span className="df2-user-avatar" aria-hidden>{userInitial}</span>
              <span className="df2-user-meta">
                <strong>{userShort}</strong>
                <small>{userEmail || "Workspace"}</small>
              </span>
            </button>
            <div className="df2-user-actions">
              <button type="button" onClick={() => setScreen("settings")} title="Settings">
                <DtIcon name="settings" size={14} />
                <span className="df2-sidebar-collapse-label">Settings</span>
              </button>
              <button type="button" onClick={onSignOut} title="Sign out">
                <DtIcon name="sign-out" size={14} />
                <span className="df2-sidebar-collapse-label">Sign out</span>
              </button>
            </div>
          </div>
        </div>
      </aside>

      <div className="df2-main">
        <header className="df2-topbar">
          <div className="df2-topbar-left">
            <button
              type="button"
              className="df2-mobile-menu"
              onClick={() => setMobileNavOpen((o) => !o)}
              aria-label="Open navigation"
              aria-expanded={mobileNavOpen}
              aria-controls="df2-sidebar-navigation"
              ref={mobileNavButtonRef}
            >
              <DtIcon name="menu" size={20} />
            </button>
            <WorkspaceSwitcher className="df2-topbar-workspace" id="df2-topbar-workspace" showLabel={false} />
            <div className="df2-breadcrumb">
              <span>Workspace</span>
              <strong> {currentNav?.label ?? "Datawrap"}</strong>
            </div>
            <CommandMenu
              open={commandOpen}
              onOpenChange={setCommandOpen}
              navItems={NAV}
              jobs={jobs}
              connectors={connectors}
              schedules={schedules}
              onNavigate={navigateFromSearch}
              onShowShortcuts={() => setShortcutsOpen(true)}
            />
            <ShortcutsSheet open={shortcutsOpen} onClose={() => setShortcutsOpen(false)} />
            <WorkspaceSearch
              query={searchQuery}
              onQueryChange={setSearchQuery}
              onNavigate={navigateFromSearch}
              navItems={NAV}
              connectors={connectors}
              jobs={jobs}
              schedules={schedules}
              inputRef={searchRef}
            />
          </div>
          <div className="df2-topbar-actions">
            {sidebarNavCompact && (
              <button
                type="button"
                className="df2-sidebar-expand-topbar"
                onClick={() => {
                  setSidebarNavCompact(false);
                  saveSidebarNavCompact(false);
                }}
                aria-label="Expand navigation"
                title="Expand navigation"
              >
                <DtIcon name="menu" size={18} />
              </button>
            )}
            <StatusPopover
              apiOnline={apiOnline}
              failedJobsCount={failedJobsCount}
              runningJobsCount={runningJobsCount}
              unhealthyConnectorsCount={unhealthyConnectorsCount}
              onNavigate={setScreen}
            />
            {screen !== "pilot" && (
              <Button
                variant="ghost"
                className={`df2-topbar-pilot ${copilotOpen ? "active" : ""}`}
                onClick={() => setCopilotOpen((o) => !o)}
                aria-label="Toggle Datawrap Pilot"
                leadingIcon={<DtIcon name="sparkle" size={16} />}
              >
                <span className="df2-topbar-btn-text">Pilot</span>
              </Button>
            )}
            {screen !== "pilot" && (
              <Button
                variant="primary"
                className="df2-topbar-new-transfer"
                onClick={openFreshTransfer}
                aria-label="New transfer"
                leadingIcon={<DtIcon name="plus" size={16} />}
              >
                <span className="df2-topbar-btn-text">New transfer</span>
                <span className="df2-topbar-btn-text-short" aria-hidden="true">New</span>
              </Button>
            )}
          </div>
        </header>

        {(!apiOnline || !net.online) && (
          // UX-17: say the connection is gone, say how old the screen is, and
          // offer the retry — the lists below keep their last data, labelled.
          <div className="df2-api-offline-banner df2-alert df2-alert-error" role="alert" data-testid="offline-banner">
            <DtIcon name="alert" size={18} />
            <div>
              <strong>
                {net.reason === "browser-offline"
                  ? "You're offline"
                  : net.reason === "api-unreachable"
                    ? "Can't reach Datawrap"
                    : offlineCopy.title}
              </strong>
              <p>
                {net.online && apiOnline ? offlineCopy.body : `${staleDataLabel(net.lastSyncedAt)} Changes can't be saved until the connection is back.`}
              </p>
            </div>
            <Button size="sm" variant="secondary" onClick={() => void retryConnection()}>
              Retry now
            </Button>
          </div>
        )}

        <FirstRunWorkspace />

        <main
          id="datawrap-main-content"
          className={`df2-content ${contentModeClass}`}
          tabIndex={-1}
          aria-label={currentNav?.label ?? "Workspace"}
          data-stale={!net.online || !apiOnline ? "true" : undefined}
        >
        {bootLoading && (
          <div className="df2-boot-progress" role="progressbar" aria-label="Loading workspace">
            <div className="df2-boot-progress-fill" />
          </div>
        )}
        <div
          className={`df2-content-inner ${contentInnerClass} ${bootLoading ? "is-booting" : ""} ${firstScreenPaint ? "is-first-screen" : ""}`}
        >
          <div className="df2-screen-panel">
            <LazyScreen label={NAV.find((n) => n.id === screen)?.label || "workspace"}>
            {mountedScreens.has("dashboard") && (
                <div className={`df2-screen-keep ${showScreen("dashboard")}`} hidden={screen !== "dashboard"} aria-hidden={screen !== "dashboard"}>
                <PageErrorBoundary label="Overview">
                  <DashboardPage
                    connectors={connectors}
                    {...connectorStatus}
                    jobs={jobs}
                    history={jobHistory}
                    listsLoading={bootLoading}
                    schedules={schedules}
                    schedulesLoading={schedulesLoading}
                    schedulesLoadError={schedulesLoadError}
                    onRetrySchedules={() => void loadSchedules()}
                    onOpenConnectors={() => setScreen("connectors")}
                    onOpenJobs={() => setScreen("jobs")}
                    onOpenJob={(jobId, panel) => navigateFromSearch({ screen: "jobs", jobId, panel })}
                    onOpenPipeline={(scheduleId) =>
                      navigateFromSearch({ screen: "schedules", scheduleId })
                    }
                    onOpenSchedules={() => setScreen("schedules")}
                    onStartTransfer={() => {
                      setTransferStudioIntent(null);
                      setScreen("transfer");
                    }}
                  />
                </PageErrorBoundary>
                </div>
              )}
              {mountedScreens.has("pilot") && (
                <div className={`df2-screen-keep ${showScreen("pilot")}`} hidden={screen !== "pilot"} aria-hidden={screen !== "pilot"}>
                <PageErrorBoundary label="Datawrap Pilot">
                  <PilotPage onNavigate={setScreen} />
                </PageErrorBoundary>
                </div>
              )}
              {mountedScreens.has("transfer") && (
                <div className={`df2-screen-keep ${showScreen("transfer")}`} hidden={screen !== "transfer"} aria-hidden={screen !== "transfer"}>
                <PageErrorBoundary label="Transfer Studio">
                  <TransferPage
                    key={transferStudioKey}
                    connectors={connectors}
                    {...connectorStatus}
                    seedSourceConnector={transferSeedSource}
                    seedStudioIntent={transferStudioIntent}
                    onOpenSchedules={() => setScreen("schedules")}
                    onOpenContracts={() => setScreen("contracts")}
                    onFreshTransfer={openFreshTransfer}
                    onTransferComplete={(verification) => {
                      loadJobs();
                      void loadSchedules();
                      // Same words as the run header: the Trust Report verdict, and green
                      // only when it is proven or explained.
                      toast({
                        title: "Transfer completed",
                        message: verification?.verdict
                          ? `Verification: ${verification.word}. The Trust Report is on the job in Jobs.`
                          : "The Trust Report is on the job in Jobs.",
                        tone: verification?.supportsSuccess ? "success" : "info",
                      });
                    }}
                  />
                </PageErrorBoundary>
                </div>
              )}
              {mountedScreens.has("query") && (
                <div className={`df2-screen-keep ${showScreen("query")}`} hidden={screen !== "query"} aria-hidden={screen !== "query"}>
                <PageErrorBoundary label="Query Playground">
                  <QueryPage connectors={connectors} {...connectorStatus} />
                </PageErrorBoundary>
                </div>
              )}
              {mountedScreens.has("connectors") && (
                <div className={`df2-screen-keep ${showScreen("connectors")}`} hidden={screen !== "connectors"} aria-hidden={screen !== "connectors"}>
                <PageErrorBoundary label="Connectors">
                  <ConnectorsPage
                    connectors={connectors}
                    connectorsLoading={!connectorsReady}
                    connectorsError={connectorsError}
                    jobs={jobs}
                    schedules={schedules}
                    onAdd={openModal}
                    onEdit={openEditModal}
                    onDelete={handleDeleteConnector}
                    onRefresh={loadConnectors}
                    onConnectorPatch={patchConnector}
                    connectorEditorOpen={showModal && Boolean(editingConnector)}
                    onOpenTransfer={(connectorId) => {
                      if (connectorId) {
                        setTransferSeedSource({ connectorId, token: Date.now() });
                      }
                      setScreen("transfer");
                    }}
                    onOpenJob={(jobId) => navigateFromSearch({ screen: "jobs", jobId })}
                    showConnectionsTab={connectorsViewToken}
                    highlightConnectorId={
                      searchFocus?.screen === "connectors" ? searchFocus.connectorId : undefined
                    }
                  />
                </PageErrorBoundary>
                </div>
              )}
              {mountedScreens.has("schedules") && (
                <div className={`df2-screen-keep ${showScreen("schedules")}`} hidden={screen !== "schedules"} aria-hidden={screen !== "schedules"}>
                <PageErrorBoundary label="Schedules">
                  <SchedulesPage
                    connectors={connectors}
                    {...connectorStatus}
                    onViewJobs={() => setScreen("jobs")}
                    onOpenJob={(jobId) => navigateFromSearch({ screen: "jobs", jobId })}
                    onSchedulesChange={loadSchedules}
                    highlightScheduleId={
                      searchFocus?.screen === "schedules" ? searchFocus.scheduleId : undefined
                    }
                    onStartTransfer={(intent) => {
                      if (intent && (intent.sourceConnectorId || intent.destConnectorId || intent.step)) {
                        setTransferStudioIntent({ ...intent, token: Date.now() });
                      } else {
                        setTransferStudioIntent(null);
                      }
                      setScreen("transfer");
                    }}
                  />
                </PageErrorBoundary>
                </div>
              )}
              {mountedScreens.has("transforms") && (
                <div className={`df2-screen-keep ${showScreen("transforms")}`} hidden={screen !== "transforms"} aria-hidden={screen !== "transforms"}>
                <PageErrorBoundary label="Transformations">
                  <TransformsPage connectors={connectors} {...connectorStatus} onNavigate={setScreen} />
                </PageErrorBoundary>
                </div>
              )}
              {mountedScreens.has("transform-library") && (
                <div className={`df2-screen-keep ${showScreen("transform-library")}`} hidden={screen !== "transform-library"} aria-hidden={screen !== "transform-library"}>
                <PageErrorBoundary label="Transform Library">
                  <TransformLibraryPage />
                </PageErrorBoundary>
                </div>
              )}
              {mountedScreens.has("jobs") && (
                <div className={`df2-screen-keep ${showScreen("jobs")}`} hidden={screen !== "jobs"} aria-hidden={screen !== "jobs"}>
                <PageErrorBoundary label="Job Theater">
                  <JobsPage
                    active={screen === "jobs"}
                    jobs={jobs}
                    history={jobHistory}
                    onLoadPage={fetchJobs}
                    onRefresh={loadJobs}
                    onStartTransfer={(intent) => {
                      if (intent && (intent.step || intent.repairProposalId || intent.jobId || intent.mappings?.length)) {
                        setTransferStudioIntent({ ...intent, token: Date.now() });
                      } else {
                        setTransferStudioIntent(null);
                      }
                      setScreen("transfer");
                    }}
                    initialJobId={searchFocus?.screen === "jobs" ? searchFocus.jobId : undefined}
                    initialPanel={searchFocus?.screen === "jobs" ? searchFocus.panel : undefined}
                  />
                </PageErrorBoundary>
                </div>
              )}
              {mountedScreens.has("contracts") && (
                <div className={`df2-screen-keep ${showScreen("contracts")}`} hidden={screen !== "contracts"} aria-hidden={screen !== "contracts"}>
                <PageErrorBoundary label="Contracts">
                  <ContractsPage active={screen === "contracts"} />
                </PageErrorBoundary>
                </div>
              )}
              {mountedScreens.has("exit") && (
                <div className={`df2-screen-keep ${showScreen("exit")}`} hidden={screen !== "exit"} aria-hidden={screen !== "exit"}>
                <PageErrorBoundary label="Exit readiness">
                  <ExitReadinessPage
                    active={screen === "exit"}
                    connectors={connectors}
                    {...connectorStatus}
                    focus={exitFocus}
                    onOpenJob={(jobId) => writeJobsDeepLink(jobId)}
                  />
                </PageErrorBoundary>
                </div>
              )}
              {mountedScreens.has("mcp") && (
                <div className={`df2-screen-keep ${showScreen("mcp")}`} hidden={screen !== "mcp"} aria-hidden={screen !== "mcp"}>
                <PageErrorBoundary label="MCP Server">
                  <McpPage />
                </PageErrorBoundary>
                </div>
              )}
              {mountedScreens.has("docs") && (
                <div className={`df2-screen-keep ${showScreen("docs")}`} hidden={screen !== "docs"} aria-hidden={screen !== "docs"}>
                <PageErrorBoundary label="Docs">
                  <DocsPage helpArticle={helpArticle} onOpenTransfer={openFreshTransfer} />
                </PageErrorBoundary>
                </div>
              )}
              {mountedScreens.has("benchmarks") && (
                <div className={`df2-screen-keep ${showScreen("benchmarks")}`} hidden={screen !== "benchmarks"} aria-hidden={screen !== "benchmarks"}>
                <PageErrorBoundary label="Benchmarks">
                  <BenchmarksPage />
                </PageErrorBoundary>
                </div>
              )}
              {mountedScreens.has("settings") && (
                <div className={`df2-screen-keep ${showScreen("settings")}`} hidden={screen !== "settings"} aria-hidden={screen !== "settings"}>
                <PageErrorBoundary label="Settings">
                  <SettingsPage onOpenConnectors={() => setScreen("connectors")} />
                </PageErrorBoundary>
                </div>
              )}
            </LazyScreen>
          </div>
        </div>
        </main>
      </div>

      {showCopilotRail && (
        <PilotRail onNavigate={setScreen} onClose={closeCopilot} />
      )}

      {showModal && (
        <ConnectorModal
          initialType={modalType}
          editing={editingConnector}
          onClose={() => { setShowModal(false); setEditingConnector(null); }}
          onSaved={async () => {
            await loadConnectors();
            setConnectorsViewToken((n) => n + 1);
            setScreen("connectors");
            // Toast owned by ConnectorModal (includes connector name) — do not double-fire.
          }}
        />
      )}

      {/* Mid-right edge tab only — no bottom-corner FAB (duplicates the rail Pilot). */}
      {showCopilotEdge && (
        <button
          type="button"
          className="df2-copilot-edge-open"
          onClick={() => setCopilotOpen(true)}
          aria-label="Expand Datawrap Pilot"
          title="Expand Datawrap Pilot"
        >
          <DtIcon name="sparkle" size={14} />
          <span>Pilot</span>
        </button>
      )}
    </div>
  );

  async function handleDeleteConnector(id: string) {
    if (!connectorWrite.allowed) {
      refuseConnectorWrite();
      return;
    }
    const target = connectors.find((c) => c.id === id);
    // D432: schedules that use this connection are named and paused, never
    // left pointing at a deleted id. The API checks the same list again.
    const bound = schedules.filter((s) => s.source_connector_id === id || s.dest_connector_id === id);
    const ask = (rows: Array<{ id: string; name: string }>) => confirm({
      title: `Delete ${target?.name ?? "this connector"}?`,
      message: rows.length
        ? `${rows.length} schedule${rows.length === 1 ? " uses" : "s use"} this connection: ${rows.map((r) => `“${r.name}”`).join(", ")}. `
          + "Deleting it pauses them; each keeps its history and shows “connection deleted” until you re-select a connection. "
          + "This also removes the saved credentials."
        : "This removes saved credentials for this connection. No schedule uses it.",
      confirmLabel: rows.length ? `Pause ${rows.length} schedule${rows.length === 1 ? "" : "s"} and delete` : "Delete connection",
      cancelLabel: "Keep connection",
      tone: "danger",
    });
    if (!(await ask(bound))) return;

    const remove = (rows: Array<{ id: string }>) => deleteConnector(
      id,
      rows.length ? { action: "pause", scheduleIds: rows.map((r) => r.id) } : undefined,
    );
    try {
      try {
        await remove(bound);
      } catch (err) {
        // The schedule list was stale: the API names the schedules bound now.
        if (!(err instanceof ConnectorInUseError) || err.boundSchedules.length === 0) throw err;
        if (!(await ask(err.boundSchedules))) return;
        await remove(err.boundSchedules);
      }
      await loadConnectors();
      if (bound.length) void loadSchedules();
      setTransferSeedSource((seed) => (seed?.connectorId === id ? null : seed));
      toast({ title: "Connector removed", message: bound.length ? "Its schedules were paused." : undefined, tone: "success" });
    } catch (err) {
      toast({
        title: "Delete failed",
        message: err instanceof Error && err.message ? err.message : "Could not remove this connector.",
        tone: "error",
      });
    }
  }
}

export function DataTransferApp() {
  return (
    <ToastProvider>
      <ConfirmProvider>
        <DataTransferAppInner />
      </ConfirmProvider>
    </ToastProvider>
  );
}

function DataTransferAppInner() {
  // Emailed job links (/jobs/<id>, D339) become the Jobs hash before any
  // screen state reads the URL.
  useState(() => {
    const next = emailedJobLinkUrl(window.location.pathname, window.location.search, window.location.hash);
    if (next) window.history.replaceState(null, "", next);
    return next;
  });
  const [signupSeed, setSignupSeed] = useState<{ challengeId: string; email: string } | null>(null);
  // Emailed reset links land on /reset-password#token=... — capture the
  // token once at boot; the page itself strips it from the URL.
  const [resetToken] = useState<string>(() =>
    resetLinkToken(window.location.pathname, window.location.hash));
  // Invitation links land on /accept-invite#token=... — kept in state so a
  // sign-in detour comes back to the same invitation.
  const [inviteToken, setInviteToken] = useState<string>(() =>
    inviteLinkToken(window.location.pathname, window.location.hash));
  const [stage, setStage] = useState<"landing" | "login" | "signup" | "forgot" | "reset-link" | "invite-link" | "app">(() => {
    if (resetToken) {
      return "reset-link";
    }
    if (inviteToken) return "invite-link";
    if (readStoredUser()) return "app";
    return "landing";
  });
  const [publicRoute, setPublicRoute] = useState<PublicRoute>(() => publicRouteFromHash(window.location.hash) ?? "home");
  const [entryScreen, setEntryScreen] = useState<Screen>(() => readAppHash() ?? "dashboard");
  const [userEmail, setUserEmail] = useState(readStoredUser);

  useEffect(() => {
    const syncFromHash = () => {
      if (isResetLinkRoute(window.location.pathname, window.location.hash)) return;
      if (isInviteLinkRoute(window.location.pathname, window.location.hash)) return;
      const hash = window.location.hash;
      const session = readStoredUser();
      const screen = session
        ? signedInScreenFromHash(hash)
        : readAppHash();
      const pub = publicRouteFromHash(hash);

      if (session && screen) {
        setEntryScreen(screen);
        setStage("app");
        return;
      }
      if (pub) {
        setPublicRoute(pub);
        setStage("landing");
        return;
      }
      if (screen && !session) {
        setEntryScreen(screen);
        setStage("login");
        return;
      }
      setPublicRoute("home");
      setStage(session ? "app" : "landing");
    };

    syncFromHash();
    window.addEventListener("hashchange", syncFromHash);
    return () => window.removeEventListener("hashchange", syncFromHash);
  }, []);

  useEffect(() => {
    // Tokens now come in the URL fragment (not the query string) so they are
    // never sent to the server or logged by proxies.
    const fragment = window.location.hash.replace(/^#/, "");
    const params = new URLSearchParams(fragment || window.location.search);
    const token = params.get("sso_token");
    const expiresRaw = params.get("expires_at");
    const email = params.get("sso_email");
    if (!token || !expiresRaw || !email) return;

    const expires_at = Number(expiresRaw);
    writeSession(
      {
        email,
        name: email.split("@")[0] || email,
        role: "member",
        token,
        expires_at,
        signed_in_at: Date.now(),
      },
      true,
    );
    window.history.replaceState({}, "", window.location.pathname + window.location.search);
    setUserEmail(email);
    setStage("app");
  }, []);

  const requestApp = (target: Screen) => {
    setEntryScreen(target);
    setStage(userEmail ? "app" : "login");
  };

  const getStarted = async () => {
    setEntryScreen("transfer");
    const stageNext = getStartedStage(Boolean(userEmail), userEmail ? false : (await fetchSignupConfig()).enabled);
    if (stageNext === "app") {
      requestApp("transfer");
      return;
    }
    setSignupSeed(null);
    setStage(stageNext);
  };

  const navigatePublic = (route: PublicRoute) => {
    setPublicRoute(route);
    setStage("landing");
    writePublicHash(route);
  };

  const handleAuthenticated = (email: string) => {
    setUserEmail(email);
    if (inviteToken) {
      setStage("invite-link");
      return;
    }
    if (!isSignedInHelpHash(window.location.hash)) {
      writeAppHash(entryScreen, true);
    }
    setStage("app");
  };

  const signOut = () => {
    clearSession();
    setUserEmail("");
    setEntryScreen("dashboard");
    setPublicRoute("home");
    writePublicHash("home", true);
    setStage("landing");
  };

  const marketingMeta = PUBLIC_PAGE_META[publicRoute];
  const publicMeta =
    stage === "landing"
      ? {
          title: marketingMeta.title,
          description: marketingMeta.description,
          keywords:
            marketingMeta.keywords
            || "Datawrap, data transfer, migration, ETL, Transfer Studio, semantic mapping, preflight",
          canonicalPath: marketingMeta.canonicalPath || "#/",
          robots: marketingMeta.robots,
          ogType: "website" as const,
        }
      : stage === "login"
        ? metaForLogin()
        : metaForScreen(entryScreen);
  usePageMeta(publicMeta);

  // UX-43: fetch the screen sign-in will open while the form is on screen, not
  // after the login answers; the content area then paints with the shell.
  useEffect(() => {
    if (stage === "login") SCREEN_CHUNKS[entryScreen]?.preload();
  }, [stage, entryScreen]);

  useEffect(() => {
    if (stage === "app") {
      if (isSignedInHelpHash(window.location.hash)) return;
      writeAppHash(entryScreen, true);
    }
  }, [stage, entryScreen]);

  return (
    <>
      {stage === "landing" && (
        <MarketingSite
          route={publicRoute}
          onNavigate={navigatePublic}
          onLogin={() => requestApp("dashboard")}
          onGetStarted={() => void getStarted()}
        />
      )}

      {stage === "login" && (
        <LoginPage
          target={entryScreen}
          onAuthenticated={handleAuthenticated}
          onBack={() => {
            setPublicRoute("home");
            writePublicHash("home", true);
            setStage("landing");
          }}
          onSignup={() => { setSignupSeed(null); setStage("signup"); }}
          onForgotPassword={() => setStage("forgot")}
          onVerifyPending={(challengeId, email) => {
            setSignupSeed({ challengeId, email });
            setStage("signup");
          }}
          onLegal={(route) => {
            setPublicRoute(route);
            writePublicHash(route);
            setStage("landing");
          }}
        />
      )}

      {stage === "signup" && (
        <SignupPage
          initialEmail={signupSeed?.email ?? ""}
          initialChallengeId={signupSeed?.challengeId ?? ""}
          onAuthenticated={handleAuthenticated}
          onSignIn={() => setStage("login")}
          onBack={() => {
            setPublicRoute("home");
            writePublicHash("home", true);
            setStage("landing");
          }}
        />
      )}

      {stage === "forgot" && (
        <ForgotPasswordPage
          onSignIn={() => setStage("login")}
          onBack={() => setStage("login")}
        />
      )}

      {stage === "reset-link" && (
        <ResetPasswordPage
          token={resetToken}
          onSignIn={() => { window.history.replaceState({}, "", "/"); setStage("login"); }}
          onSendNewLink={() => { window.history.replaceState({}, "", "/"); setStage("forgot"); }}
        />
      )}

      {stage === "invite-link" && (
        <AcceptInvitePage
          token={inviteToken}
          signedInEmail={userEmail}
          onSignIn={() => setStage("login")}
          onSignOut={() => { clearSession(); setUserEmail(""); }}
          onAccepted={(result) => {
            if (result.session) {
              writeSession(result.session, true);
              setUserEmail(result.session.email);
            }
            if (result.workspaceId) setActiveWorkspaceId(result.workspaceId);
            setInviteToken("");
            window.history.replaceState({}, "", "/");
            setEntryScreen("dashboard");
            writeAppHash("dashboard", true);
            setStage("app");
          }}
          onBack={() => {
            setInviteToken("");
            window.history.replaceState({}, "", "/");
            setStage(userEmail ? "app" : "landing");
          }}
        />
      )}

      {stage === "app" && (
        <DataProvider>
          <StudioActionsProvider>
            <PermissionsProvider signedIn={Boolean(userEmail)}>
              <ForcePasswordChange>
                <MfaSessionGate onSignOut={signOut}>
                  <AppShell initialScreen={entryScreen} userEmail={userEmail} onSignOut={signOut} />
                </MfaSessionGate>
              </ForcePasswordChange>
            </PermissionsProvider>
          </StudioActionsProvider>
        </DataProvider>
      )}
    </>
  );
}
