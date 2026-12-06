import { publishReportVerdict } from "./reportVerdicts";
import type { ProgressAbsence, ProgressDelivery } from "./jobProgressGate";
import { ApiUnreachableError, noteApiReachable, noteApiUnreachable } from "./connectivity";
import type { RouteCertification, RouteCertificationStatus } from "./routeCertification";
import { streamDropNotice, streamSilenceNeedsCatchUp } from "./jobStreamLiveness";
import { rowsProcessedUnknown } from "./jobRows";
import { API_BASE, ActiveDataContext, Connector, EnhancedAnalysis, JournalManifest, OpenedJournal, ParsedUpload, PipelineSchedule, SourceReadOptions, TransferJob, TransferPlan } from "./types";
import { exportDownloadError, exportUrlNeedsSession, type JobExportDownload } from "./jobExportDownload";
import { downloadBlob } from "./downloadBlob";
import { workspaceRefusalCopy } from "./firstRunWorkspace";
import { readCoercedNullRows, readJobStreams, readRejectedDetails, readRejectedRows } from "./jobEvidence";
import { coerceLastTestOk, statusFromLastTest } from "./connectorHealth";
import { JobHistory, JobHistoryQuery, jobHistoryFromResponse } from "./jobHistory";
import { apiBearerToken, apiUnauthorizedEndsSession, clearSession, getSessionActor, readSession } from "./session";
import { planWriteResponse, type PlanView } from "./planConcurrency";
import { getActiveWorkspaceId } from "./workspace";
import { permissionFromRefusal, refusalSentence } from "./permissionCopy";
import {
  CONNECTOR_LANE_BUSY,
  connectorLaneBusyCopy,
  readErrorEnvelope,
  retryAfterSeconds,
  type ErrorCopy,
} from "./errorCopy";
import { readOptionsPayload } from "./readOptions";
import { appendSourceFilterJson, type ScheduleRowFilter } from "./scheduleRowFilter";
import { neutralizeFormulaCell } from "./csvSafety";
import type { RecipeBindingWire } from "./recipeBindingWire";
import type { RuleCompileReport } from "./businessRules";
import type {
  ShapeCatalog,
  ShapePreviewResponse,
  ShapeProfileResponse,
  ShapeRecipeWire,
  ShapeStepWire,
} from "./shape";
import { slimPreflightForExplain } from "./slimPreflightForExplain";
import type { ParityReport, ParitySummary } from "./parity";

export { refusalSentence };

const DEFAULT_REQUEST_TIMEOUT_MS = 15000;
const LONG_REQUEST_TIMEOUT_MS = 180000;

/** Unauthenticated liveness probe — used so a 401 on connectors is not "API offline". */
let _healthFailStreak = 0;
const HEALTH_OFFLINE_THRESHOLD = 5;
let _lastApiOkAt = 0;

export function noteApiSuccess(): void {
  _healthFailStreak = 0;
  _lastApiOkAt = Date.now();
}

export async function probeApiHealth(): Promise<boolean> {
  const origin = API_BASE.replace(/\/api\/v1\/?$/i, "") || "";
  // Prefer nginx → API /health (no auth). Never lead with /api/v1/health — it was
  // auth-gated and returned 401, which burned the fail streak during demos.
  const candidates = [
    origin ? `${origin}/health-api` : "/health-api",
    origin ? `${origin}/api/v1/health` : "/api/v1/health",
    `${API_BASE.replace(/\/$/, "")}/health`,
    origin && /^https?:\/\//i.test(origin) ? `${origin}/health` : "",
  ].filter((v, i, a) => v && a.indexOf(v) === i);

  for (const url of candidates) {
    try {
      const controller = new AbortController();
      const timer = window.setTimeout(() => controller.abort(), 4000);
      try {
        const res = await fetch(url, { method: "GET", cache: "no-store", signal: controller.signal });
        // 401 on a misconfigured health path is not an outage — try next URL.
        if (res.ok) {
          noteApiSuccess();
          return true;
        }
      } finally {
        window.clearTimeout(timer);
      }
    } catch {
      // try next candidate
    }
  }
  // If any API call succeeded recently, the control plane is busy (introspect/map),
  // not down — do not increment the offline streak.
  if (Date.now() - _lastApiOkAt < 60_000) {
    return true;
  }
  _healthFailStreak += 1;
  return false;
}

/** True only after repeated health failures — avoids flicker when one request times out. */
export function shouldMarkApiOffline(healthOk: boolean): boolean {
  if (healthOk) {
    _healthFailStreak = 0;
    return false;
  }
  if (Date.now() - _lastApiOkAt < 60_000) {
    return false;
  }
  return _healthFailStreak >= HEALTH_OFFLINE_THRESHOLD;
}

type TimedRequestInit = RequestInit & { timeoutMs?: number };

/** Fired when the API rejects a request with 401 — AppShell should return to login. */
export const AUTH_REQUIRED_EVENT = "df2:auth-required";

let _authNotifyAt = 0;

function notifyAuthRequired(requestUrl: string) {
  if (/\/auth\/(login|bootstrap|sso)/i.test(requestUrl)) return;
  // Debounce so a burst of 401s (connectors + catalog + jobs) only redirects once.
  const now = Date.now();
  if (now - _authNotifyAt < 1500) return;
  _authNotifyAt = now;
  clearSession();
  if (typeof window !== "undefined") {
    window.dispatchEvent(new CustomEvent(AUTH_REQUIRED_EVENT, { detail: { url: requestUrl } }));
  }
}

/**
 * A refusal that keeps the status that caused it.
 *
 * A 403 is not a transport failure and must not be rendered as one, nor —
 * as this client used to — replaced with plausible-looking defaults. Callers
 * check {@link ApiError.forbidden} to say "you do not have permission" and name
 * the permission the API asked for.
 */
export class ApiError extends Error {
  readonly status: number;
  readonly requiredPermission: string;
  readonly effectiveRole: string;
  /** Machine code + pending-challenge handle from the {error:{code}} envelope,
   * when the route emits one (e.g. 403 email_unverified carries challenge_id). */
  readonly code: string;
  readonly challengeId: string;

  constructor(message: string, status: number, requiredPermission = "", effectiveRole = "", code = "", challengeId = "") {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.requiredPermission = requiredPermission;
    this.effectiveRole = effectiveRole;
    this.code = code;
    this.challengeId = challengeId;
  }

  get forbidden(): boolean {
    return this.status === 403;
  }
}

export function isForbidden(err: unknown): boolean {
  return err instanceof ApiError && err.forbidden;
}

/** The API's own reason for a non-OK response, plus the 403 metadata it carries. */
async function readApiRefusal(
  res: Response,
  fallback: string,
  operation = "",
): Promise<{ detail: string; permission: string; role: string; code: string }> {
  let detail = fallback;
  let permission = "";
  let role = "";
  let code = "";
  let body: unknown = null;
  try {
    const data = await res.clone().json();
    body = data;
    permission = typeof data?.required_permission === "string" ? data.required_permission : "";
    role = typeof data?.effective_role === "string" ? data.effective_role : "";
    // The taxonomy envelope (services/error_taxonomy.py): pages decide on the code.
    code = readErrorEnvelope(data)?.code ?? "";
    const raw = data?.detail ?? data?.error ?? data?.message;
    if (typeof raw === "string" && raw.trim()) detail = raw;
    else if (Array.isArray(raw) && raw.length) {
      // FastAPI field-level 422: name each refused field (D341).
      const parts = raw
        .map((e) => {
          const loc = Array.isArray(e?.loc) ? e.loc.filter((p: unknown) => p !== "body").join(".") : "";
          const msg = typeof e?.msg === "string" ? e.msg.replace(/^Value error, /, "") : "";
          return msg ? (loc ? `${loc}: ${msg}` : msg) : "";
        })
        .filter(Boolean);
      if (parts.length) detail = parts.join("; ");
    } else if (raw && typeof raw === "object") {
      if (typeof raw.error === "string") detail = raw.error;
      else if (typeof raw.message === "string") detail = raw.message;
    }
  } catch {
    /* keep the fallback */
  }
  // UX-1: the header-level workspace refusals name an HTTP header, not a next step.
  const workspaceCopy = workspaceRefusalCopy(detail);
  if (workspaceCopy) detail = workspaceCopy;
  if (code === CONNECTOR_LANE_BUSY) {
    // D321: nothing was started; say so and give the wait the server asked for.
    detail = connectorLaneBusyCopy(
      detail === fallback ? "" : detail,
      retryAfterSeconds(res.headers?.get?.("Retry-After"), body),
    );
  }
  if (res.status === 502 || res.status === 504) {
    if (detail === fallback || /<html/i.test(detail)) {
      // ERR-36: name the operation the caller was running, not always Validate.
      detail = gatewayTimeoutCopy(res.status, operation || operationName(fallback));
    }
  }
  if (res.status === 403) {
    // A denial the gate phrased for itself is rewritten for the person reading
    // it — but only when a permission is actually identified. Not every 403 is a
    // role problem: rewriting an unnamed one invented "ask a workspace admin for
    // the editor role" for a mistyped current password, hiding the real reason.
    const named = permissionFromRefusal(detail, permission);
    if (named) {
      detail = refusalSentence(named, role);
      permission = named;
    }
  }
  return { detail, permission, role, code };
}

/** The operation a caller's fallback names ("Query failed" → "Query"). */
export function operationName(fallback: string): string {
  return String(fallback || "")
    .replace(/^(could not|couldn['’]t|failed to)\s+/i, "")
    .replace(/\s+(failed|could not.*|unavailable|error)\.?$/i, "")
    .trim();
}

/** The 502/504 copy when no API reason came back (the gateway answered). */
export function gatewayTimeoutCopy(status: number, operation: string): string {
  const op = String(operation || "").trim();
  if (/^(validate|preflight)/i.test(op)) {
    return (
      `Control plane timed out (HTTP ${status}) while Validate was running. `
      + `Re-run Validate. Run stays locked.`
    );
  }
  return (
    `Datawrap's server didn't answer in time (HTTP ${status})${op ? ` — ${op}` : ""}. `
    + "Try again. If it repeats, contact support."
  );
}

/** Build the typed refusal for a non-OK response, preserving the API's reason. */
export async function apiErrorFrom(res: Response, fallback: string, operation = ""): Promise<ApiError> {
  const { detail, permission, role, code } = await readApiRefusal(res, fallback, operation);
  return new ApiError(detail, res.status, permission, role, code);
}

export async function parseApiError(res: Response, fallback: string, operation = ""): Promise<string> {
  return (await readApiRefusal(res, fallback, operation)).detail;
}

/**
 * Browsers open at most 6 HTTP/1.1 connections per host. When the API is slow,
 * the shell's own calls filled all 6 and a lazy screen's module requests sat in
 * the browser queue until those calls timed out ("Loading Settings…" for ~15 s).
 * Capping in-flight API requests below that keeps sockets free for chunk loads.
 */
export const API_MAX_IN_FLIGHT = 4;
let apiInFlight = 0;
const apiSlotWaiters: Array<() => void> = [];

function releaseApiSlot(): void {
  const next = apiSlotWaiters.shift();
  if (next) next();
  else apiInFlight = Math.max(apiInFlight - 1, 0);
}

/** FIFO slot under the cap; a waiter whose signal aborts leaves the queue. */
function acquireApiSlot(signal: AbortSignal): Promise<() => void> {
  let released = false;
  const release = () => {
    if (released) return;
    released = true;
    releaseApiSlot();
  };
  if (apiInFlight < API_MAX_IN_FLIGHT && apiSlotWaiters.length === 0) {
    apiInFlight += 1;
    return Promise.resolve(release);
  }
  return new Promise((resolve, reject) => {
    const grant = () => {
      signal.removeEventListener("abort", onAbort);
      resolve(release);
    };
    const onAbort = () => {
      const index = apiSlotWaiters.indexOf(grant);
      if (index >= 0) apiSlotWaiters.splice(index, 1);
      reject(new DOMException("Aborted", "AbortError"));
    };
    if (signal.aborted) {
      onAbort();
      return;
    }
    apiSlotWaiters.push(grant);
    signal.addEventListener("abort", onAbort, { once: true });
  });
}

/** Authenticated fetch (Bearer + X-Workspace-Id + CSRF); shared by the lib/*Api modules. */
export async function apiFetch(input: RequestInfo | URL, init: TimedRequestInit = {}): Promise<Response> {
  const { timeoutMs = DEFAULT_REQUEST_TIMEOUT_MS, signal, ...requestInit } = init;
  const headers = new Headers(requestInit.headers);
  const session = readSession();
  const token = apiBearerToken(session);
  if (token && !headers.has("Authorization")) {
    headers.set("Authorization", `Bearer ${token}`);
  }
  // Name the workspace being viewed, so the API gates on the role held *there*
  // rather than on the platform label alone.
  const workspaceId = getActiveWorkspaceId();
  if (workspaceId && !headers.has("X-Workspace-Id")) {
    headers.set("X-Workspace-Id", workspaceId);
  }
  // Cookie session (P3): mutating requests echo the readable dw_csrf cookie so
  // the middleware's double-submit check can bind the call to this browser.
  const method = (requestInit.method ?? "GET").toUpperCase();
  if (
    method !== "GET" && method !== "HEAD" && !headers.has("x-csrf-token")
    && typeof document !== "undefined"
  ) {
    const csrf = (document.cookie.match(/(?:^|;\s*)dw_csrf=([^;]+)/) ?? [])[1];
    if (csrf) headers.set("x-csrf-token", decodeURIComponent(csrf));
  }
  // A JSON body the caller forgot to label is still a JSON body. Without this
  // the request reaches FastAPI as an unparsed string and every field of the
  // model comes back as missing — a 422 that reads like the payload was wrong.
  // FormData and Blob bodies are left alone so the browser sets their boundary.
  if (typeof requestInit.body === "string" && !headers.has("Content-Type")) {
    headers.set("Content-Type", "application/json");
  }
  const mergedInit = { ...requestInit, headers };
  if (timeoutMs <= 0) return fetch(input, { ...mergedInit, signal });

  const controller = new AbortController();
  const timeout = window.setTimeout(() => controller.abort(), timeoutMs);
  if (signal?.aborted) {
    controller.abort();
  } else {
    signal?.addEventListener("abort", () => controller.abort(), { once: true });
  }

  let releaseSlot: (() => void) | null = null;
  try {
    releaseSlot = await acquireApiSlot(controller.signal);
    const res = await fetch(input, { ...mergedInit, signal: controller.signal });
    // UX-17: any answer, even a refusal, proves the server is reachable.
    noteApiReachable();
    if (res.status === 401 && apiUnauthorizedEndsSession(session)) {
      notifyAuthRequired(typeof input === "string" ? input : String(input));
    } else if (res.ok) {
      noteApiSuccess();
    }
    return res;
  } catch (error) {
    if (controller.signal.aborted) throw new Error("Request timed out");
    if (error instanceof TypeError) {
      // No answer at all (refused, DNS, offline): say so in words, never
      // the browser's "Failed to fetch", and let the shell show the banner.
      noteApiUnreachable();
      throw new ApiUnreachableError();
    }
    throw error;
  } finally {
    window.clearTimeout(timeout);
    releaseSlot?.();
  }
}

async function requestJson<T>(
  urls: string[],
  fallbackMessage: string,
  options?: { timeoutMs?: number },
): Promise<T> {
  let lastError: unknown;
  for (const url of urls) {
    try {
      const res = await apiFetch(url, { timeoutMs: options?.timeoutMs });
      if (!res.ok) throw new Error(`Request failed with ${res.status}`);
      return (await res.json()) as T;
    } catch (error) {
      lastError = error;
    }
  }
  throw lastError instanceof Error ? lastError : new Error(fallbackMessage);
}

/** Build column→sample values map for AI analysis */
export function buildColumnSamples(
  columns: string[],
  rows: Record<string, unknown>[] | undefined,
  limit = 50
): Record<string, string[]> {
  const samples: Record<string, string[]> = {};
  if (!rows?.length) {
    for (const col of columns) samples[col] = [];
    return samples;
  }
  for (const col of columns) {
    samples[col] = rows
      .slice(0, limit)
      .map((r) => (r[col] != null ? String(r[col]) : ""))
      .filter(Boolean);
  }
  return samples;
}

export async function analyzeSchemaEnhanced(
  columns: Record<string, string[]>,
  options?: { timeoutMs?: number },
): Promise<EnhancedAnalysis> {
  const res = await apiFetch(`${API_BASE}/ai/analyze/enhanced`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ columns }),
    timeoutMs: options?.timeoutMs ?? LONG_REQUEST_TIMEOUT_MS,
  });
  if (!res.ok) throw new Error(await parseApiError(res, "AI analysis failed"));
  return res.json();
}

export interface VectorFieldRouting {
  column: string;
  action: "embed" | "metadata" | "exclude_pii" | "skip";
  confidence: number;
  reason: string;
  semantic_role?: string;
  is_pii?: boolean;
}

export interface VectorRoutingPlan {
  fields: VectorFieldRouting[];
  content_column: string | null;
  embedding_column: string | null;
  metadata_columns: string[];
  exclude_pii_columns: string[];
  skip_columns: string[];
  summary?: {
    embed?: string | null;
    metadata_count?: number;
    exclude_pii_count?: number;
    skip_count?: number;
  };
}

/** Recommend embed / metadata / exclude_pii / skip for vector destinations. */
export async function fetchVectorRouting(payload: {
  columns: string[];
  samples?: Record<string, string[]>;
  schema_types?: Record<string, string>;
  analysis_columns?: Array<{ column_name: string; is_pii?: boolean; semantic_type?: string }>;
}): Promise<VectorRoutingPlan> {
  const res = await apiFetch(`${API_BASE}/ai/vector-routing`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    timeoutMs: LONG_REQUEST_TIMEOUT_MS,
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Vector routing failed"));
  return res.json();
}

export interface EmbeddingCacheStats {
  path: string;
  entries: number;
  models: number;
  approx_bytes: number;
  session_hits: number;
  session_misses: number;
  session_writes: number;
  durable_default: boolean;
  hit_rate?: number | null;
}

/** Durable SQLite embedding cache status. */
export async function fetchEmbeddingCacheStats(): Promise<EmbeddingCacheStats> {
  const res = await apiFetch(`${API_BASE}/ai/embedding-cache`);
  if (!res.ok) throw new Error(await parseApiError(res, "Embedding cache status failed"));
  return res.json();
}

/** Clear durable embedding cache (and process L1 by default). */
export async function clearEmbeddingCache(options?: {
  model?: string;
  clearMemory?: boolean;
}): Promise<{ deleted: number; model: string; memory_cleared: number }> {
  const params = new URLSearchParams();
  if (options?.model) params.set("model", options.model);
  if (options?.clearMemory === false) params.set("clear_memory", "false");
  const qs = params.toString();
  const res = await apiFetch(`${API_BASE}/ai/embedding-cache${qs ? `?${qs}` : ""}`, {
    method: "DELETE",
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Clear embedding cache failed"));
  return res.json();
}

export async function runPreflight(payload: {
  columns: string[];
  column_types: Record<string, string>;
  row_count: number;
  mappings: {
    source: string;
    target: string;
    confidence: number;
    reason?: string;
    transform?: string;
    target_type?: string;
    source_type?: string;
    requires_review?: boolean;
    score_gap?: number;
    user_override?: boolean;
    review_kind?: string;
    false_friend_confirmed?: boolean;
    create_new?: boolean;
    assignment_strategy?: string;
    semantic_role?: string;
    /** Map Accept risk — must reach G3/G4/G9 (do not strip on /preflight/run). */
    fidelity?: string;
    type_narrowing?: boolean;
    risk_acknowledged?: boolean;
    intentional_omit?: boolean;
    /** Field Reduction Ledger (G16) evidence for an omitted column. */
    omit_reason?: string;
    omit_reason_text?: string;
    archive_reference?: string;
    retention_until?: string;
    omit_approved_by?: string;
    /** G20 operator-declared source→target code map. */
    code_crosswalk?: Record<string, string>;
    code_crosswalk_system?: string;
    risk_contract?: Record<string, unknown>;
    /** Oracle '' gate: server-signed contract / server-issued Check now (verified by the API). */
    empty_as_null_contract?: Record<string, unknown>;
    empty_check_now?: Record<string, unknown>;
    /** G21 — independent SUM of this monetary column after write. */
    control_total?: boolean;
    struct_policy?: string;
    struct_derived?: boolean;
    struct_parent?: string;
    structural_class?: string;
    child_table_spec?: {
      child_table: string;
      parent_key_columns: string[];
      ordinal_column?: string;
      columns: Array<{ name: string; type: string }>;
      keep_parent_json?: boolean;
    };
  }[];
  connector_id?: string;
  source_connector_id?: string;
  /** Ad-hoc / inline source endpoint when no saved connector — uniqueness + orphan probes. */
  source_config?: Record<string, unknown>;
  source_table?: string;
  source_collection?: string;
  dest_type?: string;
  dest_host?: string;
  dest_port?: number;
  dest_database?: string;
  dest_username?: string;
  dest_password?: string;
  dest_connection_string?: string;
  dest_schema?: string;
  dest_warehouse?: string;
  dest_auth_source?: string;
  dest_auth_mode?: string;
  dest_auth_role?: string;
  dest_kind?: string;
  dest_table?: string;
  dest_collection?: string;
  destination_column_types?: Record<string, string>;
  sample_rows?: Record<string, unknown>[];
  estimated_bytes?: number;
  sync_mode?: string;
  /** CDC delivery — default at_least_once; exactly_once is opt-in. */
  delivery_guarantee?: "at_least_once" | "exactly_once";
  schema_policy?: string;
  validation_mode?: string;
  backfill_new_fields?: boolean;
  stream_contracts?: Record<string, unknown>[];
  date_locale?: string;
  number_locale?: string;
  /** Operator attested governance policy allows moving detected PII. */
  compliance_acknowledged?: boolean;
  /** Operator acknowledged schema drift under manual_review for this run. */
  schema_drift_acknowledged?: boolean;
  /** Operator acknowledged destination FK mapping risk (schema coverage only). */
  fk_risk_acknowledged?: boolean;
  /** Operator approved the destination DDL Validate disclosed (e.g. a unique index). */
  ddl_changes_acknowledged?: boolean;
  /** Module 11 — opt-in full-table population orphan scan (only path to RI proven). */
  run_population_orphan_scan?: boolean;
  /** Who acknowledged (email / display name). */
  acknowledgment_actor?: string;
  /** Why the exception was accepted. */
  acknowledgment_reason?: string;
  /** Pre-ingestion staging (SQL destinations only). */
  write_via_staging?: boolean;
  /** Execute-applied priority sort + optional row cap. Named on G17. */
  priority_column?: string;
  priority_direction?: "asc" | "desc";
  row_limit?: number;
  /** Connector-specific dest settings (Redshift staging_bucket / iam_role). */
  dest_extra?: Record<string, unknown>;
  source_kind?: string;
  source_type?: string;
  /** Persisted /connectors/upload id — Validate scans the stored file, not the preview. */
  source_file_id?: string;
  /**
   * Approved pre-load transform recipe. Execute shapes rows on the read, so the
   * gates have to judge the transformed rows or they refuse values the write
   * never carries.
   */
  shape_recipe?: ShapeRecipeWire;
} & RecipeBindingWire): Promise<import("./types").PreflightResult> {
  const res = await apiFetch(`${API_BASE}/preflight/run`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    timeoutMs: LONG_REQUEST_TIMEOUT_MS,
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Preflight failed", "Validate"));
  return res.json();
}

/**
 * Take an Oracle '' gate action the server must sign: "Create NULL-able"
 * (oracle_empty_as_null) or "Check now" (oracle_empty_check_now). Returns the
 * signed contract / issued request per mapping pair; Studio keeps it on the
 * mapping and sends it with the next /preflight/run (lib/oracleEmptyActions).
 */
export async function signOracleEmptyAction(
  body: import("./oracleEmptyActions").OracleEmptySignBody,
): Promise<import("./oracleEmptyActions").OracleEmptySignResponse> {
  const res = await apiFetch(`${API_BASE}/preflight/oracle-empty/sign`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not record the action", "Validate"));
  return res.json();
}

/**
 * AI-assisted "explain & suggest fix" for a preflight result. Works
 * deterministically offline; the backend reuses an LLM only to add a friendlier
 * narrative when a provider is configured (see `assistant_provider`).
 */
export async function explainPreflight(payload: {
  preflight: import("./types").PreflightResult;
  dest_type?: string;
  validation_mode?: string;
  use_llm?: boolean;
}): Promise<import("./types").ValidationExplanation> {
  const slimed = slimPreflightForExplain(payload.preflight);
  const res = await apiFetch(`${API_BASE}/preflight/explain`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      use_llm: true,
      dest_type: payload.dest_type,
      validation_mode: payload.validation_mode,
      run_id: slimed.run_id,
      preflight: slimed,
    }),
    timeoutMs: LONG_REQUEST_TIMEOUT_MS,
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Explain failed"));
  return res.json();
}

export type CellPreviewResult = {
  quarantine_count: number;
  coerce_count: number;
  ok_count: number;
  sample_rows_scanned: number;
  cells: Array<{
    row: number;
    source: string;
    target: string;
    raw: string;
    coerced?: string;
    status: "quarantine" | "coerced" | string;
    message?: string;
    transform?: string;
  }>;
  transform_image?: {
    recipe_hash?: string;
    sample_rows_in?: number;
    sample_rows_out?: number;
    sample_rows_removed?: number;
    retyped_columns?: Record<string, string>;
  };
};

/** Cell-level will-quarantine / will-coerce preview before run. */
export async function previewQuarantineCells(payload: {
  headers: string[];
  sample_rows: string[][];
  mappings: Array<{ source: string; target: string; transform?: string | null; target_type?: string | null }>;
  column_types?: Record<string, string>;
  sample_size?: number;
  /**
   * The approved pre-load recipe. Execute transforms on the read, so a cell
   * preview scanned on raw values reports findings the writer never sees.
   */
  shape_recipe?: ShapeRecipeWire | null;
  date_locale?: string;
  number_locale?: string;
  /** Typed sources read their own numbers canonically — same owner as Validate/Execute. */
  source_kind?: string;
  source_type?: string;
  /** The saved source a document recipe's drop lineage is read from (D443). */
  source_connector_id?: string;
  source_table?: string;
  /** Destination engine: VARCHAR(n) overflow is counted the way its writer counts. */
  dest_db?: string;
}): Promise<CellPreviewResult> {
  const res = await apiFetch(`${API_BASE}/preflight/preview-cells`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Cell preview failed"));
  return res.json();
}

/**
 * Shape (pre-write shaping) design-time calls.
 *
 * All four are pure design aids: they take the sampled rows the studio already
 * holds and never touch a source or a destination, so the editor stays
 * responsive and the answers are reproducible — the property Validate≡Execute
 * later depends on.
 */
export async function fetchShapeCatalog(): Promise<ShapeCatalog> {
  const res = await apiFetch(`${API_BASE}/shape/catalog`);
  if (!res.ok) throw await apiErrorFrom(res, "Shape catalog unavailable");
  return res.json();
}

export async function checkShapeExpression(payload: {
  expression: string;
  source_columns?: string[];
}): Promise<{ valid: boolean; columns?: string[]; error?: string }> {
  const res = await apiFetch(`${API_BASE}/shape/expression`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
  if (!res.ok) throw await apiErrorFrom(res, "Expression check failed");
  return res.json();
}

export async function profileShapeSource(payload: {
  sample_rows: Record<string, unknown>[];
  source_columns?: string[];
  target_schema?: Record<string, string>;
}): Promise<ShapeProfileResponse> {
  const res = await apiFetch(`${API_BASE}/shape/profile`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    timeoutMs: LONG_REQUEST_TIMEOUT_MS,
  });
  if (!res.ok) throw await apiErrorFrom(res, "Profile failed");
  return res.json();
}

export async function fetchShapeDraft(routeKey: string): Promise<{
  draft: { steps?: ShapeStepWire[]; recipe_hash?: string; canvas_layout?: Record<string, unknown> } | null;
}> {
  const res = await apiFetch(`${API_BASE}/shape/drafts?route_key=${encodeURIComponent(routeKey)}`);
  if (!res.ok) throw await apiErrorFrom(res, "Could not load the transform draft");
  return res.json();
}

export async function saveShapeDraft(body: {
  route_key: string;
  recipe: ShapeRecipeWire;
  source_columns?: string[];
  canvas_layout?: Record<string, unknown>;
}): Promise<void> {
  const res = await apiFetch(`${API_BASE}/shape/drafts`, {
    method: "PUT",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw await apiErrorFrom(res, "Could not save the transform draft");
}

export async function deleteShapeDraft(routeKey: string): Promise<void> {
  const res = await apiFetch(`${API_BASE}/shape/drafts?route_key=${encodeURIComponent(routeKey)}`, {
    method: "DELETE",
  });
  if (!res.ok) throw await apiErrorFrom(res, "Could not delete the transform draft");
}

// ── Transform Library — named, versioned, reusable recipes ──────────────────

export interface TransformLibraryRecipe {
  id: string;
  name: string;
  description: string;
  version: number;
  status: "draft" | "active";
  enabled: boolean;
  issues: string[];
  parameters: Record<string, { default?: unknown; description?: string }>;
  input_columns: string[];
  output_columns: string[];
  steps: {
    column: string;
    op: string;
    on_error: string;
    enabled: boolean;
    options?: Record<string, unknown>;
    output_column?: string;
  }[];
  updated_at: string;
}

export interface TransformRecipeCompileResult {
  recipe_id: string;
  recipe_name: string;
  bound_version: number;
  shape_recipe: ShapeRecipeWire;
  recipe_hash: string;
  parameters: TransformLibraryRecipe["parameters"];
  input_columns: string[];
  output_columns: string[];
}

export async function listTransformLibrary(): Promise<TransformLibraryRecipe[]> {
  const res = await apiFetch(`${API_BASE}/transform-library/`);
  if (!res.ok) throw await apiErrorFrom(res, "Transform library unavailable");
  return res.json();
}

export async function compileTransformRecipe(
  recipeId: string,
  body: { params?: Record<string, unknown>; source_columns?: string[] },
  version?: number,
): Promise<TransformRecipeCompileResult> {
  const qs = version != null ? `?version=${version}` : "";
  const res = await apiFetch(
    `${API_BASE}/transform-library/${encodeURIComponent(recipeId)}/compile${qs}`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    },
  );
  if (!res.ok) throw await apiErrorFrom(res, "Recipe could not be prepared");
  return res.json();
}

export interface TransformOpDetail {
  op: string;
  summary?: string;
  family?: string;
  active?: boolean;
  expands?: boolean;
  needs_column?: boolean;
  produces_column?: boolean;
  buffered?: boolean;
  expression_option?: string | null;
  options?: string[];
  required?: string[];
}

export interface TransformLibraryOps {
  ops: string[];
  ops_detail: TransformOpDetail[];
  engine_aliases: string[];
  on_error_modes: string[];
  functions?: { name: string; min_args: number; max_args: number | null; summary?: string }[];
}

export interface TransformRecipeStepWire {
  column: string;
  op: string;
  on_error: "fail" | "keep_original";
  enabled: boolean;
  options?: Record<string, unknown>;
  output_column?: string;
}

export async function fetchTransformLibraryOps(): Promise<TransformLibraryOps> {
  const res = await apiFetch(`${API_BASE}/transform-library/ops`);
  if (!res.ok) throw await apiErrorFrom(res, "Transform ops unavailable");
  return res.json();
}

export interface TransformTemplate {
  key: string;
  name: string;
  description: string;
}

export async function listTransformTemplates(): Promise<TransformTemplate[]> {
  const res = await apiFetch(`${API_BASE}/transform-library/templates`);
  if (!res.ok) throw await apiErrorFrom(res, "Transform templates unavailable");
  return res.json();
}

export async function cloneTransformTemplate(key: string): Promise<TransformLibraryRecipe> {
  const res = await apiFetch(
    `${API_BASE}/transform-library/templates/${encodeURIComponent(key)}/clone`,
    { method: "POST" },
  );
  if (!res.ok) throw await apiErrorFrom(res, "Template could not be added");
  return res.json();
}

export async function getTransformRecipe(id: string): Promise<TransformLibraryRecipe> {
  const res = await apiFetch(`${API_BASE}/transform-library/${encodeURIComponent(id)}`);
  if (!res.ok) throw await apiErrorFrom(res, "Recipe not found");
  return res.json();
}

export interface TransformRecipeDraft {
  name?: string;
  description?: string;
  enabled?: boolean;
  steps?: TransformRecipeStepWire[];
  parameters?: Record<string, { default?: unknown; description?: string }>;
  input_columns?: string[];
  output_columns?: string[];
  expected_version?: number;
}

export async function createTransformRecipe(body: TransformRecipeDraft): Promise<TransformLibraryRecipe> {
  const res = await apiFetch(`${API_BASE}/transform-library/`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw await apiErrorFrom(res, "Recipe could not be saved");
  return res.json();
}

export async function updateTransformRecipe(id: string, body: TransformRecipeDraft): Promise<TransformLibraryRecipe> {
  const res = await apiFetch(`${API_BASE}/transform-library/${encodeURIComponent(id)}`, {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw await apiErrorFrom(res, "Recipe could not be saved");
  return res.json();
}

export async function deleteTransformRecipe(id: string): Promise<void> {
  const res = await apiFetch(`${API_BASE}/transform-library/${encodeURIComponent(id)}`, {
    method: "DELETE",
  });
  if (!res.ok) throw await apiErrorFrom(res, "Recipe could not be deleted");
}

export interface TransformPreviewResult {
  compiled: boolean;
  rows_removed?: number;
  rows: Record<string, unknown>[];
  steps?: { step: string; after?: Record<string, unknown> }[];
  error?: string;
}

export async function previewTransformRecipe(
  id: string,
  body: { rows: Record<string, unknown>[]; steps?: TransformRecipeStepWire[]; params?: Record<string, unknown>; per_step?: boolean },
): Promise<TransformPreviewResult> {
  const res = await apiFetch(`${API_BASE}/transform-library/${encodeURIComponent(id)}/preview`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw await apiErrorFrom(res, "Preview failed");
  return res.json();
}

export async function transformRecipeWhereUsed(id: string): Promise<{
  recipe_id: string;
  used_by: { schedule_id: string; schedule_name: string; bound_version: number; version_mode: string; latest_version: number }[];
}> {
  const res = await apiFetch(`${API_BASE}/transform-library/${encodeURIComponent(id)}/where-used`);
  if (!res.ok) throw await apiErrorFrom(res, "Where-used unavailable");
  return res.json();
}

export async function syncScheduleNow(
  id: string,
  mode: "delta" | "full" = "delta",
): Promise<{ job_id?: string }> {
  const res = await apiFetch(`${API_BASE}/schedules/${encodeURIComponent(id)}/sync`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ mode }),
  });
  if (!res.ok) throw await apiErrorFrom(res, "Sync now is not available on this API yet");
  return res.json();
}

export async function previewShapeRecipe(payload: {
  recipe: ShapeRecipeWire;
  sample_rows: Record<string, unknown>[];
  source_columns?: string[];
  /** Declared source carriers — untouched columns keep them, touched ones are re-read. */
  column_types?: Record<string, string>;
  target_schema?: Record<string, string>;
  include_profile?: boolean;
  /** Sample's table when several streams share one recipe. */
  focus_table?: string;
  source_tables?: string[];
  source_catalog?: Record<string, string[]>;
  /** Source format (postgresql, csv…): a database's '' is a value, a file's is NULL — same rule as Execute. */
  source_type?: string;
}): Promise<ShapePreviewResponse> {
  const res = await apiFetch(`${API_BASE}/shape/preview`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    timeoutMs: LONG_REQUEST_TIMEOUT_MS,
  });
  if (!res.ok) throw await apiErrorFrom(res, "Shape preview failed");
  return res.json();
}

export async function importBusinessRules(payload: {
  file: File;
  sourceColumns?: string[];
  destColumns?: string[];
  sourceTable?: string;
  destTable?: string;
  sourceTables?: string[];
  sourceCatalog?: Record<string, string[]>;
  destTables?: string[];
  destCatalog?: Record<string, string[]>;
  sourceTypes?: Record<string, string>;
  destTypes?: Record<string, string>;
  syncMode?: string;
}): Promise<RuleCompileReport> {
  const form = new FormData();
  form.append("file", payload.file);
  form.append("source_columns", JSON.stringify(payload.sourceColumns ?? []));
  form.append("dest_columns", JSON.stringify(payload.destColumns ?? []));
  form.append("source_table", payload.sourceTable ?? "");
  form.append("dest_table", payload.destTable ?? "");
  form.append("source_tables", JSON.stringify(payload.sourceTables ?? []));
  form.append("source_catalog", JSON.stringify(payload.sourceCatalog ?? {}));
  form.append("dest_tables", JSON.stringify(payload.destTables ?? []));
  form.append("dest_catalog", JSON.stringify(payload.destCatalog ?? {}));
  form.append("source_types", JSON.stringify(payload.sourceTypes ?? {}));
  form.append("dest_types", JSON.stringify(payload.destTypes ?? {}));
  form.append("sync_mode", payload.syncMode ?? "");
  const res = await apiFetch(`${API_BASE}/transfer/rules/import`, {
    method: "POST",
    body: form,
    timeoutMs: LONG_REQUEST_TIMEOUT_MS,
  });
  if (!res.ok) throw await apiErrorFrom(res, "Could not read the rule file");
  return res.json();
}

export async function analyzeDbTransfer(payload: {
  sourceConnectorId: string;
  sourceFormat: string;
  sourceDatabase?: string;
  sourceTable?: string;
  sourceCollection?: string;
  sourceHost?: string;
  sourcePort?: number;
  sourceUsername?: string;
  sourcePassword?: string;
  sourceSchema?: string;
  sourceConnectionString?: string;
  destFormat: string;
  destDatabase: string;
  destTable?: string;
  destCollection?: string;
  destConnectorId?: string;
}): Promise<TransferPlan & { source_columns?: string[]; source_schema?: Record<string, string> }> {
  const isMongo = payload.sourceFormat === "mongodb";
  const isDestMongo = payload.destFormat === "mongodb";
  const body: Record<string, unknown> = {
    source: {
      kind: "database",
      format: payload.sourceFormat,
      connector_id: payload.sourceConnectorId,
      database: payload.sourceDatabase || "",
      table: isMongo ? "" : payload.sourceTable || "",
      collection: isMongo ? payload.sourceCollection || payload.sourceTable || "" : "",
      host: payload.sourceHost || "",
      port: payload.sourcePort || 0,
      username: payload.sourceUsername || "",
      password: payload.sourcePassword || "",
      schema: payload.sourceSchema || "",
      connection_string: payload.sourceConnectionString || "",
    },
    destination: {
      kind: "database",
      format: payload.destFormat,
      connector_id: payload.destConnectorId || "",
      database: payload.destDatabase,
      table: isDestMongo ? "" : payload.destTable || payload.destCollection || "",
      collection: isDestMongo ? payload.destCollection || payload.destTable || "" : "",
    },
  };
  const res = await apiFetch(`${API_BASE}/transfer/analyze`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
    timeoutMs: LONG_REQUEST_TIMEOUT_MS,
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Route analysis failed"));
  return res.json();
}

/** Build transfer plan from known schema — no file re-upload (fast for large CSVs). */
export async function analyzeTransferRoute(payload: {
  source: Record<string, unknown>;
  destination: Record<string, unknown>;
  source_columns?: string[];
  source_schema?: Record<string, string>;
}): Promise<TransferPlan> {
  const res = await apiFetch(`${API_BASE}/transfer/analyze`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    timeoutMs: LONG_REQUEST_TIMEOUT_MS,
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Route analysis failed"));
  return res.json();
}

export async function queryRAG(query: string): Promise<{ answer: string; response?: string }> {
  const res = await apiFetch(`${API_BASE}/ai/rag/query`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ query }),
  });
  if (!res.ok) throw new Error("RAG query failed");
  return res.json();
}

export interface CopilotChatMessage {
  role: "user" | "assistant";
  content: string;
}

export interface CopilotAction {
  type?: string;
  screen?: string;
  route?: string;
  label?: string;
  /** Studio remediation kind when type === "studio". */
  kind?: string;
  run_id?: string;
  risk?: "safe" | "mutate" | string;
  job_id?: string;
  schedule_id?: string;
}

export interface CopilotPendingAction {
  id: string;
  type: string;
  label?: string;
  risk?: string;
  kind?: string;
  run_id?: string;
  /** True when confirming destroys rows that already exist at the destination. */
  destructive?: boolean;
  payload?: Record<string, unknown>;
}

/** One preflight gate result as the engine reports it. */
export interface PilotGate {
  id: string;
  status: string;
  message?: string;
}

/** A column whose carrier changes on write, with the fidelity verdict. */
export interface PilotTypeConversion {
  source_column?: string;
  target_column?: string;
  from_type?: string;
  to_type?: string;
  transform?: string;
  fidelity?: string;
  confidence?: number;
}

/**
 * The transfer plan behind a `start_transfer` approval. Every field is produced
 * by the engine (live introspection, the real mapping pipeline, the real gate
 * suite) — nothing here is advisory, so the UI can present it as fact.
 */
export interface PilotTransferPlan {
  source?: {
    connector_name?: string;
    table?: string;
    type?: string;
    column_count?: number;
  };
  destination?: {
    connector_name?: string;
    table?: string;
    type?: string;
    column_count?: number;
    table_exists?: boolean;
  };
  sync_mode?: string;
  schema_policy?: string;
  validation_mode?: string;
  mapped_count?: number;
  unmapped_source_columns?: string[];
  type_conversions?: PilotTypeConversion[];
  lossy_conversions?: PilotTypeConversion[];
  mapping_proof?: { dest_mode?: string; identity_score?: number; risks?: string[] };
  quality_issues?: string[];
  coercion_issues?: string[];
  preflight?: {
    run_id?: string;
    passed?: boolean;
    readiness_score?: number;
    passed_count?: number;
    total_gates?: number;
    gates?: PilotGate[];
    blockers?: { id?: string; message?: string }[];
    warnings?: string[];
  };
  safe_to_start?: boolean;
}

/** Redacted summary the operator reads before approving a transfer. */
export interface PilotTransferPreview {
  source?: string;
  destination?: string;
  sync_mode?: string;
  mapped_columns?: number;
  unmapped_source_columns?: string[];
  lossy_conversions?: number;
  destination_table_exists?: boolean;
  preflight_run_id?: string;
  readiness_score?: number;
  validation_mode?: string;
  schema_policy?: string;
  contract_id?: string;
  require_signed_contract?: boolean;
  enforce_contract?: boolean;
  breaker_state?: string;
}

/** One retrieved citation behind a grounded answer. */
export interface CopilotSource {
  title?: string;
  doc?: string;
  section?: string;
  href?: string;
  text?: string;
  source?: string;
  url?: string;
  snippet?: string;
  type?: string;
}

export interface CopilotChatResponse {
  answer: string;
  intent: string;
  confidence: number;
  method: string;
  reasoning?: string;
  suggested_actions?: CopilotAction[];
  pending_actions?: CopilotPendingAction[];
  needs_clarification?: string;
  suggested_prompts?: string[];
  data_insight?: {
    dataset: string;
    columns: number;
    rows: number;
    pii_count: number;
    quality_score: number;
    last_result_id?: string;
  };
  tools_used?: { name: string; success: boolean; summary: string }[];
  /** RAG citations for knowledge answers. */
  sources?: CopilotSource[];
  /** True only when the answer rests on a citation or a live read, not authored prose. */
  grounded?: boolean;
}

export interface PilotToolRegistry {
  tool_count: number;
  generated_action_count: number;
  total_routable_actions: number;
  families: {
    id: string;
    label: string;
    tools: string[];
    tool_count: number;
    generated_actions: number;
  }[];
  tools: {
    name: string;
    description: string;
    parameters: Record<string, unknown>;
  }[];
}

export interface ModelCapabilities {
  active_provider: string;
  active_model: string;
  agent_mode: string;
  pilot_engine?: string;
  pilot_engine_source?: string;
  pilot_engine_reason?: string;
  configured_providers?: string[];
  fallback_order: string[];
  providers: {
    provider: string;
    label: string;
    default_model: string;
    tier: string;
    roles: string[];
    best_for: string;
    configured: boolean;
    package_installed: boolean;
    available: boolean;
    status: string;
    blocked_reason?: string;
    key_state?: "ready" | "none" | "disabled" | "undecryptable" | "unreachable";
  }[];
  settings_storage?: { path?: string; persistent: boolean; reason: string };
  guarantees: string[];
}

/** Map Pilot / API failures to an actionable message (not a generic URL blame). */
export function formatPilotReachError(error: unknown, apiBase: string = API_BASE): string {
  const raw = error instanceof Error ? error.message : String(error || "Unknown error");
  const lower = raw.toLowerCase();
  if (lower.includes("timed out") || lower.includes("abort")) {
    return "Datawrap Pilot took too long to respond. Please try again in a moment.";
  }
  if (lower.includes("401") || lower.includes("authentication required") || lower.includes("not authenticated")) {
    return "Your session expired. Sign in again, then retry.";
  }
  if (lower.includes("403") || lower.includes("forbidden")) {
    return "You don’t have permission to use Datawrap Pilot in this workspace.";
  }
  if (lower.includes("429") || lower.includes("too many pilot messages")) {
    return "You’re sending messages faster than Pilot accepts. Wait a few seconds, then try again.";
  }
  if (lower.includes("failed to fetch") || lower.includes("network") || lower.includes("load failed")) {
    return "Couldn’t reach Datawrap Pilot right now. Check that the app is online, then try again.";
  }
  if (lower.includes("503") || lower.includes("no ai") || lower.includes("provider")) {
    return "Datawrap Pilot isn’t available right now. Please try again shortly.";
  }
  return "Something went wrong with Datawrap Pilot. Please try again.";
}

export async function copilotChat(
  message: string,
  history: CopilotChatMessage[] = [],
  dataContext?: ActiveDataContext | null
): Promise<CopilotChatResponse> {
  const body: Record<string, unknown> = { message, history };
  if (dataContext) {
    body.data_context = {
      name: dataContext.name,
      filename: dataContext.filename,
      columns: dataContext.columns,
      row_count: dataContext.row_count,
      samples: dataContext.samples,
      preflight_run_id: dataContext.preflight_run_id,
      job_id: dataContext.job_id,
      validation_status: dataContext.validation_status,
      route: dataContext.route,
      blockers: dataContext.blockers,
      pilot_session_id: dataContext.pilot_session_id,
      last_result_id: dataContext.last_result_id,
      workspace_id: dataContext.workspace_id,
    };
  }
  let res: Response;
  try {
    res = await apiFetch(`${API_BASE}/copilot/chat`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
      // Agent + tool loops routinely exceed the default 15s API timeout.
      timeoutMs: LONG_REQUEST_TIMEOUT_MS,
    });
  } catch (error) {
    throw new Error(formatPilotReachError(error, API_BASE));
  }
  if (!res.ok) {
    const detail = await parseApiError(res, `Copilot chat failed (${res.status})`);
    throw new Error(formatPilotReachError(new Error(`${res.status}: ${detail}`), API_BASE));
  }
  return res.json();
}

/**
 * Confirm a staged Pilot mutation. Credentials and the full mapping stay in the
 * server-side ack ledger — the browser only ever holds the `ack_id`, and
 * replaying one returns the original outcome rather than running twice.
 */
export async function confirmCopilotAction(payload: {
  ack_id: string;
  actor?: string;
  reason?: string;
}): Promise<{
  ok: boolean;
  idempotent?: boolean;
  kind?: string;
  /** create_connector */
  connector_id?: string;
  name?: string;
  /** create_transform_recipe */
  recipe_id?: string;
  steps?: number;
  type?: string;
  /** start_transfer / run_schedule */
  job_id?: string;
  status?: string;
  source?: string;
  destination?: string;
  sync_mode?: string;
  preflight_run_id?: string;
  /** run_schedule */
  schedule_id?: string;
  /** studio_remediation */
  remediation_kind?: "open_bad_data_fix" | "quarantine_and_rerun";
  run_id?: string;
  label?: string;
  destructive?: boolean;
}> {
  const res = await apiFetch(`${API_BASE}/copilot/confirm`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
  if (!res.ok) {
    const data = await res.json().catch(() => ({} as Record<string, unknown>));
    const record = data && typeof data === "object" ? data as Record<string, unknown> : {};
    const detail = record.detail && typeof record.detail === "object"
      ? record.detail as Record<string, unknown>
      : record;
    if (res.status === 409 && (detail.error === "duplicate_transfer" || record.error === "duplicate_transfer")) {
      throw new SyncAlreadyRunningError(parseDuplicateTransfer(record));
    }
    const message = typeof record.detail === "string"
      ? record.detail
      : String(detail.error || detail.message || "Failed to confirm Pilot action");
    throw new Error(message);
  }
  return res.json();
}

export async function fetchCopilotPrompts(): Promise<string[]> {
  const res = await apiFetch(`${API_BASE}/copilot/prompts`);
  if (!res.ok) return [];
  const data = await res.json();
  return data.prompts || [];
}

export async function fetchPilotTools(): Promise<PilotToolRegistry> {
  const res = await apiFetch(`${API_BASE}/copilot/tools`);
  if (!res.ok) throw new Error("Datawrap Pilot tools failed");
  return res.json();
}

export async function fetchModelCapabilities(): Promise<ModelCapabilities> {
  const res = await apiFetch(`${API_BASE}/copilot/models`);
  if (!res.ok) throw new Error("Model capabilities failed");
  return res.json();
}

export async function fetchMcpManifest() {
  const res = await apiFetch(`${API_BASE}/mcp/manifest`);
  if (!res.ok) throw new Error("MCP manifest failed");
  return res.json();
}

export async function fetchMcpStatus() {
  const res = await apiFetch(`${API_BASE}/mcp/status`);
  if (!res.ok) throw new Error("MCP status failed");
  return res.json();
}

export async function fetchCopilotStatus() {
  const res = await apiFetch(`${API_BASE}/copilot/status`);
  if (!res.ok) throw new Error("Copilot status failed");
  return res.json();
}

export interface CatalogConnector {
  id: string;
  name: string;
  category: string;
  status: string;
  description: string;
  driver_type?: string;
  effective_status?: string;
  transfer_ready?: boolean;
  /** Can take the source side (source-only, file source, or duplex). */
  source_ready?: boolean;
  /** Can take the destination side (dest-only or duplex). */
  dest_ready?: boolean;
  connect_only?: boolean;
  capability_label?: string;
  /** Honest tier: certified | source_only | connect_only | planned */
  certification_tier?: string;
  /** "emulator" when the tier's CI proof ran against an emulator only
   * (Snowflake, BigQuery): never shown as Certified. "live" for a real engine. */
  proof_scope?: "emulator" | "live" | "";
  /** False when the Certified driver package is not loadable on this host. */
  driver_available?: boolean;
  /** Certified product, missing package here — not Planned. */
  environment_gap?: boolean;
  environment_gap_reason?: string;
  is_hosted_alias?: boolean;
  alias_of?: string | null;
  capabilities?: {
    test?: boolean;
    read?: boolean;
    write?: boolean;
    file_source?: boolean;
  };
}

export async function fetchCatalogConnectors(options: {
  q?: string;
  role?: string;
  category?: string;
  status?: string;
  limit?: number;
  transferOnly?: boolean;
} = {}) {
  const params = new URLSearchParams();
  if (options.q) params.set("q", options.q);
  if (options.role) params.set("role", options.role);
  if (options.category) params.set("category", options.category);
  if (options.status) params.set("status", options.status);
  if (options.limit) params.set("limit", String(options.limit));
  if (options.transferOnly) params.set("transfer_only", "true");
  const res = await apiFetch(`${API_BASE}/catalog/connectors?${params}`);
  if (!res.ok) throw new Error("Catalog fetch failed");
  return res.json();
}

export async function fetchCatalogStats(): Promise<{
  total: number;
  live: number;
  beta: number;
  planned: number;
  categories: number;
  transfer_live?: number;
  unique_drivers?: number;
  catalog_tiles?: number;
  transfer_live_tiles?: number;
  connect_only?: number;
  roadmap?: number;
}> {
  const res = await apiFetch(`${API_BASE}/catalog/stats`);
  if (!res.ok) throw new Error("Catalog stats fetch failed");
  return res.json();
}

export async function fetchConnectors(): Promise<Connector[]> {
  const normalize = (c: Record<string, unknown>): Connector | null => {
    const id = String(c.id ?? c._id ?? "");
    if (!id) return null;
    // Probe result is authoritative — never keep a sticky status=error after a pass.
    const lastTestOk = coerceLastTestOk(c.last_test_ok);
    return {
      id,
      name: String(c.name ?? ""),
      type: String(c.type ?? ""),
      host: String(c.host ?? ""),
      port: Number(c.port ?? 0),
      database: String(c.database ?? ""),
      status: statusFromLastTest(lastTestOk),
      role: c.role ? String(c.role) : undefined,
      username: c.username ? String(c.username) : undefined,
      password: c.password ? String(c.password) : undefined,
      schema: c.schema ? String(c.schema) : undefined,
      connection_string: c.connection_string ? String(c.connection_string) : undefined,
      warehouse: c.warehouse ? String(c.warehouse) : undefined,
      ssl: c.ssl === true,
      auth_mode: c.auth_mode ? String(c.auth_mode) : undefined,
      auth_role: c.auth_role ? String(c.auth_role) : undefined,
      api_key: c.api_key ? String(c.api_key) : undefined,
      service_account: c.service_account ? String(c.service_account) : undefined,
      created_at: String(c.created_at ?? new Date().toISOString()),
      // Preserve tri-state: true / false / undefined (never tested).
      last_test_ok: lastTestOk,
      last_tested_at: c.last_tested_at ? String(c.last_tested_at) : null,
      last_used_at: c.last_used_at ? String(c.last_used_at) : null,
      last_transfer_ok_at: c.last_transfer_ok_at ? String(c.last_transfer_ok_at) : null,
    };
  };

  // File-backed store is canonical — always prefer /connectors/saved
  const savedRes = await apiFetch(`${API_BASE}/connectors/saved`);
  if (savedRes.status === 401) {
    throw new Error("Authentication required — sign in again to load connectors");
  }
  if (savedRes.ok) {
    const data = await savedRes.json();
    return (data.connectors || [])
      .map((raw: Record<string, unknown>) => normalize(raw))
      .filter(Boolean) as Connector[];
  }

  // Legacy MongoDB list (optional fallback when saved route unavailable)
  const legacyRes = await apiFetch(`${API_BASE}/connectors/`);
  if (legacyRes.status === 401) {
    throw new Error("Authentication required — sign in again to load connectors");
  }
  if (legacyRes.ok) {
    const data = await legacyRes.json();
    return (data.connectors || [])
      .map((raw: Record<string, unknown>) => normalize(raw))
      .filter(Boolean) as Connector[];
  }
  // Neither list answered: that is a failure, not "no connectors" (D410).
  throw new Error(`Could not load connections (HTTP ${savedRes.status})`);
}

/** Recent jobs plus the whole-history counts the operator-visible totals read. */
export async function fetchJobs(query: Partial<JobHistoryQuery> = {}): Promise<JobHistory> {
  const params = new URLSearchParams();
  if (query.limit != null) params.set("limit", String(query.limit));
  if (query.offset != null) params.set("offset", String(query.offset));
  if (query.status) params.set("status", query.status);
  if (query.search?.trim()) params.set("search", query.search.trim());
  if (query.dateFrom) params.set("date_from", query.dateFrom);
  if (query.dateTo) params.set("date_to", query.dateTo);
  if (query.sourceType) params.set("source_type", query.sourceType);
  if (query.destinationType) params.set("destination_type", query.destinationType);
  if (query.syncMode) params.set("sync_mode", query.syncMode);
  if (query.verification) params.set("verification", query.verification);
  const suffix = params.size ? `?${params.toString()}` : "";
  const data = await requestJson<{
    jobs?: TransferJob[];
    total?: number;
    filtered_total?: number;
    status_counts?: Record<string, number>;
    attention_count?: number;
    degraded?: boolean;
    detail?: string;
  }>(
    [`${API_BASE}/connectors/jobs${suffix}`],
    "Failed to load jobs",
    { timeoutMs: 45_000 },
  );
  if (data?.degraded) {
    // ERR-28: an unreachable job store is an error with a reference, not an
    // empty history.
    throw new ApiError(
      String(data.detail || "Datawrap can't reach its job history right now."),
      503, "", "", readErrorEnvelope(data)?.code ?? "platform.job_store_unavailable",
    );
  }
  return jobHistoryFromResponse(data);
}

export type JobProgress = import("./types").JobProgress;

export async function fetchJob(jobId: string): Promise<JobProgress> {
  return requestJson<JobProgress>(
    [`${API_BASE}/connectors/jobs/${jobId}`],
    "Job not found"
  );
}

export async function fetchJobMappingProof(jobId: string): Promise<{
  job_id: string;
  status?: string;
  plan_id?: string;
  mapping_version?: number;
  mapping_hash?: string;
  mapping_proof: Record<string, unknown>;
  honesty?: string;
}> {
  return requestJson(
    [`${API_BASE}/transfer/${encodeURIComponent(jobId)}/mapping-proof`],
    "Mapping proof not found"
  );
}

/** HMAC-signed Gate-8 + mapping proof pack for diligence export. */
export async function fetchSignedProofPack(jobId: string): Promise<Record<string, unknown>> {
  return requestJson(
    [`${API_BASE}/transfer/${encodeURIComponent(jobId)}/proof-pack`],
    "Signed proof pack not available"
  );
}

export async function verifySignedProofPack(
  pack: Record<string, unknown>,
): Promise<{ ok: boolean; errors: string[]; content_sha256?: string }> {
  const res = await apiFetch(`${API_BASE}/transfer/proof-pack/verify`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ pack }),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Proof pack verify failed"));
  return res.json();
}

/** Client-facing Migration Certificate (Markdown) for a completed run. */
export async function fetchMigrationCertificateMarkdown(jobId: string): Promise<string> {
  const res = await apiFetch(
    `${API_BASE}/transfer/${encodeURIComponent(jobId)}/certificate?format=markdown`,
  );
  if (!res.ok) throw new Error(await parseApiError(res, "Migration certificate not available"));
  return res.text();
}

/** Audit deliverable: the same signed certificate, paginated and hash-stamped. */
export async function fetchMigrationCertificatePdf(jobId: string): Promise<Blob> {
  const res = await apiFetch(
    `${API_BASE}/transfer/${encodeURIComponent(jobId)}/certificate?format=pdf`,
  );
  if (!res.ok) throw new Error(await parseApiError(res, "Migration certificate not available"));
  return res.blob();
}

/** Signed JSON form of the certificate — the artifact /certificate/verify checks. */
export async function fetchMigrationCertificate(
  jobId: string,
): Promise<Record<string, unknown>> {
  return requestJson(
    [`${API_BASE}/transfer/${encodeURIComponent(jobId)}/certificate`],
    "Migration certificate not available",
  );
}

/** Execute signed rollback plan — DISCARD_STAGING only (never population undo). */
export async function executeJobRollback(
  jobId: string,
  body: { approved_by: string; reason: string; plan?: Record<string, unknown> },
): Promise<Record<string, unknown>> {
  const res = await apiFetch(
    `${API_BASE}/transfer/${encodeURIComponent(jobId)}/rollback/execute`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    },
  );
  if (!res.ok) throw new Error(await parseApiError(res, "Rollback execute failed"));
  return res.json();
}

export async function renameJob(jobId: string, name: string): Promise<JobProgress> {
  const urls = [`${API_BASE}/connectors/jobs/${jobId}`];
  let lastError: unknown;
  for (const url of urls) {
    try {
      const res = await apiFetch(url, {
        method: "PATCH",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ name }),
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        const detail = data?.detail;
        const message =
          typeof detail === "string"
            ? detail
            : Array.isArray(detail)
              ? detail.map((d: { msg?: string }) => d?.msg).filter(Boolean).join("; ") || "Rename failed"
              : "Rename failed";
        throw new Error(message);
      }
      return data as JobProgress;
    } catch (error) {
      lastError = error;
    }
  }
  throw lastError instanceof Error ? lastError : new Error("Rename failed");
}

/** Retry from start was refused because it would duplicate committed rows. */
export class RetryRefusedError extends Error {
  readonly rowsCommitted: number | null;
  readonly rowsCommittedKnown: boolean;

  constructor(reason: string, rowsCommitted: number | null, rowsCommittedKnown: boolean) {
    super(reason);
    this.name = "RetryRefusedError";
    this.rowsCommitted = rowsCommitted;
    this.rowsCommittedKnown = rowsCommittedKnown;
  }
}

export async function retryJob(
  jobId: string,
  options: { force?: boolean } = {},
): Promise<{ job_id: string; retry_of: string; duplicate_risk_acknowledged?: boolean }> {
  const query = options.force ? "?force=true" : "";
  const urls = [`${API_BASE}/connectors/jobs/${jobId}/retry${query}`];
  let lastError: unknown;
  for (const url of urls) {
    try {
      const res = await apiFetch(url, { method: "POST" });
      const data = await res.json();
      if (res.status === 409 && data?.detail && typeof data.detail === "object") {
        // A refusal is the server's answer, not a route miss: surface it rather
        // than falling through to the legacy URL and reporting its 404 instead.
        const detail = data.detail as {
          reason?: string;
          rows_committed?: number | null;
          rows_committed_known?: boolean;
        };
        throw new RetryRefusedError(
          detail.reason || "Retry from start would duplicate committed rows.",
          detail.rows_committed ?? null,
          detail.rows_committed_known !== false,
        );
      }
      if (!res.ok) {
        throw new ApiError(
          typeof data.detail === "string" ? data.detail : "Retry failed",
          res.status, "", "", readErrorEnvelope(data)?.code ?? "",
        );
      }
      return data as { job_id: string; retry_of: string; duplicate_risk_acknowledged?: boolean };
    } catch (error) {
      if (error instanceof RetryRefusedError) throw error;
      lastError = error;
    }
  }
  throw lastError instanceof Error ? lastError : new Error("Retry failed");
}

export async function stageJobSync(
  jobId: string,
  mode: "sync" | "full",
): Promise<{ ack_id: string; idempotent?: boolean; preview?: { confirm_reason?: string; note?: string; destructive?: boolean; sync_mode?: string; mode?: string } }> {
  const res = await apiFetch(`${API_BASE}/connectors/jobs/${jobId}/sync`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ mode }),
  });
  const data = await res.json();
  if (!res.ok) {
    const detail = data?.detail;
    const message = typeof detail === "string"
      ? detail
      : (detail?.error || "Sync could not be staged");
    throw new Error(message);
  }
  return data;
}

export async function stageScheduleSync(
  scheduleId: string,
  mode: "sync" | "full",
): Promise<{ ack_id: string; idempotent?: boolean; preview?: { confirm_reason?: string; note?: string; destructive?: boolean } }> {
  const res = await apiFetch(`${API_BASE}/schedules/${scheduleId}/sync`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ mode }),
  });
  const data = await res.json();
  if (!res.ok) {
    const detail = data?.detail;
    const message = typeof detail === "string"
      ? detail
      : (detail?.error || "Sync could not be staged");
    throw new Error(message);
  }
  return data;
}

/**
 * Resume a job. A full refresh has nothing to resume *into* — it replaces the
 * destination — so the server re-runs it from the beginning and says so with
 * `restarted`. Dropping that made the UI promise a checkpoint continuation it
 * had not performed.
 */
export async function resumeJob(jobId: string): Promise<{
  job_id: string;
  status: string;
  restarted?: boolean;
  message?: string;
}> {
  const urls = [`${API_BASE}/connectors/jobs/${jobId}/resume`];
  let lastError: unknown;
  for (const url of urls) {
    try {
      const res = await apiFetch(url, { method: "POST" });
      const data = await res.json();
      if (!res.ok) {
        throw new ApiError(
          typeof data.detail === "string" ? data.detail : "Resume failed",
          res.status, "", "", readErrorEnvelope(data)?.code ?? "",
        );
      }
      return data as {
        job_id: string;
        status: string;
        restarted?: boolean;
        message?: string;
      };
    } catch (error) {
      lastError = error;
    }
  }
  throw lastError instanceof Error ? lastError : new Error("Resume failed");
}

export async function cancelJob(jobId: string): Promise<{ success: boolean; job_id: string; status: string; message?: string }> {
  const urls = [`${API_BASE}/connectors/jobs/${jobId}/cancel`];
  let lastError: unknown;
  for (const url of urls) {
    try {
      const res = await apiFetch(url, { method: "POST" });
      const data = await res.json();
      if (!res.ok) {
        throw new Error(typeof data.detail === "string" ? data.detail : "Cancel failed");
      }
      return data as { success: boolean; job_id: string; status: string; message?: string };
    } catch (error) {
      lastError = error;
    }
  }
  throw lastError instanceof Error ? lastError : new Error("Cancel failed");
}

/** Subscribe to live job progress via SSE with polling fallback. Returns cleanup function. */
/** The selected table names of a job's request, in order (never its endpoints or secrets). */
function selectedStreamNames(request: unknown): string[] | undefined {
  if (!request || typeof request !== "object") return undefined;
  const contracts = (request as { stream_contracts?: unknown }).stream_contracts;
  if (!Array.isArray(contracts)) return undefined;
  const names = contracts
    .filter((c): c is Record<string, unknown> => Boolean(c) && typeof c === "object" && (c as Record<string, unknown>).selected !== false)
    .map((c) => String(c.name ?? c.stream ?? "").trim())
    .filter(Boolean);
  return names.length ? [...new Set(names)] : undefined;
}

export function streamJobProgress(
  jobId: string,
  onUpdate: (delivery: ProgressDelivery) => void,
  onError?: (err: Error) => void,
): () => void {
  let stopped = false;
  let pollTimer: ReturnType<typeof setInterval> | null = null;

  const normalize = (raw: Record<string, unknown>): JobProgress => {
    const ds = raw.destination_summary && typeof raw.destination_summary === "object"
      ? raw.destination_summary as Record<string, unknown>
      : undefined;
    const evidence = {
      streams: raw.streams,
      rejected_rows: raw.rejected_rows,
      coerced_null_rows: raw.coerced_null_rows,
      rejected_details: raw.rejected_details,
      destination_summary: ds,
    };
    const streamHealth = readJobStreams(evidence);
    const rpsFromRoot = raw.records_per_second != null ? Number(raw.records_per_second) : undefined;
    const rpsFromDs = ds?.records_per_second != null ? Number(ds.records_per_second) : undefined;
    return {
      _id: String(raw._id ?? raw.job_id ?? jobId),
      source_type: String(raw.source_type ?? ""),
      source_name: String(raw.source_name ?? raw.source ?? ""),
      destination_type: String(raw.destination_type ?? ""),
      destination_database: String(raw.destination_database ?? ""),
      destination_collection: String(raw.destination_collection ?? ""),
      status: String(raw.status ?? "pending"),
      records_processed: Number(raw.records_processed ?? raw.rows_processed ?? 0),
      records_processed_unknown: rowsProcessedUnknown(raw),
      total_rows: Number(raw.total_rows ?? 0),
      progress_pct: Number(raw.progress_pct ?? 0),
      reconcile_pct: raw.reconcile_pct != null ? Number(raw.reconcile_pct) : undefined,
      progress_indeterminate: Boolean(raw.progress_indeterminate),
      phase: raw.phase ? String(raw.phase) : undefined,
      message: raw.message ? String(raw.message) : undefined,
      workspace_id: raw.workspace_id ? String(raw.workspace_id) : undefined,
      operation: raw.operation ? String(raw.operation) : undefined,
      error: raw.error ? String(raw.error) : undefined,
      error_details: raw.error_details && typeof raw.error_details === "object"
        ? raw.error_details as JobProgress["error_details"]
        : undefined,
      error_code: raw.error_code ? String(raw.error_code) : undefined,
      error_title: raw.error_title ? String(raw.error_title) : undefined,
      error_fix: raw.error_fix ? String(raw.error_fix) : undefined,
      error_confidence: raw.error_confidence ? String(raw.error_confidence) : undefined,
      failed_at_phase: raw.failed_at_phase ? String(raw.failed_at_phase) : undefined,
      chunk_current: raw.chunk_current != null ? Number(raw.chunk_current) : undefined,
      chunk_total: raw.chunk_total != null ? Number(raw.chunk_total) : undefined,
      chunk_size: raw.chunk_size != null
        ? Number(raw.chunk_size)
        : ds?.chunk_size != null
          ? Number(ds.chunk_size)
          : undefined,
      rejected_rows: readRejectedRows(evidence),
      coerced_null_rows: readCoercedNullRows(evidence),
      rejected_details: readRejectedDetails(evidence),
      destination_summary: ds,
      load_history_report: raw.load_history_report && typeof raw.load_history_report === "object"
        ? raw.load_history_report as JobProgress["load_history_report"]
        : (
          ds?.load_history_report && typeof ds.load_history_report === "object"
            ? ds.load_history_report as JobProgress["load_history_report"]
            : undefined
        ),
      preflight: raw.preflight && typeof raw.preflight === "object"
        ? raw.preflight as JobProgress["preflight"]
        : undefined,
      reconciliation: raw.reconciliation && typeof raw.reconciliation === "object"
        ? raw.reconciliation as JobProgress["reconciliation"]
        : undefined,
      explanation: raw.explanation ? String(raw.explanation) : undefined,
      mapping_proof: raw.mapping_proof && typeof raw.mapping_proof === "object"
        ? raw.mapping_proof as JobProgress["mapping_proof"]
        : undefined,
      plan_id: raw.plan_id ? String(raw.plan_id) : undefined,
      mapping_version: raw.mapping_version != null ? Number(raw.mapping_version) : undefined,
      mapping_hash: raw.mapping_hash ? String(raw.mapping_hash) : undefined,
      ddl_executed: Array.isArray(raw.ddl_executed)
        ? raw.ddl_executed.map(String)
        : Array.isArray(raw.ddl_log)
          ? raw.ddl_log.map(String)
          : undefined,
      ddl_log: Array.isArray(raw.ddl_log)
        ? raw.ddl_log.map(String)
        : Array.isArray(raw.ddl_executed)
          ? raw.ddl_executed.map(String)
          : undefined,
      event_log: Array.isArray(raw.event_log) ? raw.event_log.map(String) : undefined,
      sync_mode: raw.sync_mode ? String(raw.sync_mode) : undefined,
      schema_policy: raw.schema_policy ? String(raw.schema_policy) : undefined,
      validation_mode: raw.validation_mode ? String(raw.validation_mode) : undefined,
      triggered_by: raw.triggered_by
        ? String(raw.triggered_by)
        : raw.created_by
          ? String(raw.created_by)
          : undefined,
      created_by: raw.created_by ? String(raw.created_by) : undefined,
      records_per_second: Number.isFinite(rpsFromRoot as number)
        ? rpsFromRoot
        : Number.isFinite(rpsFromDs as number)
          ? rpsFromDs
          : undefined,
      cdc_lag_seconds: raw.cdc_lag_seconds != null ? Number(raw.cdc_lag_seconds) : null,
      cdc_lag_basis: raw.cdc_lag_basis != null ? String(raw.cdc_lag_basis) : null,
      cdc_heartbeat_age_sec:
        raw.cdc_heartbeat_age_sec != null ? Number(raw.cdc_heartbeat_age_sec) : null,
      replication_lag_bytes: raw.replication_lag_bytes != null ? Number(raw.replication_lag_bytes) : null,
      cdc_confirmed_flush_lsn: raw.cdc_confirmed_flush_lsn
        ? String(raw.cdc_confirmed_flush_lsn)
        : null,
      cdc_restart_lsn: raw.cdc_restart_lsn ? String(raw.cdc_restart_lsn) : null,
      cdc_min_lsn: raw.cdc_min_lsn ? String(raw.cdc_min_lsn) : null,
      cdc_max_lsn: raw.cdc_max_lsn ? String(raw.cdc_max_lsn) : null,
      cdc_max_lsn_time: raw.cdc_max_lsn_time ? String(raw.cdc_max_lsn_time) : null,
      cdc_capture_instance: raw.cdc_capture_instance
        ? String(raw.cdc_capture_instance)
        : null,
      cdc_capture_stall: raw.cdc_capture_stall == null ? null : Boolean(raw.cdc_capture_stall),
      cdc_capture_stall_reason: raw.cdc_capture_stall_reason
        ? String(raw.cdc_capture_stall_reason)
        : null,
      cdc_capture_stall_unknown:
        raw.cdc_capture_stall_unknown == null ? null : Boolean(raw.cdc_capture_stall_unknown),
      cdc_capture_latency_seconds:
        raw.cdc_capture_latency_seconds != null
          ? Number(raw.cdc_capture_latency_seconds)
          : null,
      cdc_slot_active: raw.cdc_slot_active == null ? null : Boolean(raw.cdc_slot_active),
      cdc_slot_exists: raw.cdc_slot_exists == null ? null : Boolean(raw.cdc_slot_exists),
      cdc_wal_status: raw.cdc_wal_status ? String(raw.cdc_wal_status) : null,
      cdc_freshness_severity: raw.cdc_freshness_severity
        ? String(raw.cdc_freshness_severity)
        : null,
      cdc_lag_unknown_reason: raw.cdc_lag_unknown_reason
        ? String(raw.cdc_lag_unknown_reason)
        : null,
      cdc_heartbeat_at: raw.cdc_heartbeat_at ? String(raw.cdc_heartbeat_at) : null,
      cdc_last_ddl_at: raw.cdc_last_ddl_at ? String(raw.cdc_last_ddl_at) : null,
      mapping_review_required: raw.mapping_review_required == null ? null : Boolean(raw.mapping_review_required),
      mapping_review_id: raw.mapping_review_id ? String(raw.mapping_review_id) : null,
      mapping_review_reason: raw.mapping_review_reason ? String(raw.mapping_review_reason) : null,
      mapping_review_honesty: raw.mapping_review_honesty ? String(raw.mapping_review_honesty) : null,
      cdc_plugin: raw.cdc_plugin ? String(raw.cdc_plugin) : null,
      cdc_slot_name: raw.cdc_slot_name ? String(raw.cdc_slot_name) : null,
      cdc_delivery: raw.cdc_delivery ? String(raw.cdc_delivery) : null,
      cdc_row_filter: raw.cdc_row_filter ? String(raw.cdc_row_filter) : null,
      watermark: raw.watermark != null ? String(raw.watermark) : null,
      cdc_shared_reader: raw.cdc_shared_reader == null ? null : Boolean(raw.cdc_shared_reader),
      snapshot_mode: raw.snapshot_mode ? String(raw.snapshot_mode) : null,
      snapshot_plan:
        raw.snapshot_plan && typeof raw.snapshot_plan === "object"
          ? (raw.snapshot_plan as import("./types").TransferJob["snapshot_plan"])
          : null,
      cdc_lease_holder: raw.cdc_lease_holder ? String(raw.cdc_lease_holder) : null,
      cdc_lease_resource: raw.cdc_lease_resource ? String(raw.cdc_lease_resource) : null,
      cdc_lease_stale: raw.cdc_lease_stale == null ? null : Boolean(raw.cdc_lease_stale),
      cdc_lease_heartbeat_age_sec:
        raw.cdc_lease_heartbeat_age_sec != null ? Number(raw.cdc_lease_heartbeat_age_sec) : null,
      cdc_lease_backend: raw.cdc_lease_backend ? String(raw.cdc_lease_backend) : null,
      cdc_lease_generation:
        raw.cdc_lease_generation != null ? Number(raw.cdc_lease_generation) : null,
      cdc_lease_cursor_key: raw.cdc_lease_cursor_key ? String(raw.cdc_lease_cursor_key) : null,
      cdc_lease_conflict: raw.cdc_lease_conflict == null ? null : Boolean(raw.cdc_lease_conflict),
      cdc_cursor_gap: raw.cdc_cursor_gap == null ? null : Boolean(raw.cdc_cursor_gap),
      cdc_cursor_gap_code: raw.cdc_cursor_gap_code ? String(raw.cdc_cursor_gap_code) : null,
      cdc_cursor_gap_dialect: raw.cdc_cursor_gap_dialect ? String(raw.cdc_cursor_gap_dialect) : null,
      cdc_cursor_gap_resume: raw.cdc_cursor_gap_resume != null ? String(raw.cdc_cursor_gap_resume) : null,
      cdc_cursor_gap_retained: raw.cdc_cursor_gap_retained != null ? String(raw.cdc_cursor_gap_retained) : null,
      source_ha_role: raw.source_ha_role != null ? String(raw.source_ha_role) : null,
      source_ha_topology: raw.source_ha_topology != null ? String(raw.source_ha_topology) : null,
      source_ha_enabled: raw.source_ha_enabled == null ? null : Boolean(raw.source_ha_enabled),
      source_ha_group: raw.source_ha_group != null ? String(raw.source_ha_group) : null,
      source_ha_replica: raw.source_ha_replica != null ? String(raw.source_ha_replica) : null,
      source_ha_message: raw.source_ha_message != null ? String(raw.source_ha_message) : null,
      cdc_retention_status: raw.cdc_retention_status != null ? String(raw.cdc_retention_status) : null,
      cdc_retention_resume: raw.cdc_retention_resume != null ? String(raw.cdc_retention_resume) : null,
      cdc_retention_retained: raw.cdc_retention_retained != null ? String(raw.cdc_retention_retained) : null,
      cdc_retention_message: raw.cdc_retention_message != null ? String(raw.cdc_retention_message) : null,
      cdc_retention_dialect: raw.cdc_retention_dialect != null ? String(raw.cdc_retention_dialect) : null,
      cdc_append_only_sink: raw.cdc_append_only_sink == null ? null : Boolean(raw.cdc_append_only_sink),
      trust_score: raw.trust_score != null ? Number(raw.trust_score) : null,
      trust: raw.trust && typeof raw.trust === "object" ? raw.trust as JobProgress["trust"] : null,
      row_accounting: raw.row_accounting && typeof raw.row_accounting === "object"
        ? raw.row_accounting as JobProgress["row_accounting"]
        : undefined,
      streams: streamHealth.length ? streamHealth : undefined,
      // Per-table progress on the Run screen (UI pass 2): the table loading
      // now, the finished ones, and the run's table names in engine order.
      stream_progress: raw.stream_progress && typeof raw.stream_progress === "object"
        ? raw.stream_progress as JobProgress["stream_progress"]
        : undefined,
      stream_names: Array.isArray(raw.stream_names) ? raw.stream_names.map(String) : selectedStreamNames(raw.transfer_request),
      notifications: Array.isArray(raw.notifications)
        ? raw.notifications as JobProgress["notifications"]
        : undefined,
      phases: Array.isArray(raw.phases)
        ? raw.phases
            .map((p) => {
              if (!p || typeof p !== "object") return null;
              const phase = p as Record<string, unknown>;
              const name = String(phase.name ?? "").trim();
              const rawStatus = String(phase.status ?? "pending").toLowerCase();
              const status: "pending" | "active" | "done" | "failed" | "skipped" =
                rawStatus === "active" || rawStatus === "done" || rawStatus === "failed" || rawStatus === "skipped"
                  ? rawStatus
                  : "pending";
              if (!name) return null;
              return {
                name,
                status,
                message: phase.message ? String(phase.message) : undefined,
                started_at: phase.started_at ? String(phase.started_at) : undefined,
                ended_at: phase.ended_at ? String(phase.ended_at) : undefined,
                elapsed_ms: phase.elapsed_ms != null ? Number(phase.elapsed_ms) : undefined,
              };
            })
            .filter((p): p is NonNullable<typeof p> => Boolean(p))
        : undefined,
      created_at: raw.created_at ? String(raw.created_at) : "",
      updated_at: raw.updated_at ? String(raw.updated_at) : undefined,
      started_at: raw.started_at ? String(raw.started_at) : undefined,
      completed_at: raw.completed_at ? String(raw.completed_at) : undefined,
    };
  };

  let lastEventMs = Date.now();
  let watchTimer: ReturnType<typeof setInterval> | null = null;
  let ticket = 0;
  let readInFlight = false;

  const noteDelivery = () => {
    lastEventMs = Date.now();
  };

  const stopTimers = () => {
    if (pollTimer) clearInterval(pollTimer);
    if (watchTimer) clearInterval(watchTimer);
    pollTimer = null;
    watchTimer = null;
  };

  const isTerminalStatus = (status: string | undefined) => (
    status === "completed"
    || status === "completed_with_quarantine"
    || status === "failed"
    || status === "cancelled"
  );

  const readJobDocument = async (): Promise<
    | { kind: "job"; job: JobProgress }
    | { kind: "absent"; absence: ProgressAbsence }
    | { kind: "unavailable" }
  > => {
    try {
      const res = await apiFetch(`${API_BASE}/connectors/jobs/${jobId}`);
      if (res.status === 404) return { kind: "absent", absence: "missing" };
      if (res.status === 401) return { kind: "absent", absence: "unauthorized" };
      if (res.status === 403) return { kind: "absent", absence: "forbidden" };
      if (!res.ok) return { kind: "unavailable" };
      const raw = await res.json() as Record<string, unknown>;
      return { kind: "job", job: normalize(raw) };
    } catch {
      return { kind: "unavailable" };
    }
  };

  /** Seq is taken before the await. `stopped` is checked again after it. */
  const deliverRead = async (issued: number, boundWorkspaceId: string) => {
    const outcome = await readJobDocument();
    readInFlight = false;
    if (stopped) return;
    if (outcome.kind === "unavailable") return;
    noteDelivery();
    if (outcome.kind === "absent") {
      onUpdate({
        seq: issued,
        jobId,
        boundWorkspaceId,
        job: null,
        absence: outcome.absence,
      });
      return;
    }
    onUpdate({
      seq: issued,
      jobId,
      boundWorkspaceId,
      job: outcome.job,
    });
    if (isTerminalStatus(outcome.job.status)) {
      stopped = true;
      stopTimers();
    }
  };

  const beginRead = () => {
    if (stopped || readInFlight) return;
    readInFlight = true;
    const issued = ++ticket;
    const boundWorkspaceId = getActiveWorkspaceId();
    void deliverRead(issued, boundWorkspaceId);
  };

  const startPolling = () => {
    if (pollTimer) return;
    beginRead();
    pollTimer = setInterval(beginRead, 3000);
  };

  const armCatchUp = () => {
    if (watchTimer) return;
    watchTimer = setInterval(() => {
      if (stopped || readInFlight) return;
      if (!streamSilenceNeedsCatchUp(lastEventMs, Date.now())) return;
      beginRead();
    }, 4_000);
  };

  const streamBase = `${API_BASE}/connectors/jobs/${jobId}/stream`;
  let es: EventSource | null = null;
  let closedTerminal = false;

  const openStream = (streamUrl: string) => {
    if (stopped) return;
    const source = new EventSource(streamUrl);
    es = source;
    source.onmessage = (ev) => {
      if (stopped) return;
      try {
        const issued = ++ticket;
        const boundWorkspaceId = getActiveWorkspaceId();
        const job = normalize(JSON.parse(ev.data));
        noteDelivery();
        onUpdate({ seq: issued, jobId, boundWorkspaceId, job });
        if (isTerminalStatus(job.status)) {
          closedTerminal = true;
          stopped = true;
          stopTimers();
          source.close();
        }
      } catch {
        /* ignore parse errors */
      }
    };
    source.onerror = () => {
      source.close();
      // Closing a completed stream fires onerror in some browsers. Do not
      // reconnect — that re-appends the last log line and makes it jump.
      if (stopped || closedTerminal) return;
      onError?.(new Error(streamDropNotice()));
      startPolling();
    };
  };

  try {
    if (apiBearerToken()) {
      // SEC-14: EventSource cannot send the bearer header, and a bearer in the
      // URL lands in proxy logs and history. A one-time 60-second ticket for
      // this URL stands in for it.
      void (async () => {
        try {
          const res = await apiFetch(`${streamBase}-ticket`, { method: "POST" });
          const issued = res.ok ? String((await res.json() as { ticket?: string }).ticket || "") : "";
          openStream(issued ? `${streamBase}?ticket=${encodeURIComponent(issued)}` : streamBase);
        } catch {
          if (!stopped) startPolling();
        }
      })();
    } else {
      openStream(streamBase);
    }
    armCatchUp();
    return () => {
      stopped = true;
      es?.close();
      stopTimers();
    };
  } catch {
    startPolling();
    armCatchUp();
    return () => {
      stopped = true;
      stopTimers();
    };
  }
}

/** A schedule that reads from or writes to a connector being deleted (D432). */
export interface ConnectorBoundSchedule {
  id: string;
  name: string;
  enabled: boolean;
  role: string;
  running?: boolean;
}

/** What happens to the bound schedules when their connector is deleted (D432). */
export type BoundScheduleAction = "pause" | "repoint" | "delete_schedules";

export interface ConnectorDeleteAcknowledgement {
  action: BoundScheduleAction;
  /** Exactly the schedules bound now; one bound since is refused again. */
  scheduleIds: string[];
  repointTo?: string;
}

/** The API refused the delete: schedules use this connector (409 ``connector_in_use``). */
export class ConnectorInUseError extends Error {
  readonly boundSchedules: ConnectorBoundSchedule[];

  constructor(message: string, boundSchedules: ConnectorBoundSchedule[]) {
    super(message);
    this.name = "ConnectorInUseError";
    this.boundSchedules = boundSchedules;
  }
}

/**
 * Delete a saved connector. A connector that schedules use needs an
 * acknowledgement naming those schedules and what happens to them — the same
 * rule REST and MCP apply (D432).
 */
export async function deleteConnector(id: string, ack?: ConnectorDeleteAcknowledgement): Promise<void> {
  const query = ack
    ? `?${new URLSearchParams({
      bound_schedules: ack.action,
      acknowledge_schedules: ack.scheduleIds.join(","),
      ...(ack.repointTo ? { repoint_to: ack.repointTo } : {}),
    }).toString()}`
    : "";
  const res = await apiFetch(`${API_BASE}/connectors/saved/${id}${query}`, { method: "DELETE" });
  if (res.ok) return;
  if (res.status === 409) {
    try {
      const detail = (await res.clone().json())?.detail;
      if (detail && typeof detail === "object" && detail.code === "connector_in_use") {
        const rows = Array.isArray(detail.bound_schedules) ? detail.bound_schedules as ConnectorBoundSchedule[] : [];
        throw new ConnectorInUseError(String(detail.message || "Schedules use this connection."), rows);
      }
    } catch (err) {
      if (err instanceof ConnectorInUseError) throw err;
      /* not the in-use refusal: fall through to the API's own reason */
    }
  }
  throw new Error(await parseApiError(res, "Failed to delete connector"));
}

/**
 * A connection test waits longer than an ordinary request: the API bounds its
 * own probe (connect + handshake) below this, so its reason always arrives
 * before the browser gives up (UX-8: the 15 s client timeout fired first and
 * hid the API's answer behind a bare "Connection test failed").
 */
export const CONNECTION_TEST_TIMEOUT_MS = 60_000;

export const connectionTestTimeoutCopy =
  "The connection test didn't finish within 60 seconds. The host may be unreachable or "
  + "slow to answer: check the host and port, then test again.";

function withReference(message: string, reference: unknown): string {
  const ref = typeof reference === "string" ? reference.trim() : "";
  return ref && !message.includes(ref) ? `${message} Reference: ${ref}` : message;
}

export async function testSavedConnector(id: string): Promise<{
  success: boolean;
  message: string;
  last_test_ok: boolean;
  code?: string;
}> {
  let res: Response;
  try {
    res = await apiFetch(`${API_BASE}/connectors/saved/${id}/test`, {
      method: "POST",
      timeoutMs: CONNECTION_TEST_TIMEOUT_MS,
    });
  } catch (error) {
    if (error instanceof Error && /timed out/i.test(error.message)) {
      return { success: false, message: connectionTestTimeoutCopy, last_test_ok: false, code: "network.connect_timeout" };
    }
    throw error;
  }
  if (!res.ok) {
    throw new Error(await parseApiError(res, "Connection test failed"));
  }
  const data = await res.json();
  const success = Boolean(data?.success);
  // Prefer explicit last_test_ok from API; fall back to success so UI never
  // sticks on a stale failed badge after a green probe.
  const lastTestOk = coerceLastTestOk(data?.last_test_ok);
  return {
    success,
    message: withReference(String(data?.message || (success ? "Connected" : "Connection failed")), data?.reference),
    last_test_ok: lastTestOk === undefined ? success : lastTestOk,
    code: readErrorEnvelope(data)?.code,
  };
}

export async function fetchSchedules(): Promise<PipelineSchedule[]> {
  const res = await apiFetch(`${API_BASE}/schedules/`);
  if (!res.ok) throw new Error("Failed to fetch schedules");
  return res.json();
}

/** Preset cadences and available sync modes for the schedule editor dropdowns. */
export async function fetchScheduleIntervals(): Promise<import("./types").ScheduleIntervals> {
  const res = await apiFetch(`${API_BASE}/schedules/intervals`);
  if (!res.ok) throw new Error("Failed to fetch schedule intervals");
  return res.json();
}

export async function fetchSchedule(id: string): Promise<PipelineSchedule> {
  const res = await apiFetch(`${API_BASE}/schedules/${id}`);
  if (!res.ok) throw new Error("Failed to fetch schedule");
  return res.json();
}

/** Run history for a schedule, most-recent-first. */
export async function fetchScheduleHistory(
  id: string,
  limit = 25,
): Promise<import("./types").ScheduleHistory> {
  const res = await apiFetch(`${API_BASE}/schedules/${id}/history?limit=${limit}`);
  if (!res.ok) throw new Error("Failed to fetch schedule history");
  return res.json();
}

/**
 * Record the source's current shape as this schedule's baseline.
 *
 * The operator asserting that a drift finding has been reviewed and the mapping
 * still holds. Deliberately a separate action rather than something a retry
 * does implicitly.
 */
export async function acceptScheduleSourceSchema(
  id: string,
): Promise<{
  success: boolean;
  message?: string;
  columns?: number;
  recorded_from?: string;
  approval_closed?: boolean;
}> {
  const res = await apiFetch(`${API_BASE}/schedules/${id}/accept-source-schema`, {
    method: "POST",
    // Live probe is capped server-side; 20s leaves room for the 12s ceiling
    // plus JSON. The old default 15s abort looked like Accept "kept loading".
    timeoutMs: 20_000,
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new Error(
      typeof data?.detail === "string" ? data.detail : "Could not update the baseline",
    );
  }
  return data as {
    success: boolean;
    message?: string;
    columns?: number;
    recorded_from?: string;
    approval_closed?: boolean;
  };
}

/**
 * Every schedule currently parked on a decision.
 *
 * Autopilot's inbox: a deterministic refusal is a finding a human owes an answer
 * to, not something the next beat should replay.
 */
export async function fetchOpenScheduleApprovals(): Promise<
  import("./types").ScheduleApprovalInboxItem[]
> {
  const res = await apiFetch(`${API_BASE}/schedules/approvals/open`);
  if (!res.ok) throw new Error(await parseApiError(res, "Could not load approvals"));
  const data = (await res.json()) as {
    approvals?: import("./types").ScheduleApprovalInboxItem[];
  };
  return data.approvals ?? [];
}

/** The finding and the standing authority currently recorded on one schedule. */
export async function fetchScheduleApprovalDetail(scheduleId: string): Promise<{
  schedule_id: string;
  approval: import("./types").ScheduleApproval | Record<string, never>;
  authorization: import("./types").StandingAuthorization | Record<string, never>;
}> {
  const res = await apiFetch(
    `${API_BASE}/schedules/${encodeURIComponent(scheduleId)}/approval`,
  );
  if (!res.ok) throw new Error(await parseApiError(res, "Could not load the approval"));
  return res.json();
}

/**
 * Headers for a call that records a human decision.
 *
 * The API names the decider from the identity it verified; `X-Actor` only carries
 * the operator's name for a deployment that does not enforce authentication, so a
 * decision is never anonymous there.
 */
function decisionHeaders(json: boolean): Record<string, string> {
  const headers: Record<string, string> = json ? { "Content-Type": "application/json" } : {};
  const actor = getSessionActor();
  if (actor) headers["X-Actor"] = actor;
  return headers;
}

/**
 * Approve one finding.
 *
 * `grantStanding` is the powerful half: it delegates the same signature to every
 * later run of the *identical* plan, so it needs `schedule.authorize` and it stops
 * applying the moment the mapping, source shape or policy moves.
 */
export async function approveScheduleFinding(
  scheduleId: string,
  approvalId: string,
  payload: {
    reason: string;
    compliance?: boolean;
    schema_drift?: boolean;
    fk_risk?: boolean;
    grant_standing?: boolean;
    expires_in_days?: number;
  },
): Promise<{
  approval: import("./types").ScheduleApproval;
  authorization: import("./types").StandingAuthorization;
  schedule: PipelineSchedule;
}> {
  const res = await apiFetch(
    `${API_BASE}/schedules/${encodeURIComponent(scheduleId)}/approvals/${encodeURIComponent(
      approvalId,
    )}/approve`,
    {
      method: "POST",
      headers: decisionHeaders(true),
      body: JSON.stringify(payload),
    },
  );
  if (!res.ok) throw new Error(await parseApiError(res, "Could not approve this finding"));
  return res.json();
}

/** Reject a finding; the schedule is paused rather than left to re-refuse. */
export async function rejectScheduleFinding(
  scheduleId: string,
  approvalId: string,
  payload: { reason: string; disable?: boolean },
): Promise<{
  approval: import("./types").ScheduleApproval;
  schedule: PipelineSchedule;
}> {
  const res = await apiFetch(
    `${API_BASE}/schedules/${encodeURIComponent(scheduleId)}/approvals/${encodeURIComponent(
      approvalId,
    )}/reject`,
    {
      method: "POST",
      headers: decisionHeaders(true),
      body: JSON.stringify(payload),
    },
  );
  if (!res.ok) throw new Error(await parseApiError(res, "Could not reject this finding"));
  return res.json();
}

/** Revoke standing authority. The record is kept, permanently unusable. */
export async function revokeScheduleAuthorization(
  scheduleId: string,
  reason = "",
): Promise<{ authorization: import("./types").StandingAuthorization }> {
  const res = await apiFetch(
    `${API_BASE}/schedules/${encodeURIComponent(scheduleId)}/authorization?reason=${encodeURIComponent(
      reason,
    )}`,
    { method: "DELETE", headers: decisionHeaders(false) },
  );
  if (!res.ok) throw new Error(await parseApiError(res, "Could not revoke the authorization"));
  return res.json();
}

export async function createSchedule(
  payload: Partial<import("./types").ScheduleInput> & {
    name: string;
    source_connector_id: string;
    source_table: string;
    dest_connector_id: string;
    dest_table: string;
  },
): Promise<PipelineSchedule> {
  const res = await apiFetch(`${API_BASE}/schedules/`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to create schedule"));
  return res.json();
}

export async function updateSchedule(
  id: string,
  payload: Partial<import("./types").ScheduleInput>,
): Promise<PipelineSchedule> {
  const res = await apiFetch(`${API_BASE}/schedules/${id}`, {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to update schedule"));
  return res.json();
}

export async function deleteSchedule(id: string): Promise<void> {
  const res = await apiFetch(`${API_BASE}/schedules/${id}`, { method: "DELETE" });
  if (!res.ok) throw new Error("Failed to delete schedule");
}

/** Plan a mapping-less schedule server-side (mapping + Validate) and arm it. */
export async function planScheduleMappings(id: string): Promise<PipelineSchedule> {
  const res = await apiFetch(`${API_BASE}/schedules/${id}/plan-mappings`, { method: "POST" });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not plan this schedule's mappings"));
  return res.json();
}

export async function runScheduleNow(id: string): Promise<{ job_id: string }> {
  const res = await apiFetch(`${API_BASE}/schedules/${id}/run`, { method: "POST" });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to run schedule"));
  return res.json();
}

/** What a destination recovery will do (POST /schedules/{id}/recover dry_run). */
export interface DestinationRecoveryPlan {
  action: "rebaseline" | "rebuild";
  /** True when it replaces the table (a rebuild with no key to upsert on). */
  destructive: boolean;
  /** The disclosure, naming the table. */
  effect: string;
  destination_missing?: boolean;
}

/** QA C9: rebaseline or rebuild a schedule's destination after it changed, then re-arm it. */
export async function recoverScheduleDestination(
  id: string,
  action: "rebaseline" | "rebuild",
  reason: string,
  options: { dryRun?: boolean; confirmReplace?: boolean } = {},
): Promise<{ success: boolean; action: string; job_id: string; plan: DestinationRecoveryPlan }> {
  const res = await apiFetch(`${API_BASE}/schedules/${encodeURIComponent(id)}/recover`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      action,
      reason,
      dry_run: Boolean(options.dryRun),
      confirm_replace: Boolean(options.confirmReplace),
    }),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not recover the destination"));
  return res.json();
}

export async function exportDatawrapManifest(): Promise<Blob> {
  const res = await apiFetch(`${API_BASE}/schedules/export/manifest?format=yaml`);
  if (!res.ok) throw new Error(await parseApiError(res, "Could not export datawrap.yaml"));
  return res.blob();
}

export async function exportScheduleYaml(id: string): Promise<Blob> {
  const res = await apiFetch(`${API_BASE}/schedules/${encodeURIComponent(id)}/export?format=yaml`);
  if (!res.ok) throw new Error(await parseApiError(res, "Could not export pipeline YAML"));
  return res.blob();
}

export async function planGitopsManifest(payload: Record<string, unknown>): Promise<{
  dry_run: boolean;
  resource_count: number;
  creates: number;
  updates: number;
  skips: number;
  actions: Array<{ kind: string; action: string; id?: string | null; name?: string | null; reason?: string }>;
}> {
  const res = await apiFetch(`${API_BASE}/schedules/gitops/plan`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "GitOps plan failed"));
  return res.json();
}

export async function applyGitopsManifest(
  payload: Record<string, unknown>,
  dryRun = false,
  opts?: { requireSignedContracts?: boolean },
): Promise<{
  dry_run: boolean;
  resource_count: number;
  applied?: number;
  failed?: number;
  creates?: number;
  updates?: number;
  require_signed_contracts?: boolean;
  results?: Array<{ kind: string; action: string; ok?: boolean; id?: string; name?: string; error?: string }>;
  actions?: Array<{ kind: string; action: string }>;
}> {
  const params = new URLSearchParams();
  if (dryRun) params.set("dry_run", "true");
  if (opts?.requireSignedContracts) params.set("require_signed_contracts", "true");
  const q = params.toString() ? `?${params.toString()}` : "";
  const res = await apiFetch(`${API_BASE}/schedules/gitops/apply${q}`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "GitOps apply failed"));
  return res.json();
}

export async function testConnection(payload: {
  type: string;
  host?: string;
  port?: number;
  database: string;
  schema?: string;
  username?: string;
  password?: string;
  connection_string?: string;
  warehouse?: string;
  ssl?: boolean;
  auth_mode?: string;
  auth_role?: string;
  auth_source?: string;
  api_key?: string;
  service_account?: string;
  private_key?: string;
  endpoint_url?: string;
  path_style?: boolean;
  host_key?: string;
  host_key_policy?: string;
  trust_server_certificate?: boolean;
  /** Connector-specific fields (SaaS domain/email/site/board ids, extra auth keys). */
  extra?: Record<string, unknown>;
}): Promise<{ success: boolean; message: string; code?: string; source_ha?: Record<string, unknown> }> {
  let res: Response;
  try {
    res = await apiFetch(`${API_BASE}/connectors/test`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
      timeoutMs: CONNECTION_TEST_TIMEOUT_MS,
    });
  } catch (error) {
    // UX-8: a browser-side timeout keeps its reason instead of a bare failure.
    if (error instanceof Error && /timed out/i.test(error.message)) {
      return { success: false, message: connectionTestTimeoutCopy, code: "network.connect_timeout" };
    }
    throw error;
  }
  // Probe failures return HTTP 200 with success:false + a humanized message.
  // Auth / router errors return non-2xx — surface those instead of an empty badge.
  if (!res.ok) {
    return {
      success: false,
      message: await parseApiError(res, "Connection test failed"),
    };
  }
  const data = await res.json();
  return {
    success: Boolean(data?.success),
    // The support reference rides at the end; the page renders it as a chip.
    message: withReference(String(data?.message || (data?.success ? "Connected" : "Connection failed")), data?.reference),
    code: readErrorEnvelope(data)?.code,
    source_ha: data?.source_ha && typeof data.source_ha === "object" ? data.source_ha : undefined,
  };
}

export async function saveConnector(payload: {
  name: string;
  type: string;
  host: string;
  port: number;
  database: string;
  role?: string;
  username?: string;
  password?: string;
  schema?: string;
  connection_string?: string;
  warehouse?: string;
  ssl?: boolean;
  auth_mode?: string;
  auth_role?: string;
  auth_source?: string;
  api_key?: string;
  service_account?: string;
  private_key?: string;
  endpoint_url?: string;
  path_style?: boolean;
  /** SFTP host-key pin — stored under extra; the probe refuses untrusted keys. */
  host_key?: string;
  /** SQL Server only: operator opt-in for self-signed / private-CA TLS. */
  trust_server_certificate?: boolean;
  /** Persist form Test result so the list matches (true/false). */
  last_test_ok?: boolean;
  /** Connector-specific fields (SaaS domain/email/site/board ids, extra auth keys). */
  extra?: Record<string, unknown>;
}): Promise<Connector> {
  const body = { role: "both", ssl: false, ...payload };
  const res = await apiFetch(`${API_BASE}/connectors/saved`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to save connector"));
  const data = await res.json();
  return {
    id: String(data.id ?? ""),
    name: String(data.name ?? payload.name),
    type: String(data.type ?? payload.type),
    host: String(data.host ?? payload.host),
    port: Number(data.port ?? payload.port),
    database: String(data.database ?? payload.database),
    role: String(data.role ?? body.role ?? "both"),
    status: String(data.status ?? "configured"),
    created_at: String(data.created_at ?? new Date().toISOString()),
    last_test_ok:
      data.last_test_ok === true ? true : data.last_test_ok === false ? false : undefined,
  };
}

export async function updateConnector(
  id: string,
  payload: {
    name: string;
    type: string;
    host: string;
    port: number;
    database: string;
    role?: string;
    username?: string;
    password?: string;
    schema?: string;
    connection_string?: string;
    warehouse?: string;
    ssl?: boolean;
    auth_mode?: string;
    auth_role?: string;
    api_key?: string;
    service_account?: string;
    private_key?: string;
    endpoint_url?: string;
    path_style?: boolean;
    last_test_ok?: boolean;
    /** Connector-specific fields (SaaS domain/email/site/board ids, extra auth keys). */
    extra?: Record<string, unknown>;
  },
): Promise<Connector> {
  const body = { role: "both", ssl: false, ...payload };
  const res = await apiFetch(`${API_BASE}/connectors/saved/${id}`, {
    method: "PUT",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to update connector"));
  return res.json();
}

export async function uploadFile(
  file: File,
  options?: { enableOcr?: boolean; readOptions?: SourceReadOptions },
): Promise<ParsedUpload> {
  const formData = new FormData();
  formData.append("file", file);
  formData.append("enable_ocr", options?.enableOcr === true ? "true" : "false");
  const readOptions = readOptionsPayload(options?.readOptions);
  if (readOptions) formData.append("read_options_json", readOptions);
  const res = await apiFetch(`${API_BASE}/connectors/upload`, { method: "POST", body: formData, timeoutMs: LONG_REQUEST_TIMEOUT_MS });
  if (!res.ok) throw new Error(await parseApiError(res, "Upload failed"));
  return res.json();
}

export async function fetchTransferCapabilities() {
  const res = await apiFetch(`${API_BASE}/transfer/capabilities`);
  if (!res.ok) throw new Error("Failed to load capabilities");
  return res.json();
}

export interface EndpointIntrospection {
  connected: boolean;
  columns: string[];
  schema: Record<string, string>;
  schema_intelligence?: Record<
    string,
    { logical_type?: string; semantic_role?: string; confidence?: number; notes?: string[] }
  >;
  objects?: { name: string; type: string }[];
  row_estimate?: number;
  row_estimate_uncertain?: boolean;
  sample_row_count?: number;
  table_exists?: boolean;
  data?: Record<string, unknown>[];
  sample_data?: Record<string, unknown>[];
  message: string;
  /** The taxonomy code of a failed or missing-object introspect (services/error_taxonomy.py). */
  error_code?: string;
  /** Destination key columns; Map never proposes an unrelated source onto them (rule 4). */
  primary_key_columns?: string[];
  identity_columns?: string[];
}

export async function introspectTransferEndpoints(
  payload: {
    source: Record<string, unknown>;
    destination: Record<string, unknown>;
  },
  options?: { timeoutMs?: number },
): Promise<{ source: EndpointIntrospection; destination: EndpointIntrospection }> {
  const res = await apiFetch(`${API_BASE}/transfer/introspect`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    // Destination schema can take 1–2 minutes on Snowflake cold start — allow it.
    // Timeout is not "API down"; TransferPage shows schema loading, not offline banner.
    timeoutMs: options?.timeoutMs ?? 180_000,
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Schema introspection failed"));
  return res.json();
}

export async function fetchRouteAnalysis(payload: {
  source: Record<string, unknown>;
  destination: Record<string, unknown>;
}): Promise<{
  supported: boolean;
  score: number;
  operation: string;
  conversion_needed?: boolean;
  conversion_supported?: boolean;
  hints?: string[];
  warnings?: string[];
  alternatives?: Array<{ dest_kind: string; dest_format: string; reason: string }>;
}> {
  const res = await apiFetch(`${API_BASE}/transfer/route`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    timeoutMs: LONG_REQUEST_TIMEOUT_MS,
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Route analysis failed"));
  return res.json();
}

export async function fetchPlatformStatus(): Promise<{
  catalog_total: number;
  transfer_ready: number;
  connect_test_only: number;
  roadmap: number;
  live_route_combinations: number;
  llm_mapping_available: boolean;
  live_drivers: string[];
  preflight_gates: number;
}> {
  const res = await apiFetch(`${API_BASE}/transfer/platform`);
  if (!res.ok) throw new Error("Failed to load platform status");
  return res.json();
}

export async function fetchOpsFreshness(warnSeconds = 60): Promise<{
  worst_lag_seconds: number | null;
  /** The worst alert's own figure, so the headline and the detail agree (D411). */
  headline_lag_seconds?: number | null;
  headline_lag_label?: string | null;
  warn_threshold_seconds: number;
  critical_threshold_seconds?: number;
  heartbeat_stale_seconds?: number;
  stale_count?: number;
  critical_count?: number;
  slo_status?: "ok" | "warn" | "critical" | "unknown" | string;
  alerts?: Array<{
    severity: string;
    code: string;
    title: string;
    detail: string;
    schedule_id?: string | null;
    job_id?: string | null;
    stream?: string | null;
    schedule_name?: string | null;
    lag_seconds?: number | null;
    lag_bytes?: number | null;
    lag_figure_seconds?: number | null;
    lag_figure_label?: string | null;
  }>;
  workspace_id?: string | null;
  pipelines: Array<{
    schedule_id: string;
    stream: string;
    job_id: string;
    workspace_id?: string | null;
    lag_seconds: number | null;
    lag_bytes?: number | null;
    lag_basis?: string | null;
    polls_total: number;
    heartbeat_at?: number;
    heartbeat_age_seconds?: number | null;
    stale: boolean;
    severity?: string;
    /** False for a finished or paused run, or one of a paused or deleted schedule (D411). */
    active?: boolean;
    inactive_reason?: string | null;
  }>;
  counters: Record<string, number>;
  gauges: Record<string, number>;
}> {
  const res = await apiFetch(`${API_BASE}/ops/freshness?warn_seconds=${warnSeconds}`);
  if (!res.ok) throw new Error("Failed to load pipeline freshness");
  return res.json();
}

export async function fetchOpsDlq(limit = 50): Promise<{
  events: Array<Record<string, unknown>>;
  /** This workspace's queue size — never the page length, never the platform. */
  count: number;
  total?: number;
  returned?: number;
  limit?: number;
  by_action: Record<string, number>;
  open_rows: number;
}> {
  const res = await apiFetch(`${API_BASE}/ops/dlq?limit=${limit}`);
  if (!res.ok) throw new Error("Failed to load quarantine DLQ");
  return res.json();
}

export async function fetchCdcLease(cursorKey: string): Promise<{
  found: boolean;
  cursor_key: string;
  backend?: string;
  holder_job_id?: string | null;
  lease?: {
    holder_id?: string;
    resource?: string;
    generation?: number;
    stale?: boolean;
    age_sec?: number;
    backend?: string;
  };
}> {
  const res = await apiFetch(
    `${API_BASE}/ops/cdc-leases?cursor_key=${encodeURIComponent(cursorKey)}`,
  );
  if (!res.ok) throw new Error(await parseApiError(res, "Could not load CDC lease"));
  return res.json();
}

export async function forceReleaseCdcLease(body: {
  cursor_key: string;
  expected_generation?: number | null;
  reason?: string;
}): Promise<{
  released: boolean;
  reason: string;
  cursor_key: string;
  prior?: Record<string, unknown>;
  holder_job_id?: string | null;
  backend?: string;
}> {
  const res = await apiFetch(`${API_BASE}/ops/cdc-leases/force-release`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not force-release CDC lease"));
  return res.json();
}

export async function fetchCdcCursor(cursorKey: string): Promise<{
  cursor_key: string;
  found: boolean;
  watermark: string | null;
}> {
  const res = await apiFetch(
    `${API_BASE}/ops/cdc-cursors?cursor_key=${encodeURIComponent(cursorKey)}`,
  );
  if (!res.ok) throw new Error(await parseApiError(res, "Could not load CDC cursor"));
  return res.json();
}

export async function clearCdcCursor(body: {
  cursor_key: string;
  reason?: string;
}): Promise<{
  cleared: boolean;
  cursor_key: string;
  prior_watermark?: string | null;
  reason?: string;
}> {
  const res = await apiFetch(`${API_BASE}/ops/cdc-cursors/clear`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not clear CDC watermark"));
  return res.json();
}

export interface CdcRetentionProbe {
  ok: boolean;
  cdc_retention_status: string;
  cdc_retention_resume?: string | null;
  cdc_retention_retained?: string | null;
  cdc_retention_message?: string | null;
  cdc_retention_dialect?: string | null;
  retention?: {
    status: string;
    dialect: string;
    resume?: string;
    retained?: string;
    cursor_key?: string;
    message?: string;
  };
}

/** Probe watermark vs live CDC retention (SQL Server min_lsn / Oracle oldest SCN). */
export async function probeCdcRetention(body: {
  type: string;
  host?: string;
  port?: number;
  database?: string;
  username?: string;
  password?: string;
  schema?: string;
  connection_string?: string;
  table?: string;
  cursor_key?: string;
  watermark?: string | null;
  multi_subnet_failover?: boolean;
}): Promise<CdcRetentionProbe> {
  const res = await apiFetch(`${API_BASE}/ops/cdc-retention/probe`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "CDC retention probe failed"));
  return res.json();
}

export async function fetchTransferReadiness(): Promise<{
  ready: boolean;
  drivers_total: number;
  drivers_ready: number;
  drivers_failed: number;
  production_note?: string;
}> {
  const res = await apiFetch(`${API_BASE}/transfer/readiness`);
  if (!res.ok) throw new Error("Failed to load transfer readiness");
  return res.json();
}

export async function mapTransferColumns(payload: {
  source_columns: string[];
  source_schema?: Record<string, string>;
  target_columns?: string[];
  target_schema?: Record<string, string>;
  /** Destination primary key / identity columns from the probe (rule 4); a hint only. */
  target_key_columns?: string[];
  /** The destination table: the server reads its key columns from the catalog (D369). */
  destination?: Record<string, unknown>;
  validation_mode?: string;
  file_format?: string;
  use_llm?: boolean;
  source_samples?: Record<string, string[]>;
  destination_db_type?: string;
  sync_mode?: string;
  schema_policy?: string;
  /** null/omit = unknown; true = confirmed; false = will CREATE. */
  destination_table_exists?: boolean | null;
  /** "database"/"warehouse"/… — when set, declared DDL types outrank sample inference. */
  source_kind?: string;
}): Promise<{
  mappings: Array<{
    source: string;
    target: string;
    confidence: number;
    reasoning?: string;
    requires_review?: boolean;
    score_gap?: number;
    source_type?: string;
    target_type?: string;
    transform?: string;
    fidelity?: string;
    fidelity_reason?: string;
    type_narrowing?: boolean;
    create_new?: boolean;
    create_new_risks?: Array<{ kind?: string; severity?: string; message?: string }>;
  }>;
  validation: { passed: boolean; issues: string[] };
  destination_aware: boolean;
  confidence_threshold: number;
  llm?: { llm_used?: boolean; llm_provider?: string; strategy?: string };
  plan_summary?: Record<string, unknown>;
  mapping_proof?: Record<string, unknown>;
  quality_issues?: string[];
  coercion_issues?: Array<Record<string, unknown>>;
  integrity?: Record<string, unknown>;
}> {
  const res = await apiFetch(`${API_BASE}/transfer/map`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    timeoutMs: LONG_REQUEST_TIMEOUT_MS,
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Column mapping failed"));
  return res.json();
}

export async function createTransferPlan(payload: {
  name?: string;
  source?: Record<string, unknown>;
  destination?: Record<string, unknown>;
  source_columns: string[];
  source_schema?: Record<string, string>;
  target_columns?: string[];
  target_schema?: Record<string, string>;
  row_count_estimate?: number;
  sample_rows?: Record<string, unknown>[];
  policies?: Record<string, unknown>;
}): Promise<{ plan: { id: string; status: string } }> {
  const res = await apiFetch(`${API_BASE}/transfer/plans`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    timeoutMs: LONG_REQUEST_TIMEOUT_MS,
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to create transfer plan"));
  return res.json();
}

/**
 * Map a persisted plan. A 409 `plan_version_conflict` (a mapping was saved, or
 * a revision approved/reverted, while Map ran) throws PlanVersionConflictError:
 * the server stored nothing and the plan as it is now stays in place.
 */
export async function mapTransferPlan(
  planId: string,
  payload: {
    validation_mode?: string;
    use_llm?: boolean;
    source_samples?: Record<string, string[]>;
    /** Stored on the revision, so a caller that gave up waiting can recognise its own Map. */
    client_request_id?: string;
  } = {},
) {
  const res = await planWriteResponse(() => apiFetch(`${API_BASE}/transfer/plans/${planId}/map`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    timeoutMs: LONG_REQUEST_TIMEOUT_MS,
  }));
  if (!res.ok) throw new Error(await parseApiError(res, "Plan mapping failed"));
  return res.json();
}

/** A persisted transfer plan as GET /transfer/plans/{id} returns it. */
export async function getTransferPlan(planId: string): Promise<{ plan: PlanView }> {
  const res = await planWriteResponse(() => apiFetch(`${API_BASE}/transfer/plans/${planId}`));
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to load transfer plan"));
  return res.json();
}

export type PreflightAcknowledgments = {
  compliance_acknowledged?: boolean;
  schema_drift_acknowledged?: boolean;
  fk_risk_acknowledged?: boolean;
  /** Operator approved the destination DDL Validate disclosed (e.g. a unique index). */
  ddl_changes_acknowledged?: boolean;
  acknowledgment_actor?: string;
  acknowledgment_reason?: string;
};

const PREFLIGHT_POLL_MS = 1500;
const PREFLIGHT_POLL_DEADLINE_MS = 10 * 60 * 1000;

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => {
    window.setTimeout(resolve, ms);
  });
}

/**
 * Transport / proxy failures are not recipe refusals. A 504 HTML body used to
 * become the fallback "Plan preflight failed" and Validate stayed Not run.
 */
export function isTransportFailure(message: string, status?: number): boolean {
  if (status === 502 || status === 504 || status === 0) return true;
  return /timed out|abort|504|502|network|failed to fetch|econnreset/i.test(message);
}

export function validateTransportMessage(
  message: string,
  rowCount?: number | null,
): string {
  // Studio estimates are `number | null`. Optional params are `undefined`.
  // Do not invent a row count from 0 / null / NaN.
  const n = typeof rowCount === "number" && Number.isFinite(rowCount) && rowCount > 0
    ? rowCount
    : 0;
  const rows = n > 0 ? ` while checking ${n.toLocaleString()} row(s)` : "";
  if (!isTransportFailure(message)) return message;
  return (
    `Validate did not finish${rows}. The control plane timed out or hung — `
    + `Re-run Validate. Run stays locked until the API returns a verdict.`
  );
}

/**
 * The run to keep polling when a newer Validate of the same plan replaced
 * this one (the user clicked Validate again): the newer run's id, else null.
 * "superseded" is not a failure — the newer run carries the verdict (D447).
 */
export function supersedingPreflightRun(data: {
  status?: string;
  superseded_by?: string;
}): string | null {
  if (data.status !== "superseded") return null;
  return data.superseded_by || "";
}

async function pollPlanPreflight(
  planId: string,
  firstRunId: string,
  onProgress?: (progress: {
    status?: string;
    elapsed_ms?: number;
    rows_scanned?: number;
    rows_estimate?: number;
    phase?: string;
  }) => void,
): Promise<Record<string, unknown>> {
  const deadline = Date.now() + PREFLIGHT_POLL_DEADLINE_MS;
  let lastError = "Validate is still running.";
  let runId = firstRunId;
  while (Date.now() < deadline) {
    await sleep(PREFLIGHT_POLL_MS);
    const res = await apiFetch(
      `${API_BASE}/transfer/plans/${planId}/preflight${runId ? `?run_id=${encodeURIComponent(runId)}` : ""}`,
      { timeoutMs: 20_000 },
    );
    if (res.status === 404) {
      lastError = "Validate run was not found — Re-run Validate.";
      continue;
    }
    if (res.status === 502 || res.status === 504) {
      lastError = await parseApiError(res, `Control plane timed out (HTTP ${res.status})`);
      continue;
    }
    if (!res.ok) throw new Error(await parseApiError(res, "Plan preflight failed"));
    const data = await res.json() as {
      status?: string;
      error?: string;
      passed?: boolean;
      run_id?: string;
      elapsed_ms?: number;
      rows_scanned?: number;
      rows_estimate?: number;
      phase?: string;
      superseded_by?: string;
    };
    const newer = supersedingPreflightRun(data);
    if (newer !== null) {
      // Follow the newer run ("" polls the plan's latest run).
      runId = newer;
      lastError = "Validate is still running.";
      continue;
    }
    if (data.status === "running" || data.status === "queued") {
      onProgress?.({
        status: data.status,
        elapsed_ms: data.elapsed_ms,
        rows_scanned: data.rows_scanned,
        rows_estimate: data.rows_estimate,
        phase: data.phase,
      });
      lastError = "Validate is still scanning the population.";
      continue;
    }
    if (data.status === "failed") {
      throw new Error(data.error || "Plan preflight failed");
    }
    return data;
  }
  throw new Error(
    `${lastError} Re-run Validate. Run stays locked until a verdict lands.`,
  );
}

export async function preflightTransferPlan(
  planId: string,
  acknowledgments: PreflightAcknowledgments = {},
  // The run shapes rows on the read, so the plan-scoped Validate — the call the
  // wizard actually makes — has to carry the approved recipe too, or the gates
  // score a source image the writer never sees.
  shapeRecipe?: ShapeRecipeWire,
  onProgress?: (progress: {
    status?: string;
    elapsed_ms?: number;
    rows_scanned?: number;
    rows_estimate?: number;
    phase?: string;
  }) => void,
  // The pinned Library recipe: Validate compiles this version against the
  // plan's source columns, the version Execute runs (D400).
  recipeBinding: RecipeBindingWire = {},
) {
  const res = await apiFetch(`${API_BASE}/transfer/plans/${planId}/preflight`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      compliance_acknowledged: acknowledgments.compliance_acknowledged ?? false,
      schema_drift_acknowledged: acknowledgments.schema_drift_acknowledged ?? false,
      fk_risk_acknowledged: acknowledgments.fk_risk_acknowledged ?? false,
      ddl_changes_acknowledged: acknowledgments.ddl_changes_acknowledged ?? false,
      acknowledgment_actor: acknowledgments.acknowledgment_actor ?? "",
      acknowledgment_reason: acknowledgments.acknowledgment_reason ?? "",
      shape_recipe: shapeRecipe ?? null,
      ...recipeBinding,
      async_run: true,
    }),
    timeoutMs: 45_000,
  });
  if (res.status === 202) {
    const started = await res.json() as { plan_id?: string; run_id?: string };
    return pollPlanPreflight(started.plan_id || planId, started.run_id || "", onProgress);
  }
  if (!res.ok) throw new Error(await parseApiError(res, "Plan preflight failed"));
  return res.json();
}

/**
 * Approve a plan revision. `expectedVersion` is the revision Validate checked
 * (its `mapping_version`): when another revision has become active since, the
 * API refuses with 409 and this throws PlanVersionConflictError instead of
 * approving something no gate has seen.
 */
export async function approveTransferPlan(
  planId: string,
  version?: number,
  options: { expectedVersion?: number | null } = {},
) {
  const params = new URLSearchParams();
  if (version != null) params.set("version", String(version));
  if (typeof options.expectedVersion === "number") params.set("expected_version", String(options.expectedVersion));
  const qs = params.toString() ? `?${params}` : "";
  const res = await planWriteResponse(() =>
    apiFetch(`${API_BASE}/transfer/plans/${planId}/approve${qs}`, { method: "POST" }),
  );
  if (!res.ok) throw new Error(await parseApiError(res, "Plan approval failed"));
  return res.json();
}

export async function updateTransferPlan(
  planId: string,
  payload: Record<string, unknown>,
) {
  const res = await apiFetch(`${API_BASE}/transfer/plans/${planId}`, {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    timeoutMs: LONG_REQUEST_TIMEOUT_MS,
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to update transfer plan"));
  return res.json();
}

/**
 * Save edited mappings as a new plan revision.
 *
 * `baseVersion` is the newest `revisions[].version` of the plan the editor
 * loaded (see headVersion). When the plan has gained a newer revision since,
 * the API refuses with 409 and this throws PlanVersionConflictError, so the
 * save never lands on top of work the user has not seen. Without it the save
 * is appended unconditionally (legacy behaviour).
 */
export async function syncTransferPlanMappings(
  planId: string,
  mappings: { source: string; target: string; confidence: number; reason?: string; transform?: string }[],
  options: { baseVersion?: number | null } = {},
): Promise<{ plan: PlanView }> {
  const payload: Record<string, unknown> = { mappings };
  if (typeof options.baseVersion === "number" && Number.isFinite(options.baseVersion)) {
    payload.base_version = options.baseVersion;
  }
  const res = await planWriteResponse(() => apiFetch(`${API_BASE}/transfer/plans/${planId}/mappings`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    timeoutMs: LONG_REQUEST_TIMEOUT_MS,
  }));
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to sync plan mappings"));
  return res.json();
}

export async function analyzeFileTransfer(
  file: File,
  options: {
    destKind?: string;
    destFormat?: string;
    destDatabase?: string;
    destTable?: string;
    destCollection?: string;
  } = {}
): Promise<TransferPlan> {
  const formData = new FormData();
  formData.append("file", file);
  formData.append("dest_kind", options.destKind || "database");
  formData.append("dest_format", options.destFormat || "mongodb");
  formData.append("dest_database", options.destDatabase || "test_db");
  if (options.destTable) formData.append("dest_table", options.destTable);
  if (options.destCollection) formData.append("dest_collection", options.destCollection);
  const res = await apiFetch(`${API_BASE}/transfer/analyze-file`, { method: "POST", body: formData, timeoutMs: LONG_REQUEST_TIMEOUT_MS });
  if (!res.ok) throw new Error("Analysis failed");
  return res.json();
}

export async function runUniversalTransfer(options: {
  file?: File;
  sourceKind?: string;
  sourceFormat?: string;
  sourceConnectorId?: string;
  sourceHost?: string;
  sourcePort?: number;
  sourceUsername?: string;
  sourcePassword?: string;
  sourceDatabase?: string;
  sourceSchema?: string;
  sourceTable?: string;
  sourceCollection?: string;
  sourceConnectionString?: string;
  sourceAuthSource?: string;
  destKind?: string;
  destFormat?: string;
  destDatabase?: string;
  destSchema?: string;
  destTable?: string;
  destCollection?: string;
  destConnectorId?: string;
  destHost?: string;
  destPort?: number;
  destUsername?: string;
  destPassword?: string;
  destConnectionString?: string;
  destOutputPath?: string;
  destWarehouse?: string;
  destAuthSource?: string;
  skipPreflight?: boolean;
  mappings?: { source: string; target: string; confidence: number; reason?: string }[];
  syncMode?: string;
  schemaPolicy?: string;
  validationMode?: string;
  /** CDC dest-owned watermark EOS. Default at_least_once. */
  deliveryGuarantee?: "at_least_once" | "exactly_once";
  backfillNewFields?: boolean;
  writeViaStaging?: boolean;
  /** Opt-in Tesseract OCR for scanned/image-only PDF sources. */
  enableOcr?: boolean;
  /** Destination writer options (vector embed fields, allow_append_only, …). */
  destExtra?: Record<string, unknown>;
  /** Source options (multi_subnet_failover, enable_ocr already separate, …). */
  sourceExtra?: Record<string, unknown>;
  streamContracts?: Record<string, unknown>[];
  planId?: string;
  /** The Map session the mapping was checked in (the plan id, or the id Map minted). */
  witnessSessionId?: string;
  priorityColumn?: string;
  priorityDirection?: "asc" | "desc";
  limit?: number;
  dateLocale?: string;
  numberLocale?: string;
  /** Client-supplied key; when omitted a fresh UUID is sent so HTTP retries converge. */
  idempotencyKey?: string;
  /** Validate→Execute ack trail — must match Studio Validate acknowledgments. */
  complianceAcknowledged?: boolean;
  schemaDriftAcknowledged?: boolean;
  fkRiskAcknowledged?: boolean;
  ddlChangesAcknowledged?: boolean;
  acknowledgmentActor?: string;
  acknowledgmentReason?: string;
  /** Phase C11 — 64-hex Decision Artifact content_hash from last green Validate. */
  approvedDecisionArtifactHash?: string;
  /** Map→DDL fingerprint stamped by the same Validate run. */
  approvedDdlIdentityHash?: string;
  /** Optional full artifact payload (content_hash must match approved hash). */
  decisionArtifact?: Record<string, unknown>;
  /** Bound data contract — same fail-closed SIGNED gate as scheduled runs. */
  contractId?: string;
  requireSignedContract?: boolean;
  /** The run must be reversible (g24_reversibility); also stamped from the plan policy. */
  requireReversibility?: boolean;
  /** Declared source read window (sheet, header row, skips, encoding, delimiter). */
  readOptions?: SourceReadOptions;
  /** Ordered row-local shaping applied on the read, before mapping. */
  shapeRecipe?: ShapeRecipeWire;
  /** Recipe identity Validate approved — a changed recipe is refused, not run. */
  approvedShapeRecipeHash?: string;
  /** Which Transform Library recipe produced the steps (provenance). */
  transformRecipeId?: string;
  transformRecipeVersion?: number;
  transformRecipeVersionMode?: "pin" | "follow";
  transformRecipeParams?: Record<string, unknown>;
  /** Row filter the read applies (a replayed schedule's); Validate approved it. */
  sourceFilter?: ScheduleRowFilter;
}) {
  const formData = new FormData();
  if (options.file) formData.append("file", options.file);
  formData.append("source_kind", options.sourceKind || "file");
  appendSourceFilterJson(formData, options.sourceFilter);
  if (options.sourceFormat) formData.append("source_format", options.sourceFormat);
  formData.append("dest_kind", options.destKind || "database");
  formData.append("dest_format", options.destFormat || "mongodb");
  formData.append("dest_database", options.destDatabase || "test_db");
  // Empty schema is OK — API normalize_schema fills dialect default (never force Postgres public).
  formData.append("dest_schema", options.destSchema || "");
  formData.append("sync_mode", options.syncMode || "full_refresh_append");
  formData.append("schema_policy", options.schemaPolicy || "manual_review");
  // Studio's policy is the operator's choice: manual review gates create-new DDL.
  formData.append("schema_policy_declared", "true");
  formData.append("validation_mode", options.validationMode || "strict");
  formData.append(
    "delivery_guarantee",
    options.deliveryGuarantee === "exactly_once" ? "exactly_once" : "at_least_once",
  );
  formData.append("backfill_new_fields", options.backfillNewFields === true ? "true" : "false");
  formData.append("write_via_staging", options.writeViaStaging === true ? "true" : "false");
  formData.append("enable_ocr", options.enableOcr === true ? "true" : "false");
  // The same window the preview was profiled through — a run that omits it
  // would read the active sheet and reconcile against rows nobody approved.
  const runReadOptions = readOptionsPayload(options.readOptions);
  if (runReadOptions) formData.append("read_options_json", runReadOptions);
  // The recipe the operator approved, and its identity. Execute re-applies this
  // recipe and refuses if the hash no longer matches what Validate scanned.
  // An approval names a recipe, so it travels only with the recipe it names: a
  // hash sent beside no recipe reads as "the approved recipe went missing" and
  // is refused — which would block the pass-through run this is.
  if (options.shapeRecipe?.steps?.length) {
    formData.append("shape_recipe_json", JSON.stringify(options.shapeRecipe));
    if (options.approvedShapeRecipeHash) {
      formData.append("approved_shape_recipe_hash", options.approvedShapeRecipeHash);
    }
    if (options.transformRecipeId) {
      formData.append("transform_recipe_id", options.transformRecipeId);
      formData.append("transform_recipe_version", String(options.transformRecipeVersion || 0));
      formData.append("transform_recipe_version_mode", options.transformRecipeVersionMode || "pin");
      if (options.transformRecipeParams && Object.keys(options.transformRecipeParams).length) {
        formData.append("transform_recipe_params_json", JSON.stringify(options.transformRecipeParams));
      }
    }
  }
  if (options.destExtra && Object.keys(options.destExtra).length) {
    formData.append("dest_extra_json", JSON.stringify(options.destExtra));
  }
  if (options.sourceExtra && Object.keys(options.sourceExtra).length) {
    formData.append("source_extra_json", JSON.stringify(options.sourceExtra));
    const storedId = String(options.sourceExtra.file_id || "").trim();
    if (storedId) formData.append("source_file_id", storedId);
  }
  if (options.priorityColumn) formData.append("priority_column", options.priorityColumn);
  if (options.priorityDirection) formData.append("priority_direction", options.priorityDirection);
  if (options.limit && options.limit > 0) formData.append("limit", String(options.limit));
  if (options.destTable) formData.append("dest_table", options.destTable);
  if (options.destCollection) formData.append("dest_collection", options.destCollection);
  formData.append("skip_preflight", options.skipPreflight === true ? "true" : "false");
  if (options.sourceConnectorId) formData.append("source_connector_id", options.sourceConnectorId);
  if (options.sourceHost) formData.append("source_host", options.sourceHost);
  if (options.sourcePort) formData.append("source_port", String(options.sourcePort));
  if (options.sourceUsername) formData.append("source_username", options.sourceUsername);
  if (options.sourcePassword) formData.append("source_password", options.sourcePassword);
  if (options.sourceDatabase) formData.append("source_database", options.sourceDatabase);
  if (options.sourceSchema) formData.append("source_schema", options.sourceSchema);
  if (options.sourceTable) formData.append("source_table", options.sourceTable);
  if (options.sourceCollection) formData.append("source_collection", options.sourceCollection);
  if (options.sourceConnectionString) formData.append("source_connection_string", options.sourceConnectionString);
  if (options.sourceAuthSource) formData.append("source_auth_source", options.sourceAuthSource);
  if (options.destConnectorId) formData.append("dest_connector_id", options.destConnectorId);
  if (options.destHost) formData.append("dest_host", options.destHost);
  if (options.destPort) formData.append("dest_port", String(options.destPort));
  if (options.destUsername) formData.append("dest_username", options.destUsername);
  if (options.destPassword) formData.append("dest_password", options.destPassword);
  if (options.destConnectionString) formData.append("dest_connection_string", options.destConnectionString);
  if (options.destOutputPath) formData.append("dest_output_path", options.destOutputPath);
  if (options.destWarehouse) formData.append("dest_warehouse", options.destWarehouse);
  if (options.destAuthSource) formData.append("dest_auth_source", options.destAuthSource);
  if (options.mappings?.length) {
    formData.append("mappings_json", JSON.stringify(options.mappings));
  }
  if (options.streamContracts?.length) {
    formData.append("stream_contracts_json", JSON.stringify(options.streamContracts));
  }
  if (options.planId) formData.append("plan_id", options.planId);
  if (options.witnessSessionId) formData.append("witness_session_id", options.witnessSessionId);
  if (options.contractId) formData.append("contract_id", options.contractId);
  if (options.requireReversibility) formData.append("require_reversibility", "true");
  formData.append(
    "require_signed_contract",
    options.requireSignedContract === true ? "true" : "false",
  );
  formData.append("date_locale", options.dateLocale || "");
  formData.append("number_locale", options.numberLocale || "");
  formData.append(
    "compliance_acknowledged",
    options.complianceAcknowledged === true ? "true" : "false",
  );
  formData.append(
    "schema_drift_acknowledged",
    options.schemaDriftAcknowledged === true ? "true" : "false",
  );
  formData.append(
    "fk_risk_acknowledged",
    options.fkRiskAcknowledged === true ? "true" : "false",
  );
  formData.append(
    "ddl_changes_acknowledged",
    options.ddlChangesAcknowledged === true ? "true" : "false",
  );
  if (options.acknowledgmentActor) {
    formData.append("acknowledgment_actor", options.acknowledgmentActor);
  }
  if (options.acknowledgmentReason) {
    formData.append("acknowledgment_reason", options.acknowledgmentReason);
  }
  const approvedHash = (options.approvedDecisionArtifactHash || "").trim();
  if (approvedHash) {
    formData.append("approved_decision_artifact_hash", approvedHash);
  }
  const approvedDdlHash = (options.approvedDdlIdentityHash || "").trim();
  if (approvedDdlHash) {
    formData.append("approved_ddl_identity_hash", approvedDdlHash);
  }
  if (options.decisionArtifact && Object.keys(options.decisionArtifact).length) {
    formData.append("decision_artifact_json", JSON.stringify(options.decisionArtifact));
  }
  // A fresh key per click still lets the server fingerprint catch a double-submit
  // of the same intent; the header itself makes HTTP-level retries of this call
  // converge on one job instead of starting a second writer.
  const idempotencyKey =
    options.idempotencyKey?.trim() ||
    (typeof crypto !== "undefined" && "randomUUID" in crypto
      ? crypto.randomUUID()
      : `df-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`);
  const res = await apiFetch(`${API_BASE}/transfer/run`, {
    method: "POST",
    body: formData,
    timeoutMs: LONG_REQUEST_TIMEOUT_MS,
    headers: { "Idempotency-Key": idempotencyKey },
  });
  const data = await res.json();
  if (res.status === 409) {
    return parseDuplicateTransfer(data);
  }
  if (!res.ok) {
    const detail = data.detail;
    const errMsg = typeof detail === "string"
      ? detail
      : detail?.error || detail?.message || JSON.stringify(detail) || "Transfer failed";
    return { success: false, error: errMsg };
  }
  return { success: true, async: data.async === true, ...data };
}

/** Shape of a 409 from the transfer engine when an equivalent run is already live. */
export type DuplicateTransferResponse = {
  success: false;
  error: "duplicate_transfer";
  duplicate: true;
  existing_job_id: string;
  existing_status: string;
  existing_created_at?: string;
  message: string;
};

/** Sync now / transfer confirm found a live equivalent writer. */
export class SyncAlreadyRunningError extends Error {
  readonly existingJobId: string;
  readonly existingStatus: string;
  readonly existingCreatedAt: string;

  constructor(parsed: DuplicateTransferResponse) {
    const id = parsed.existing_job_id || "unknown job";
    super(`Already running: ${id}`);
    this.name = "SyncAlreadyRunningError";
    this.existingJobId = parsed.existing_job_id;
    this.existingStatus = parsed.existing_status;
    this.existingCreatedAt = parsed.existing_created_at || "";
  }
}

function parseDuplicateTransfer(data: Record<string, unknown>): DuplicateTransferResponse {
  const detail = (data.detail && typeof data.detail === "object"
    ? data.detail
    : data) as Record<string, unknown>;
  const existing =
    String(detail.existing_job_id || data.existing_job_id || data.job_id || "").trim();
  const status = String(detail.existing_status || data.existing_status || "in progress").trim();
  const createdAt = String(
    detail.existing_created_at || data.existing_created_at || "",
  ).trim();
  const message = String(
    detail.message ||
      (typeof data.detail === "string" ? data.detail : "") ||
      data.error ||
      "An equivalent transfer is already running.",
  );
  return {
    success: false,
    error: "duplicate_transfer",
    duplicate: true,
    existing_job_id: existing,
    existing_status: status,
    existing_created_at: createdAt,
    message,
  };
}

/** JSON transfer execute (SDK / GitOps) — Form upload remains on runUniversalTransfer. */
export async function executeTransferJson(payload: {
  source: Record<string, unknown>;
  destination: Record<string, unknown>;
  mappings?: { source: string; target: string; confidence?: number }[];
  syncMode?: string;
  validationMode?: string;
  schemaPolicy?: string;
  deliveryGuarantee?: "at_least_once" | "exactly_once";
  skipPreflight?: boolean;
  asyncMode?: boolean;
  planId?: string;
  /** The Map session the mapping was checked in (the plan id, or the id Map minted). */
  witnessSessionId?: string;
  idempotencyKey?: string;
  complianceAcknowledged?: boolean;
  schemaDriftAcknowledged?: boolean;
  fkRiskAcknowledged?: boolean;
  ddlChangesAcknowledged?: boolean;
  acknowledgmentActor?: string;
  acknowledgmentReason?: string;
  approvedDecisionArtifactHash?: string;
  approvedDdlIdentityHash?: string;
  decisionArtifact?: Record<string, unknown>;
}) {
  const idempotencyKey =
    payload.idempotencyKey?.trim() ||
    (typeof crypto !== "undefined" && "randomUUID" in crypto
      ? crypto.randomUUID()
      : `df-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`);
  const res = await apiFetch(`${API_BASE}/transfer/execute`, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "Idempotency-Key": idempotencyKey,
    },
    body: JSON.stringify({
      source: payload.source,
      destination: payload.destination,
      mappings: payload.mappings || [],
      sync_mode: payload.syncMode || "full_refresh_append",
      validation_mode: payload.validationMode || "strict",
      schema_policy: payload.schemaPolicy || "manual_review",
      delivery_guarantee:
        payload.deliveryGuarantee === "exactly_once" ? "exactly_once" : "at_least_once",
      skip_preflight: payload.skipPreflight === true,
      async_mode: payload.asyncMode !== false,
      plan_id: payload.planId || undefined,
      witness_session_id: payload.witnessSessionId || undefined,
      compliance_acknowledged: payload.complianceAcknowledged === true,
      schema_drift_acknowledged: payload.schemaDriftAcknowledged === true,
      fk_risk_acknowledged: payload.fkRiskAcknowledged === true,
      ddl_changes_acknowledged: payload.ddlChangesAcknowledged === true,
      acknowledgment_actor: payload.acknowledgmentActor || undefined,
      acknowledgment_reason: payload.acknowledgmentReason || undefined,
      approved_decision_artifact_hash:
        (payload.approvedDecisionArtifactHash || "").trim() || undefined,
      approved_ddl_identity_hash:
        (payload.approvedDdlIdentityHash || "").trim() || undefined,
      decision_artifact: payload.decisionArtifact || undefined,
    }),
    timeoutMs: LONG_REQUEST_TIMEOUT_MS,
  });
  const data = await res.json();
  if (res.status === 409) {
    return parseDuplicateTransfer(data);
  }
  if (!res.ok) {
    const detail = data.detail;
    const errMsg = typeof detail === "string"
      ? detail
      : detail?.error || detail?.message || JSON.stringify(detail) || "Transfer failed";
    return { success: false, error: errMsg };
  }
  return { success: true, async: data.async === true, ...data };
}

/** @deprecated Use runUniversalTransfer — legacy /connectors/transfer route */
export async function transferFile(
  file: File,
  destinationDatabase: string,
  destinationCollection: string,
  options: {
    connectorId?: string;
    skipPreflight?: boolean;
    destType?: string;
    destHost?: string;
    destPort?: number;
    destSchema?: string;
    destUsername?: string;
    destPassword?: string;
    destConnectionString?: string;
    destWarehouse?: string;
    syncMode?: string;
    schemaPolicy?: string;
    validationMode?: string;
    backfillNewFields?: boolean;
    streamContracts?: Record<string, unknown>[];
    mappings?: { source: string; target: string; confidence: number; reason?: string }[];
  } = {}
) {
  const formData = new FormData();
  formData.append("file", file);
  formData.append("destination_database", destinationDatabase);
  formData.append("destination_collection", destinationCollection);
  formData.append("skip_preflight", options.skipPreflight === true ? "true" : "false");
  formData.append("dest_type", options.destType || "mongodb");
  formData.append("sync_mode", options.syncMode || "full_refresh_append");
  formData.append("schema_policy", options.schemaPolicy || "manual_review");
  // Studio's policy is the operator's choice: manual review gates create-new DDL.
  formData.append("schema_policy_declared", "true");
  formData.append("validation_mode", options.validationMode || "strict");
  formData.append("backfill_new_fields", options.backfillNewFields === true ? "true" : "false");
  if (options.connectorId) formData.append("connector_id", options.connectorId);
  if (options.destHost) formData.append("dest_host", options.destHost);
  if (options.destPort) formData.append("dest_port", String(options.destPort));
  if (options.destSchema) formData.append("dest_schema", options.destSchema);
  if (options.destUsername) formData.append("dest_username", options.destUsername);
  if (options.destPassword) formData.append("dest_password", options.destPassword);
  if (options.destConnectionString) formData.append("dest_connection_string", options.destConnectionString);
  if (options.destWarehouse) formData.append("dest_warehouse", options.destWarehouse);
  if (options.streamContracts?.length) {
    formData.append("stream_contracts_json", JSON.stringify(options.streamContracts));
  }
  if (options.mappings?.length) {
    formData.append("mappings_json", JSON.stringify(options.mappings));
  }
  const res = await apiFetch(`${API_BASE}/connectors/transfer`, { method: "POST", body: formData, timeoutMs: LONG_REQUEST_TIMEOUT_MS });
  const data = await res.json();
  if (!res.ok) {
    const detail = data.detail;
    const errMsg = typeof detail === "string"
      ? detail
      : detail?.error || detail?.message || JSON.stringify(detail) || "Transfer failed";
    return { success: false, error: errMsg, preflight: detail?.preflight };
  }
  return { success: true, async: data.async === true, ...data };
}

export async function fetchMcpLogs(limit = 50): Promise<Array<{
  id: string;
  time: string;
  tool: string;
  client: string;
  actor?: string | null;
  status: string;
  ms: number;
  error_type?: string | null;
  error_kind?: string | null;
}>> {
  const res = await apiFetch(`${API_BASE}/mcp/logs?limit=${limit}`);
  if (!res.ok) return [];
  const data = await res.json();
  return data.logs ?? [];
}

export async function purgeJobRetention(body: { dry_run: boolean; confirm_token?: string }): Promise<{
  would_remove?: number;
  removed?: number;
  cutoff: string;
  retention_days: number;
  confirm_token: string;
}> {
  const res = await apiFetch(`${API_BASE}/workspace/jobs/retention/purge`, { method: "POST", body: JSON.stringify(body) });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not purge old jobs"));
  return res.json();
}

/**
 * Deployment-wide settings (General, SSO, AI providers) are one document for
 * every workspace; only a platform admin changes them. Reads say so.
 */
export type PlatformEditability = {
  editable?: boolean;
  editable_reason?: string | null;
};

export async function fetchWorkspaceSettings(): Promise<PlatformEditability & {
  org_name: string;
  timezone: string;
  retention_days: number;
  retention_auto_purge?: boolean;
  studio_schema_browser?: boolean;
  studio_canvas?: boolean;
  verification_snapshot?: boolean;
  verification_snapshot_max_minutes?: number;
  updated_at?: string | null;
  updated_by?: string | null;
}> {
  const res = await apiFetch(`${API_BASE}/workspace/settings`);
  if (!res.ok) {
    // Never invent settings. A refusal or an outage has to reach the page as
    // itself: returning a plausible organisation name here showed a viewer a
    // Settings screen that was pure fiction.
    throw await apiErrorFrom(res, "Failed to load workspace settings");
  }
  return res.json();
}

export async function updateWorkspaceSettings(body: {
  org_name?: string;
  timezone?: string;
  retention_days?: number;
  retention_auto_purge?: boolean;
  studio_schema_browser?: boolean;
  studio_canvas?: boolean;
  verification_snapshot?: boolean;
  verification_snapshot_max_minutes?: number;
}): Promise<{
  org_name: string;
  timezone: string;
  retention_days: number;
  retention_auto_purge?: boolean;
  studio_schema_browser?: boolean;
  studio_canvas?: boolean;
  verification_snapshot?: boolean;
  verification_snapshot_max_minutes?: number;
}> {
  const res = await apiFetch(`${API_BASE}/workspace/settings`, {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) {
    throw await apiErrorFrom(res, "Failed to save workspace settings");
  }
  return res.json();
}

export type EffectiveIdentity = {
  email: string;
  name: string;
  platform_role: string;
  workspace_id: string;
  /** The API's landing workspace for this account: last used, else its own (D218). */
  default_workspace_id?: string;
  workspace_role: string;
  effective_role: string;
  permissions: string[];
  can_write_connectors: boolean;
  can_run_jobs: boolean;
  can_manage_schedules: boolean;
  can_manage_workspace: boolean;
  workspace_choice_ambiguous: boolean;
  must_change_password: boolean;
  auth_required: boolean;
  /** Two-factor standing; ``hold`` set = this session only reaches two-factor setup. */
  mfa?: {
    enrolled: boolean;
    required: boolean;
    hold: "mfa_enrollment_required" | "mfa_verification_required" | null;
    session_verified: boolean;
    via_sso: boolean;
    sso_exempt: boolean;
  };
};

/** Who the API says you are, and what it will let you do in this workspace. */
export async function fetchEffectiveIdentity(): Promise<EffectiveIdentity> {
  const res = await apiFetch(`${API_BASE}/auth/me`);
  if (!res.ok) throw await apiErrorFrom(res, "Failed to load your identity");
  return res.json();
}

export async function changeOwnPassword(currentPassword: string, newPassword: string): Promise<void> {
  const res = await apiFetch(`${API_BASE}/auth/change-password`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ current_password: currentPassword, new_password: newPassword }),
  });
  if (!res.ok) throw await apiErrorFrom(res, "Failed to change your password");
}

export async function fetchAuditEvents(limit = 50, level?: string): Promise<Array<{
  id: string;
  time: string;
  actor: string;
  /** Name + masked id for an API key / service account (R7). */
  actor_display?: string;
  action: string;
  resource: string;
  level: string;
  details?: Record<string, unknown>;
}>> {
  return (await fetchAuditEventPage(limit, level)).events;
}

/** Audit events plus whether the API masked key ids for this reader (QA browser 20). */
export async function fetchAuditEventPage(limit = 50, level?: string): Promise<{
  events: Awaited<ReturnType<typeof fetchAuditEvents>>;
  keyIdsMasked: boolean;
}> {
  const params = new URLSearchParams({ limit: String(limit) });
  if (level && level !== "all") params.set("level", level);
  const res = await apiFetch(`${API_BASE}/audit/events?${params}`);
  if (!res.ok) return { events: [], keyIdsMasked: true };
  const data = await res.json();
  return {
    events: data.events ?? [],
    keyIdsMasked: data.key_ids_masked === true || res.headers.get("X-Datawrap-Key-Ids-Masked") === "1",
  };
}

export type AuditExportFormat = "csv" | "json" | "ndjson" | "cef";

/** Server-side tenant-scoped audit download (not the last 100 table rows). */
export async function exportAuditLog(
  format: AuditExportFormat = "csv",
): Promise<{ blob: Blob; keyIdsMasked: boolean }> {
  const params = new URLSearchParams({ format, limit: "5000" });
  const res = await apiFetch(`${API_BASE}/audit/export?${params}`);
  if (!res.ok) throw new Error(await parseApiError(res, "Could not export audit log"));
  return { blob: await res.blob(), keyIdsMasked: res.headers.get("X-Datawrap-Key-Ids-Masked") === "1" };
}

export type AuditChainFinding = {
  kind: string;
  index: number;
  event_id: string;
  detail: string;
  cause?: string;
  workspace_id?: string | null;
};

export type AuditChainVerification = {
  /** null when nothing was walked (`status` says why). */
  verified: boolean | null;
  status?: "verified" | "findings" | "nothing_checked" | "store_unavailable";
  store?: "mongo" | "file";
  records_in_scope?: number;
  truncated_by_limit?: boolean;
  checked: number;
  chain_head: string | null;
  findings: AuditChainFinding[];
  retention_checkpoints: Array<{ removed_count: number; at: string }>;
  honesty: string;
  withheld_findings?: number;
  reanchored?: Array<{ event_id: string; kind: string; cause?: string; reanchored_at?: string; reanchored_by?: string }>;
  workspace_id?: string | null;
  scope?: "workspace" | "platform";
};

/** Re-walk the hash chain server-side and report any record that fails. */
export async function verifyAuditChain(limit = 5000): Promise<AuditChainVerification> {
  const params = new URLSearchParams({ limit: String(limit) });
  const res = await apiFetch(`${API_BASE}/audit/verify?${params}`);
  if (!res.ok) throw new Error(await parseApiError(res, "Could not verify the audit chain"));
  return res.json();
}

export type SsoType = "saml" | "oidc" | "azure_ad";

export type SsoConfig = {
  enabled: boolean;
  entity_id?: string;
  sso_url?: string;
  x509_cert?: string;
  email_attribute?: string;
  issuer?: string;
  client_id?: string;
  client_secret?: string;
  redirect_uri?: string;
  scopes?: string;
  tenant_id?: string;
  /** Sign-ins from these domains route to this IdP (`/auth/sso/route`). */
  email_domains?: string[];
  /** Write-only: remove the stored client secret (blank keeps it). */
  clear_client_secret?: boolean;
};

export function resolveApiBase(): string {
  if (API_BASE.startsWith("http")) return API_BASE.replace(/\/$/, "");
  return `${window.location.origin}${API_BASE}`.replace(/\/$/, "");
}

export function ssoStartUrl(type: SsoType): string {
  return `${resolveApiBase()}/auth/sso/${type}/start`;
}

export async function fetchSsoSettings(): Promise<PlatformEditability & { providers: Record<SsoType, SsoConfig> }> {
  const res = await apiFetch(`${API_BASE}/workspace/sso`);
  if (!res.ok) throw new Error("Failed to load SSO settings");
  return res.json();
}

export async function fetchSsoConfigs(): Promise<Record<SsoType, SsoConfig>> {
  return (await fetchSsoSettings()).providers;
}

export async function updateSsoConfig(type: SsoType, body: Partial<SsoConfig>): Promise<{ config: SsoConfig; validation: { ok: boolean; message: string; missing_fields: string[] } }> {
  const res = await apiFetch(`${API_BASE}/workspace/sso/${type}`, {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to save SSO settings"));
  return res.json();
}

export async function testSsoConfig(type: SsoType): Promise<{ ok: boolean; message: string; missing_fields: string[] }> {
  const res = await apiFetch(`${API_BASE}/workspace/sso/${type}/test`, { method: "POST" });
  if (!res.ok) throw new Error(await parseApiError(res, "SSO test failed"));
  return res.json();
}

export async function fetchSsoProviders(): Promise<Array<{ type: SsoType; label: string; login_path: string }>> {
  const res = await fetch(`${resolveApiBase()}/auth/sso/providers`);
  if (!res.ok) return [];
  const data = await res.json();
  return data.providers ?? [];
}

export async function fetchAiProviderSettings(): Promise<Record<string, {
  enabled: boolean;
  api_key: string;
  model: string;
  base_url?: string;
  configured: boolean;
}>> {
  const res = await apiFetch(`${API_BASE}/workspace/ai-providers`);
  if (!res.ok) throw new Error("Failed to load AI provider settings");
  const data = await res.json();
  return data.providers;
}

export async function updateAiProviderSettings(provider: string, body: {
  enabled?: boolean;
  api_key?: string;
  model?: string;
  base_url?: string;
}): Promise<Record<string, unknown>> {
  const res = await apiFetch(`${API_BASE}/workspace/ai-providers/${provider}`, {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to save AI provider settings"));
  return res.json();
}

export type PilotEngineChoice = "auto" | "local" | "hybrid" | "cloud";

export type PilotEngineStatus = PlatformEditability & {
  preference: PilotEngineChoice;
  engine: string;
  source: string;
  reason: string;
  configured_providers: string[];
};

export async function removeAiProviderKey(provider: string): Promise<Record<string, unknown>> {
  const res = await apiFetch(`${API_BASE}/workspace/ai-providers/${provider}/key`, { method: "DELETE" });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to remove the saved key"));
  return res.json();
}

export async function testAiProviderKey(provider: string): Promise<{
  ok: boolean;
  provider: string;
  error: string;
  base_url?: string;
  models?: string[];
  capabilities: ModelCapabilities;
}> {
  const res = await apiFetch(`${API_BASE}/workspace/ai-providers/${provider}/test`, { method: "POST" });
  if (!res.ok) throw new Error(await parseApiError(res, "Provider key test failed"));
  return res.json();
}

export async function fetchPilotEngineStatus(): Promise<PilotEngineStatus> {
  const res = await apiFetch(`${API_BASE}/workspace/pilot-engine`);
  if (!res.ok) throw new Error("Failed to load Pilot engine setting");
  return res.json();
}

export async function updatePilotEngine(engine: PilotEngineChoice): Promise<PilotEngineStatus> {
  const res = await apiFetch(`${API_BASE}/workspace/pilot-engine`, {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ engine }),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to save Pilot engine setting"));
  return res.json();
}

export type WorkspaceApiKeyRole = "viewer" | "operator" | "editor" | "admin";

export type WorkspaceApiKeyLifetime = "7d" | "30d" | "60d" | "90d" | "365d" | "never";

export type AuditRetentionPurgeResult = {
  removed: number;
  would_remove?: number;
  oldest_kept_time: string | null;
  legal_hold: boolean;
  retention_days: number | null;
  dry_run: boolean;
};

export type WorkspaceApiKey = {
  id: string;
  name: string;
  prefix: string;
  kind?: string;
  role?: WorkspaceApiKeyRole | string;
  created_at?: string;
  created_by?: string;
  last_used_at?: string | null;
  expires_at?: string | null;
  lifetime?: WorkspaceApiKeyLifetime | string;
  expired?: boolean;
  /** What the key can reach, computed by the API (D219). */
  access?: "platform" | "workspace" | string;
  access_label?: string;
};

export async function fetchWorkspaceApiKeys(): Promise<WorkspaceApiKey[]> {
  const res = await apiFetch(`${API_BASE}/workspace/api-keys`);
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to list API keys"));
  const data = await res.json();
  return data.keys ?? [];
}

export async function createWorkspaceApiKey(
  name: string,
  role: WorkspaceApiKeyRole = "editor",
  expiresIn: WorkspaceApiKeyLifetime = "90d",
): Promise<WorkspaceApiKey & { key: string }> {
  const res = await apiFetch(`${API_BASE}/workspace/api-keys`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ name, role, expires_in: expiresIn }),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to create API key"));
  return res.json();
}

export async function revokeWorkspaceApiKey(keyId: string): Promise<void> {
  const res = await apiFetch(`${API_BASE}/workspace/api-keys/${keyId}`, { method: "DELETE" });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to revoke API key"));
}

export type ServiceAccount = WorkspaceApiKey & {
  scopes?: string[];
  kind: "service_account" | "scim" | string;
};

export type ServiceAccountWithSecret = ServiceAccount & { key: string };

export async function fetchServiceAccounts(): Promise<ServiceAccount[]> {
  const res = await apiFetch(`${API_BASE}/iam/service-accounts`);
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to list service accounts"));
  return res.json();
}

export async function createServiceAccount(input: {
  name: string;
  role: WorkspaceApiKeyRole;
  scopes: string[];
  expires_in: WorkspaceApiKeyLifetime;
}): Promise<ServiceAccountWithSecret> {
  const res = await apiFetch(`${API_BASE}/iam/service-accounts`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(input),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to create service account"));
  return res.json();
}

export async function revokeServiceAccount(id: string): Promise<void> {
  const res = await apiFetch(`${API_BASE}/iam/service-accounts/${encodeURIComponent(id)}`, {
    method: "DELETE",
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to revoke service account"));
}

export async function rotateApiKey(
  id: string,
  overlapSeconds: number,
): Promise<ServiceAccountWithSecret> {
  const res = await apiFetch(`${API_BASE}/iam/api-keys/${encodeURIComponent(id)}/rotate`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ overlap_seconds: overlapSeconds }),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to rotate API key"));
  return res.json();
}

export async function createScimToken(input: {
  name: string;
  expires_in: WorkspaceApiKeyLifetime;
}): Promise<ServiceAccountWithSecret> {
  const res = await apiFetch(`${API_BASE}/iam/scim-token`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(input),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to create SCIM token"));
  return res.json();
}

export type ScimGroupMapping = { workspace_id: string; role: string };
export type ScimGroupMappings = Record<string, ScimGroupMapping>;

export async function fetchScimGroupMappings(): Promise<{ mappings: ScimGroupMappings }> {
  const res = await apiFetch(`${API_BASE}/iam/scim/group-mappings`);
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to load SCIM group mappings"));
  return res.json();
}

export async function saveScimGroupMappings(
  mappings: ScimGroupMappings,
): Promise<{ mappings: ScimGroupMappings }> {
  const res = await apiFetch(`${API_BASE}/iam/scim/group-mappings`, {
    method: "PUT",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ mappings }),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to save SCIM group mappings"));
  return res.json();
}

export async function purgeAuditRetention(dryRun: boolean): Promise<AuditRetentionPurgeResult> {
  const params = new URLSearchParams({ dry_run: String(dryRun) });
  const res = await apiFetch(`${API_BASE}/audit/retention/purge?${params}`, { method: "POST" });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to purge audit retention"));
  return res.json();
}

export type WorkspaceRole = "admin" | "editor" | "viewer";

export type Workspace = {
  id: string;
  name: string;
  created_at: string;
  created_by: string;
  member_count?: number;
};

export type WorkspaceView = {
  id: string;
  name: string;
  kind?: string;
  legacy_jobs?: number | null;
};

export type WorkspaceMember = {
  workspace_id: string;
  email: string;
  role: WorkspaceRole;
  added_at: string;
  added_by: string;
  /** Whether this email can actually sign in, and how the account was provisioned. */
  has_account?: boolean;
  account_status?: "active" | "disabled" | "provisioned" | "no_account";
  name?: string;
};

export type PlatformUser = {
  email: string;
  name: string;
  role: "admin" | "member";
  status: "active" | "disabled";
  created_at: string;
  created_by: string;
  updated_at: string;
  last_login_at: string | null;
  must_change_password: boolean;
  workspaces?: { workspace_id: string; role: WorkspaceRole }[];
};

export async function fetchWorkspaces(): Promise<{
  workspaces: Workspace[];
  platformAdmin: boolean;
  actor: string;
  /** Where this account lands when the browser names no workspace (D218). */
  defaultWorkspaceId: string;
  /** A platform admin's All-workspaces / Unassigned views; [] for anyone else (D218). */
  views: WorkspaceView[];
}> {
  const res = await apiFetch(`${API_BASE}/team/workspaces`);
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to load workspaces"));
  const data = await res.json();
  return {
    workspaces: data.workspaces ?? [],
    platformAdmin: !!data.platform_admin,
    actor: data.actor ?? "",
    defaultWorkspaceId: typeof data.default_workspace_id === "string" ? data.default_workspace_id : "",
    views: Array.isArray(data.views) ? data.views : [],
  };
}

export async function createWorkspace(name: string): Promise<Workspace> {
  const res = await apiFetch(`${API_BASE}/team/workspaces`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ name }),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to create workspace"));
  return (await res.json()).workspace;
}

export async function renameWorkspace(workspaceId: string, name: string): Promise<Workspace> {
  const res = await apiFetch(`${API_BASE}/team/workspaces/${workspaceId}`, {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ name }),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to rename workspace"));
  return (await res.json()).workspace;
}

/** What deleting a workspace would remove (nothing is changed). */
export type WorkspaceDeletePreview = Record<string, number | boolean | string | string[] | null> & {
  retained?: string[];
  active_jobs?: number;
};

export async function previewWorkspaceDelete(workspaceId: string): Promise<WorkspaceDeletePreview> {
  const res = await apiFetch(`${API_BASE}/team/workspaces/${workspaceId}?dry_run=true`, { method: "DELETE" });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to preview the workspace delete"));
  return res.json();
}

/**
 * Irreversible: the API removes the workspace's connectors, schedules, jobs,
 * uploads and keys. It requires the workspace name typed back (`confirm`); a
 * `reason` is recorded with it. Preview first with {@link previewWorkspaceDelete}.
 */
export async function deleteWorkspace(
  workspaceId: string,
  confirmation: { confirm: string; reason?: string },
): Promise<void> {
  const params = new URLSearchParams();
  params.set("confirm", confirmation.confirm);
  if (confirmation.reason) params.set("reason", confirmation.reason);
  const res = await apiFetch(`${API_BASE}/team/workspaces/${workspaceId}?${params.toString()}`, { method: "DELETE" });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to delete workspace"));
}

export async function fetchWorkspaceMembers(workspaceId: string): Promise<WorkspaceMember[]> {
  const res = await apiFetch(`${API_BASE}/team/workspaces/${workspaceId}/members`);
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to load members"));
  const data = await res.json();
  return data.members ?? [];
}

export async function addWorkspaceMember(
  workspaceId: string,
  email: string,
  role: string,
  options: { createAccount?: boolean; name?: string } = {},
): Promise<{ membership: WorkspaceMember; hasAccount: boolean; temporaryPassword: string | null }> {
  const res = await apiFetch(`${API_BASE}/team/workspaces/${workspaceId}/members`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ email, role, create_account: !!options.createAccount, name: options.name ?? "" }),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to add member"));
  const data = await res.json();
  return { membership: data.membership, hasAccount: !!data.has_account, temporaryPassword: data.temporary_password ?? null };
}

export interface WorkspaceInvite {
  id: string;
  workspace_id: string;
  email: string;
  name: string;
  role: WorkspaceRole;
  status: "pending" | "expired" | "accepted" | "revoked";
  invited_by: string;
  invited_by_name: string;
  created_at: string;
  last_sent_at: string;
  expires_at: string;
  sent_count: number;
}

export async function fetchWorkspaceInvites(workspaceId: string): Promise<WorkspaceInvite[]> {
  const res = await apiFetch(`${API_BASE}/team/workspaces/${workspaceId}/invites`);
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to load invitations"));
  return (await res.json()).invites ?? [];
}

/** Email a single-use link to join the workspace; nothing is granted until it is accepted. */
export async function sendWorkspaceInvite(
  workspaceId: string,
  email: string,
  role: WorkspaceRole,
  name = "",
): Promise<WorkspaceInvite> {
  const res = await apiFetch(`${API_BASE}/team/workspaces/${workspaceId}/invites`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ email, role, name }),
  });
  if (!res.ok) {
    let code = "";
    try {
      code = String((await res.clone().json())?.error?.code ?? "");
    } catch {
      /* not JSON */
    }
    const err = new Error(await parseApiError(res, "Failed to send invitation")) as Error & { code?: string };
    err.code = code;
    throw err;
  }
  return (await res.json()).invite as WorkspaceInvite;
}

/** Re-send with a fresh link; the previous link stops working. */
export async function resendWorkspaceInvite(workspaceId: string, inviteId: string): Promise<WorkspaceInvite> {
  const res = await apiFetch(
    `${API_BASE}/team/workspaces/${workspaceId}/invites/${encodeURIComponent(inviteId)}/resend`,
    { method: "POST" },
  );
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to resend invitation"));
  return (await res.json()).invite as WorkspaceInvite;
}

export async function revokeWorkspaceInvite(workspaceId: string, inviteId: string): Promise<void> {
  const res = await apiFetch(
    `${API_BASE}/team/workspaces/${workspaceId}/invites/${encodeURIComponent(inviteId)}`,
    { method: "DELETE" },
  );
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to revoke invitation"));
}

export async function updateWorkspaceMemberRole(
  workspaceId: string,
  email: string,
  role: string,
): Promise<WorkspaceMember> {
  const res = await apiFetch(`${API_BASE}/team/workspaces/${workspaceId}/members/${encodeURIComponent(email)}`, {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ role }),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to change role"));
  const data = await res.json();
  return data.membership as WorkspaceMember;
}

export async function removeWorkspaceMember(workspaceId: string, email: string): Promise<void> {
  const res = await apiFetch(`${API_BASE}/team/workspaces/${workspaceId}/members/${encodeURIComponent(email)}`, { method: "DELETE" });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to remove member"));
}

export async function fetchPlatformUsers(): Promise<PlatformUser[]> {
  const res = await apiFetch(`${API_BASE}/team/users`);
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to load accounts"));
  return (await res.json()).users ?? [];
}

export async function createPlatformUser(input: {
  email: string;
  name?: string;
  platformRole?: "admin" | "member";
  password?: string;
  workspaceId?: string;
  workspaceRole?: WorkspaceRole;
}): Promise<{ user: PlatformUser; temporaryPassword: string | null }> {
  const res = await apiFetch(`${API_BASE}/team/users`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      email: input.email,
      name: input.name ?? "",
      platform_role: input.platformRole ?? "member",
      password: input.password ? input.password : null,
      workspace_id: input.workspaceId ?? "",
      workspace_role: input.workspaceRole ?? "viewer",
    }),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to create account"));
  const data = await res.json();
  return { user: data.user, temporaryPassword: data.temporary_password ?? null };
}

export async function updatePlatformUser(
  email: string,
  patch: { name?: string; platformRole?: "admin" | "member"; status?: "active" | "disabled" },
): Promise<PlatformUser> {
  const res = await apiFetch(`${API_BASE}/team/users/${encodeURIComponent(email)}`, {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ name: patch.name, platform_role: patch.platformRole, status: patch.status }),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to update account"));
  return (await res.json()).user;
}

export async function resetPlatformUserPassword(email: string): Promise<string | null> {
  const res = await apiFetch(`${API_BASE}/team/users/${encodeURIComponent(email)}/reset-password`, { method: "POST" });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to reset password"));
  return (await res.json()).temporary_password ?? null;
}

export async function deletePlatformUser(email: string): Promise<void> {
  const res = await apiFetch(`${API_BASE}/team/users/${encodeURIComponent(email)}`, { method: "DELETE" });
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to delete account"));
}

export interface SignupMetrics {
  pending_signups: number;
  active_challenges: number;
  email_quota: { backend: string; day_used: number; day_limit: number; month_used?: number; month_limit?: number };
}

/** Admin-only signup-surface metrics; absent entirely when the flag is off. */
export async function fetchSignupMetrics(): Promise<SignupMetrics | null> {
  const res = await apiFetch(`${API_BASE}/auth/admin/signup-metrics`, { timeoutMs: 8000 });
  if (!res.ok) return null;
  return (await res.json()) as SignupMetrics;
}

export interface LoginSession {
  token: string;
  expires_at: number;
  user: { email: string; name: string; role: string };
  must_change_password?: boolean;
}

/** 202 from /auth/login: the password matched an account with two-factor on. */
export interface LoginMfaChallenge {
  mfa_required: true;
  challenge: string;
  challenge_expires_at: number;
  methods: string[];
}

export async function loginWorkspace(email: string, password: string): Promise<LoginSession | LoginMfaChallenge> {
  const res = await apiFetch(`${API_BASE}/auth/login`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ email, password }),
  });
  if (!res.ok) {
    // Carry the status: a refused password (401) and an unreachable control
    // plane are different facts, and the sign-in screen cannot tell them apart
    // from message text alone. When the route uses the {error:{code}} envelope
    // (flag-on signup surface), surface the code + challenge_id so the UI can
    // route a 403 email_unverified straight into code entry.
    const body = (await res.json().catch(() => ({}))) as Record<string, unknown>;
    const env = (body?.error ?? {}) as Record<string, unknown>;
    const message =
      (typeof env.message === "string" && env.message) ||
      (typeof body?.detail === "string" && body.detail) ||
      "Sign-in failed";
    throw new ApiError(
      message,
      res.status,
      "",
      "",
      typeof env.code === "string" ? env.code : "",
      typeof body?.challenge_id === "string" ? body.challenge_id : "",
    );
  }
  return res.json();
}

export interface QueryResult {
  columns: string[];
  rows: Record<string, unknown>[];
  column_schema: Record<string, string>;
  row_count: number;
  truncated: boolean;
  /** Server-measured execution time. Absent on older API builds. */
  duration_ms?: number;
  /**
   * Provenance of `column_schema`. Result-set types are inferred from the
   * returned values, never read from source DDL — the console must not
   * present the first as the second.
   */
  column_type_source?: string;
}

export interface QuerySchemaColumnInfo {
  name: string;
  type: string;
  /** null/undefined = the catalog did not say; never assume nullable. */
  nullable?: boolean | null;
  primary_key?: boolean;
}

export interface QuerySchemaObjectInfo {
  name: string;
  type: string;
  schema_name?: string;
  columns: QuerySchemaColumnInfo[];
  row_estimate?: number;
}

export interface QuerySchemaResult {
  connected: boolean;
  connector_type?: string;
  database?: string;
  objects: QuerySchemaObjectInfo[];
  message?: string;
  warnings?: string[];
  type_source?: string;
  objects_truncated?: boolean;
  /** Every matching object the engine counted; ``objects`` may be a page of them. */
  objects_total?: number | null;
}

export interface QueryCatalogNodeInfo {
  kind: "database" | "schema" | string;
  name: string;
  children?: QueryCatalogNodeInfo[];
}

export interface QuerySchemasResult {
  connected: boolean;
  connector_type?: string;
  database?: string;
  schema_name?: string;
  nodes: QueryCatalogNodeInfo[];
  listed_live: boolean;
  message?: string;
}

export interface QueryExportResult {
  success: boolean;
  filename?: string;
  download_url?: string;
  path?: string;
  row_count?: number;
  format?: string;
  error?: string;
  truncated?: boolean;
  population_note?: string;
}

/** Shared Run + Export fields. Bind params must travel on both. */
export type QueryPlaygroundRequest = {
  connector_id: string;
  query: string;
  database?: string;
  collection?: string;
  limit?: number;
  /**
   * Named bind parameters for `:name` placeholders. These stay bound values
   * on the server — they are never interpolated into the SQL text.
   */
  params?: Record<string, unknown>;
};

/**
 * A refused or failed Query run. `copy` is the API's taxonomy envelope (title,
 * message, one next action, support reference) when the response carried one,
 * so the page can render it as designed copy instead of re-reading the text.
 */
export class QueryRunError extends ApiError {
  readonly copy: ErrorCopy | null;

  constructor(message: string, status: number, code: string, copy: ErrorCopy | null) {
    super(message, status, "", "", code);
    this.name = "QueryRunError";
    this.copy = copy;
  }
}

export async function executeQuery(
  payload: QueryPlaygroundRequest,
  init: { signal?: AbortSignal } = {},
): Promise<QueryResult> {
  const res = await apiFetch(`${API_BASE}/query/execute`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    timeoutMs: LONG_REQUEST_TIMEOUT_MS,
    signal: init.signal,
  });
  if (!res.ok) {
    const { detail, code } = await readApiRefusal(res, "Query failed");
    let copy: ErrorCopy | null = null;
    try {
      copy = readErrorEnvelope(await res.clone().json());
    } catch {
      /* no JSON body: the detail text is all there is */
    }
    const message = res.status === 400
      ? detail || "Query rejected — use a safe read-only SQL / Mongo filter"
      : detail;
    throw new QueryRunError(message, res.status, code, copy);
  }
  return res.json();
}

export async function exportQuery(
  payload: QueryPlaygroundRequest & {
    format: string;
    output_path?: string;
    destination_connector_id?: string;
    destination?: string;
    sync_mode?: string;
    conflict_columns?: string[];
    /** File export streams every row. The preview ``limit`` is not applied. */
    full_population?: boolean;
    /**
     * CSV/TSV file export (G7): "prefix" (the API default) defuses text cells and
     * header names a spreadsheet would run as a formula; "off" writes exact values.
     */
    formula_protection?: "prefix" | "off";
    /** TSV file export NULL marker (G7-F3): "empty" (default) or "\\N". Refused for other formats. */
    tsv_null?: "empty" | "\\N";
  },
): Promise<QueryExportResult> {
  const res = await apiFetch(`${API_BASE}/query/export`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Export failed"));
  return res.json();
}

/**
 * List queryable objects for a connector, and columns for one named object.
 *
 * Two-phase by design: omit `object_name` to list objects, then pass it to
 * expand that object's columns. Fetching every table's columns up front is
 * what makes schema browsers unusable on large estates.
 */
export async function fetchQuerySchema(payload: {
  connector_id: string;
  database?: string;
  schema_name?: string;
  object_name?: string;
  /** Only objects whose name contains this text (case-insensitive), across the whole schema. */
  search?: string;
}): Promise<QuerySchemaResult> {
  const res = await apiFetch(`${API_BASE}/query/schema`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    timeoutMs: LONG_REQUEST_TIMEOUT_MS,
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Schema introspection failed"));
  return res.json();
}

/** Databases and schemas the connector can name. Objects stay on `/query/schema`. */
export async function fetchQuerySchemas(payload: {
  connector_id: string;
  database?: string;
  schema_name?: string;
}): Promise<QuerySchemasResult> {
  const res = await apiFetch(`${API_BASE}/query/schemas`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    timeoutMs: LONG_REQUEST_TIMEOUT_MS,
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Schema catalog failed"));
  return res.json();
}

export interface QuarantineInfo {
  job_id: string;
  rejected_rows: number;
  issue_count?: number;
  /** Distinct source rows carrying a finding of their own. */
  finding_rows?: number;
  /** Rows the refused (atomic) write unit rolled back without a finding. */
  rows_rolled_back?: number;
  /** Rows the refused write unit counted, findings plus rollbacks. */
  rows_refused_unit?: number;
  /** Reject total that no retrievable finding or named rollback explains. */
  rows_unaccounted?: number;
  /** Server-side reason replay cannot safely reconstruct all eligible source rows. */
  replay_block_reason?: string | null;
  /** Destination DLQ table durability — independent of the control plane. */
  dest_dlq_durable?: boolean | null;
  open_count?: number;
  /** write = load-time rejects; preflight = Validate/Run integrity findings */
  source?: "write" | "preflight" | "none" | string;
  quarantine: {
    /** Source row number; a transform divert carries the diverted record here. */
    row?: number | Record<string, unknown>;
    source_row_index?: number;
    column?: string;
    target?: string;
    value?: string | null;
    reason?: string;
    policy?: string;
    values?: Record<string, string | null>;
    chars?: string[];
    suggested_transform?: string;
    suggested_fix?: string;
    suggested_target_type?: string;
    _df_qid?: string;
    retry_status?: string;
  }[];
  /** Destination-side DLQ table (`{table}_df_quarantine`) when written. */
  dest_dlq?: {
    table?: string | null;
    rows_written?: number | null;
    open_rows?: number | null;
    ok?: boolean | null;
    skipped?: boolean | null;
    reason?: string | null;
    error?: string | null;
    supported?: boolean | null;
  };
  /**
   * Whether the control-plane JSONL DLQ was durably written. ``false`` means
   * the rows are listed in memory only — Replay would find nothing to rewrite.
   * ``null``/omitted means an older job that pre-dates the flag.
   */
  quarantine_durable?: boolean | null;
  quarantine_dlq_error?: string | null;
  /** Dual Run sibling: remediations until open_count hits zero. closed ≠ migration_proven. */
  quarantine_closure?: {
    verdict?: string;
    open_count?: number;
    promoted_count?: number;
    failed_count?: number;
    durable_count?: number;
    next_action?: string;
    note?: string;
    migration_proven?: boolean;
  };
}

export async function fetchJobQuarantine(jobId: string): Promise<QuarantineInfo> {
  const res = await apiFetch(`${API_BASE}/connectors/jobs/${jobId}/quarantine`);
  if (!res.ok) throw new Error(await parseApiError(res, "Could not load quarantine"));
  return res.json();
}

export async function exportJobQuarantine(jobId: string): Promise<{ success: boolean; row_count?: number; download_url?: string; filename?: string }> {
  const res = await apiFetch(`${API_BASE}/connectors/jobs/${jobId}/quarantine/export`, { method: "POST" });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not export quarantine"));
  return res.json();
}

/**
 * Signed download of a job's file export (`GET /jobs/{id}/export/download`).
 * Bucket exports answer with a presigned URL of at most 15 minutes and the
 * SHA-256 Gate-8 bound to the object; 410 means the export expired.
 */
export async function fetchJobExportDownload(jobId: string): Promise<JobExportDownload> {
  const res = await apiFetch(`${API_BASE}/jobs/${encodeURIComponent(jobId)}/export/download`);
  if (!res.ok) {
    throw exportDownloadError(res.status, await parseApiError(res, "Could not prepare the export download"));
  }
  return res.json();
}

/**
 * Start a job export download in the browser. A presigned bucket URL is opened
 * directly (it carries no API credentials); a self-hosted export is fetched
 * with the session and saved as a Blob.
 */
export async function downloadJobExport(jobId: string): Promise<JobExportDownload> {
  const info = await fetchJobExportDownload(jobId);
  const anchor = document.createElement("a");
  anchor.rel = "noopener";
  if (info.storage === "object_store") {
    anchor.href = info.url;
    anchor.click();
    return info;
  }
  const fileRes = await apiFetch(resolveApiAssetUrl(info.url));
  if (!fileRes.ok) throw new Error(await parseApiError(fileRes, "Could not download the export"));
  const href = URL.createObjectURL(await fileRes.blob());
  anchor.href = href;
  anchor.download = info.filename || "export";
  anchor.click();
  window.setTimeout(() => URL.revokeObjectURL(href), 0);
  return info;
}

/**
 * Save a file the API serves behind sign-in (UX-2). A plain ``<a href>`` to
 * ``/api/v1/transfer/download/...`` carries no bearer token and answered 401;
 * this fetches with the session and saves the Blob. A presigned bucket URL
 * (another origin, credentials in its query) is opened as a link instead.
 */
export async function downloadExportFile(url: string, filename: string): Promise<void> {
  if (!url) throw new Error("This export has no file to download.");
  if (!exportUrlNeedsSession(url, API_BASE)) {
    const anchor = document.createElement("a");
    anchor.href = url;
    anchor.rel = "noopener";
    anchor.download = filename || "";
    document.body.appendChild(anchor);
    anchor.click();
    anchor.remove();
    return;
  }
  const res = await apiFetch(resolveApiAssetUrl(url), { timeoutMs: 0 });
  if (!res.ok) {
    throw exportDownloadError(res.status, await parseApiError(res, "Could not download the export"));
  }
  downloadBlob(filename || "export", await res.blob());
}

/** Resolve API-relative download paths (e.g. /api/v1/transfer/download/x.csv) to an absolute URL. */
export function resolveApiAssetUrl(pathOrUrl: string): string {
  if (!pathOrUrl) return "";
  if (/^https?:\/\//i.test(pathOrUrl)) return pathOrUrl;
  if (pathOrUrl.startsWith("/api/")) {
    if (API_BASE.startsWith("http")) {
      const origin = API_BASE.replace(/\/api\/v1\/?$/, "");
      return `${origin}${pathOrUrl}`;
    }
    return `${window.location.origin}${pathOrUrl}`;
  }
  const base = resolveApiBase().replace(/\/$/, "");
  return `${base}/${pathOrUrl.replace(/^\//, "")}`;
}

/**
 * Download quarantine CSV as a browser Blob.
 * Prefers an authenticated fetch of the export file (fixes "file wasn't available on site"
 * when the web app and API are on different origins). Falls back to client-built CSV.
 */
export async function downloadJobQuarantineCsv(
  jobId: string,
  fallbackRows?: QuarantineInfo["quarantine"],
): Promise<{ filename: string; row_count: number; blob: Blob }> {
  // Every cell quoted (the report's layout) and, as the server's quarantine CSV does
  // (csv_safety.neutralize_formula_cell), formula-looking cells defused — Excel
  // evaluates a quoted "=..." too (G7-F2).
  const escape = (v: unknown) => `"${neutralizeFormulaCell(v).replace(/"/g, '""')}"`;
  const toCsv = (rows: QuarantineInfo["quarantine"]) => {
    const lines = ["row,column,target,value,reason,policy,suggested_transform,suggested_fix,suggested_target_type"];
    const mark = (v: unknown) => {
      let text = String(v ?? "");
      text = text
        .replace(/\u200B/g, "[U+200B]")
        .replace(/\u200C/g, "[U+200C]")
        .replace(/\u200D/g, "[U+200D]")
        .replace(/\uFEFF/g, "[U+FEFF]")
        .replace(/\u0000/g, "[U+0000]")
        .replace(/\uFFFD/g, "[U+FFFD]");
      return text;
    };
    for (const r of rows) {
      lines.push(
        [r.row, r.column, r.target, mark(r.value), r.reason, r.policy, r.suggested_transform, r.suggested_fix, r.suggested_target_type]
          .map(escape)
          .join(","),
      );
    }
    return `${lines.join("\n")}\n`;
  };

  // 1) Client-side CSV when rows are already loaded — never depends on download_url origin.
  if (fallbackRows && fallbackRows.length > 0) {
    const filename = `quarantine-${jobId}.csv`;
    return {
      filename,
      row_count: fallbackRows.length,
      blob: new Blob([toCsv(fallbackRows)], { type: "text/csv;charset=utf-8" }),
    };
  }

  // 2) Server export + authenticated fetch of the file from the API host.
  const meta = await exportJobQuarantine(jobId);
  if (meta.download_url) {
    const url = resolveApiAssetUrl(meta.download_url);
    const fileRes = await apiFetch(url);
    if (fileRes.ok) {
      return {
        filename: meta.filename || `quarantine-${jobId}.csv`,
        row_count: meta.row_count ?? 0,
        blob: await fileRes.blob(),
      };
    }
  }

  // 3) Last resort: fetch quarantine JSON and build CSV locally.
  const data = await fetchJobQuarantine(jobId);
  const rows = data.quarantine || [];
  if (!rows.length) {
    throw new Error("No quarantine findings to export for this job");
  }
  return {
    filename: `quarantine-${jobId}.csv`,
    row_count: rows.length,
    blob: new Blob([toCsv(rows)], { type: "text/csv;charset=utf-8" }),
  };
}

export interface QuarantineReplayResult {
  success: boolean;
  job_id: string;
  parent_job_id: string;
  rows_written: number;
  rejected: number;
  rows_attempted: number;
  status: string;
  destination_summary?: Record<string, unknown>;
  dest_dlq_promoted?: {
    updated?: number;
    table?: string;
    promoted_at?: string;
    error?: string;
    skipped?: boolean;
  };
  reconciliation?: {
    passed?: boolean;
    phase?: string;
    message?: string;
    source_rows?: number;
    target_rows?: number;
  };
  quarantine_closure?: QuarantineInfo["quarantine_closure"];
}

export async function replayJobQuarantine(
  jobId: string,
  body: { rows?: QuarantineInfo["quarantine"]; transform_overrides?: Record<string, string> } = {},
): Promise<QuarantineReplayResult> {
  const res = await apiFetch(`${API_BASE}/connectors/jobs/${jobId}/quarantine/replay`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
    timeoutMs: LONG_REQUEST_TIMEOUT_MS,
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Quarantine replay failed"));
  return res.json();
}

export interface NotificationChannel {
  id: string;
  workspace_id: string;
  kind: "slack" | "teams" | "email" | "servicenow" | "webhook";
  label: string;
  enabled: boolean;
  config: Record<string, unknown>;
  created_at: string;
  updated_at: string;
  created_by: string;
  /** Webhook channels: a signing secret exists (never returned on reads). */
  signing_secret_set?: boolean;
  /** Present only in the create / rotate response — shown once. */
  signing_secret?: string;
}

export async function rotateNotificationSigningSecret(id: string): Promise<NotificationChannel> {
  const res = await apiFetch(`${API_BASE}/workspace/notifications/${id}/signing-secret/rotate`, { method: "POST" });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not rotate the signing secret"));
  return res.json();
}

export async function fetchNotificationChannels(workspaceId?: string): Promise<{ channels: NotificationChannel[] }> {
  const params = workspaceId ? `?workspace_id=${encodeURIComponent(workspaceId)}` : "";
  const res = await apiFetch(`${API_BASE}/workspace/notifications${params}`);
  if (!res.ok) throw new Error(await parseApiError(res, "Could not load channels"));
  return res.json();
}

export async function createNotificationChannel(channel: Omit<NotificationChannel, "id" | "created_at" | "updated_at" | "created_by">): Promise<NotificationChannel> {
  const res = await apiFetch(`${API_BASE}/workspace/notifications`, { method: "POST", body: JSON.stringify(channel) });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not create channel"));
  return res.json();
}

export async function updateNotificationChannel(id: string, updates: Partial<NotificationChannel>): Promise<NotificationChannel> {
  const res = await apiFetch(`${API_BASE}/workspace/notifications/${id}`, { method: "PATCH", body: JSON.stringify(updates) });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not update channel"));
  return res.json();
}

export async function deleteNotificationChannel(id: string): Promise<void> {
  const res = await apiFetch(`${API_BASE}/workspace/notifications/${id}`, { method: "DELETE" });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not delete channel"));
}

export async function testNotificationChannel(id: string): Promise<{ success: boolean; detail: unknown }> {
  const res = await apiFetch(`${API_BASE}/workspace/notifications/${id}/test`, { method: "POST" });
  if (!res.ok) throw new Error(await parseApiError(res, "Test failed"));
  return res.json();
}

export type Tenant = {
  id: string;
  workspace_id: string;
  name: string;
  custom_domain: string;
  /** D337: set only by a passed DNS TXT check; an unverified domain gets no CORS. */
  custom_domain_verified?: boolean;
  custom_domain_verification?: CustomDomainVerification;
  data_region: string;
  byok_key_id: string;
  security_contact_email: string;
  mfa_required: boolean;
  /** D343: members must sign in through SSO (password sign-in refused). */
  sso_enforced?: boolean;
  session_timeout_hours: number;
  enforce_session_timeout?: boolean;
  ip_allowlist: string[];
  egress_allowlist: string[];
  /** Parity at Scale for this workspace: null = the deployment's setting. */
  verification_snapshot?: boolean | null;
  /** Longest snapshot hold in minutes (never above the deployment's cap); null = the deployment's. */
  verification_snapshot_max_minutes?: number | null;
  created_at: string;
  updated_at: string;
  /** What is enforced now (read and save responses; same source as the posture). */
  enforcement?: TenantEnforcement;
};

export type CustomDomainVerification = {
  status: "not_configured" | "pending_dns_verification" | "verified";
  verified: boolean;
  verified_at?: string | null;
  record_type?: "TXT";
  record_name?: string;
  record_value?: string | null;
};

export type ControlStatus = "enforced" | "audit_only" | "untrusted_client_ip" | "recorded_only" | "not_configured";

/** `enforcement` block of the tenant save response and the security posture (QA round 11). */
export type TenantEnforcement = {
  ip_allowlist?: { enforced?: boolean; status?: ControlStatus; missing?: string[]; scope?: string; client_ip_source?: string };
  session_timeout?: { enforced?: boolean; status?: ControlStatus; hours?: number | null; kind?: string };
  mfa?: {
    enforced?: boolean;
    status?: string;
    sso_exempt?: boolean;
    missing?: string[];
    members_total?: number;
    members_enrolled?: number;
  };
  /** The address the server sees for this caller. */
  caller_ip?: string;
  /** Admin-facing: what is saved but not enforced, and who can change it. */
  warnings?: string[];
};

export type ByokKey = {
  id: string;
  tenant_id: string;
  label: string;
  provider: "local" | "wrapped" | "aws_kms" | "azure_keyvault" | "gcp_kms";
  key_reference: string;
  status: "active" | "rotated" | "revoked";
  created_at: string;
  updated_at: string;
};

export type BenchmarkReport = {
  target: string;
  rows: number;
  success: boolean;
  elapsed_seconds: number;
  records_per_second: number;
  peak_memory_bytes: number;
  peak_memory_mb: number;
  destination_summary: Record<string, unknown>;
  error: string;
  timestamp: string;
  peak_memory_basis?: string;
  startup_seconds?: number;
  competitors: {
    product: string;
    typical_rps: number;
    memory_mb: number;
    resume_from_checkpoint: boolean;
    observed_max_rows: number;
    notes: string;
    comparison?: { verdict: "faster" | "slower" | "similar" | "unknown"; ratio: number | null; label: string };
  }[];
};

export type BenchmarkRun = {
  id: string;
  rows: number;
  status: "queued" | "running" | "succeeded" | "failed";
  phase: string;
  progress_pct: number;
  rows_done: number;
  elapsed_seconds: number;
  error: string;
  report: BenchmarkReport | null;
};

export type SecurityPosture = {
  tenant_id: string | null;
  workspace_id: string | null;
  custom_domain: string | null;
  data_region: string;
  environment: "production" | "development";
  encryption_at_rest: boolean;
  byok: {
    configured: boolean;
    active_count: number;
    total_count: number;
    providers: string[];
    rotated: boolean;
  };
  audit_logging: boolean;
  pii_detection: boolean;
  ip_allowlist_enabled: boolean;
  ip_allowlist_enforced?: boolean;
  egress_allowlist_enabled?: boolean;
  /** Workspace this posture was resolved for. Empty when the read was unscoped. */
  scope_workspace_id?: string | null;
  mfa_required: boolean;
  mfa_enforced?: boolean;
  session_timeout_hours: number;
  session_timeout_enforced?: boolean;
  /** Exactly what each control enforces (round 8; round 11 adds status, warnings and real MFA). */
  enforcement?: TenantEnforcement;
  byok_encrypts_secrets?: boolean;
  tls_version: string;
  compliance: Array<{ framework: string; status: string; evidence: string }>;
  attestations: Array<{ name: string; last_completed?: string | null; next_due?: string | null; status?: string }>;
};

/** The tenant of a named workspace, or of the workspace being viewed.
 *
 * The named form exists because the Enterprise tab lets an admin point at a
 * workspace other than the active one: resolving that read against the session's
 * workspace reported a saved tenant as "No tenant configured".
 */
export async function fetchTenant(workspaceId?: string): Promise<Tenant | null> {
  const res = await apiFetch(
    `${API_BASE}/workspace/tenant`,
    workspaceId ? { headers: { "X-Workspace-Id": workspaceId } } : {},
  );
  if (!res.ok) return null;
  return res.json();
}

export async function createTenant(body: Omit<Tenant, "id" | "created_at" | "updated_at">): Promise<Tenant> {
  const res = await apiFetch(`${API_BASE}/workspace/tenant`, {
    method: "POST",
    // The scope in the body is the scope of the request: without this the
    // session's workspace header disagrees with the workspace named on the
    // form, and the API refuses the write as a cross-workspace borrow.
    headers: { "Content-Type": "application/json", ...(body.workspace_id ? { "X-Workspace-Id": body.workspace_id } : {}) },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not create tenant"));
  return res.json();
}

/** D337: look up the tenant's DNS TXT challenge; 409 explains what is missing. */
export async function verifyTenantCustomDomain(tenantId: string): Promise<Tenant> {
  const res = await apiFetch(`${API_BASE}/workspace/tenant/${tenantId}/custom-domain/verify`, { method: "POST" });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not verify the custom domain"));
  return res.json();
}

export async function updateTenant(
  tenantId: string,
  body: Partial<Omit<Tenant, "id" | "created_at" | "updated_at">>,
): Promise<Tenant> {
  const res = await apiFetch(`${API_BASE}/workspace/tenant/${tenantId}`, {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not update tenant"));
  return res.json();
}

export async function downloadSecurityReport(): Promise<Blob> {
  const res = await apiFetch(`${API_BASE}/workspace/security/report`);
  if (!res.ok) throw new Error("Could not download compliance report");
  return res.blob();
}

export async function fetchSecurityPosture(workspaceId?: string): Promise<SecurityPosture> {
  const res = await apiFetch(
    `${API_BASE}/workspace/security/posture`,
    workspaceId ? { headers: { "X-Workspace-Id": workspaceId } } : {},
  );
  if (!res.ok) throw new Error(await parseApiError(res, "Could not load security posture"));
  return res.json();
}

export async function fetchByokKeys(workspaceId?: string): Promise<{ keys: ByokKey[] }> {
  const res = await apiFetch(
    `${API_BASE}/workspace/tenant/byok-keys`,
    workspaceId ? { headers: { "X-Workspace-Id": workspaceId } } : {},
  );
  // Keys hang off a tenant, so a workspace with no tenant has none — that is an
  // empty list, not a failed read. Reporting it as an error printed "No tenant
  // configured" as a red banner over a working page.
  if (res.status === 404) return { keys: [] };
  if (!res.ok) throw new Error(await parseApiError(res, "Could not load BYOK keys"));
  return res.json();
}

export async function createByokKey(body: { label: string; provider: ByokKey["provider"]; key_material?: string }): Promise<ByokKey> {
  const res = await apiFetch(`${API_BASE}/workspace/tenant/byok-keys`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not create BYOK key"));
  return res.json();
}

export async function rotateByokKey(keyId: string): Promise<ByokKey> {
  const res = await apiFetch(`${API_BASE}/workspace/tenant/byok-keys/${encodeURIComponent(keyId)}/rotate`, {
    method: "POST",
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not rotate BYOK key"));
  return res.json();
}

export type ProofLedger = {
  generated_at: string;
  headline: string;
  metrics: {
    unique_transfer_drivers: number;
    desktop_lab_catalog_slots?: number;
    desktop_lab_duplex_passed?: number;
    desktop_lab_unique_engines?: number;
    transfer_live_drivers: string[];
    catalog_transfer_ready_aliases?: number;
    live_route_combinations?: number;
    production_sku_routes: number;
    production_sku_sold?: number;
    production_sku_driver_missing?: number;
    production_sku_refused?: number;
    production_sku_note?: string;
    route_certification?: {
      artifact: string | null;
      generated_at: string | null;
      routes_by_status: Partial<Record<RouteCertificationStatus, number>>;
      tests: { tests_passed: number; tests_failed: number; tests_skipped: number } | null;
    };
    customer_handover_sold?: number;
    customer_handover_eligible?: number;
    fidelity_proofs_on_disk: number;
    fidelity_proofs_passed: number;
    planned_catalog_entries?: number;
  };
  production_sku: {
    source_kind: string;
    source_format: string;
    dest_kind: string;
    dest_format: string;
    route: string;
    status: string;
    sold?: boolean;
    customer_handover?: boolean;
    customer_handover_eligible?: boolean;
    validate_ok?: boolean;
    driver_gap?: string | null;
    certification?: RouteCertification | null;
  }[];
  recent_proofs: {
    id: string;
    path: string;
    mtime: string;
    tier?: string;
    route?: string;
    success?: boolean;
    rows?: number;
    checks?: string[];
    elapsed_ms?: number;
  }[];
  integrity_comparison: {
    dimension: string;
    datawrap: string;
    industry_elt: string;
    proof: string;
  }[];
  how_to_verify: string[];
};

export type FidelityProofResult = {
  success: boolean;
  tier: string;
  route: string;
  rows: number;
  records_transferred?: number;
  elapsed_ms?: number;
  error?: string;
  checks?: string[];
  check_detail?: Record<string, boolean>;
  spot?: Record<string, unknown>;
  proof_id?: string;
  proof_file?: string;
  integrity_note?: string;
};

export async function fetchProofLedger(): Promise<ProofLedger> {
  const res = await apiFetch(`${API_BASE}/workspace/proofs/ledger`);
  if (!res.ok) throw new Error(await parseApiError(res, "Could not load proof ledger"));
  return res.json();
}

export async function runFidelityProof(): Promise<FidelityProofResult> {
  const res = await apiFetch(`${API_BASE}/workspace/proofs/fidelity`, {
    method: "POST",
    timeoutMs: 120_000,
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Fidelity proof failed"));
  return res.json();
}

export type DesktopLabConnector = {
  catalog_id: string;
  driver: string;
  role: string;
  family: string;
  dest_status: string;
  source_status: string;
  dest_error?: string;
  source_error?: string;
  dest_rows?: number | null;
  source_rows?: number | null;
  duplex: boolean;
};

export type DesktopLabReport = {
  success?: boolean;
  available?: boolean;
  catalog_slots: number;
  catalog_slots_duplex_passed: number;
  unique_engines_duplex_passed: number;
  dest_passed?: number;
  source_passed?: number;
  failed?: number;
  skipped?: number;
  honesty?: Record<string, unknown>;
  connectors?: DesktopLabConnector[];
  error?: string;
};

export async function runDesktopLab(): Promise<DesktopLabReport> {
  const res = await apiFetch(`${API_BASE}/workspace/proofs/desktop-lab`, {
    method: "POST",
    timeoutMs: 900_000,
  });
  const body = (await res.json().catch(() => null)) as DesktopLabReport | null;
  if (body && typeof body.catalog_slots === "number") return body;
  throw new Error(body?.error || (res.ok ? "Desktop lab returned no report" : "Desktop lab failed"));
}

export async function fetchDesktopLab(): Promise<DesktopLabReport> {
  const res = await apiFetch(`${API_BASE}/workspace/proofs/desktop-lab`);
  if (!res.ok) throw new Error(await parseApiError(res, "Could not load desktop lab"));
  return res.json();
}

export type DesktopLabCrossReport = {
  success?: boolean;
  available?: boolean;
  unique_engines?: string[];
  unique_engines_seeded?: string[];
  pairs: number;
  passed: number;
  failed: number;
  skipped: number;
  routes?: Array<{
    source: string;
    destination: string;
    status: string;
    error?: string;
    dest_count?: number | null;
    integrity?: string;
  }>;
  honesty?: Record<string, unknown>;
  error?: string;
};

export async function runDesktopLabCross(): Promise<DesktopLabCrossReport> {
  const res = await apiFetch(`${API_BASE}/workspace/proofs/desktop-lab-cross`, {
    method: "POST",
    timeoutMs: 900_000,
  });
  const body = (await res.json().catch(() => null)) as DesktopLabCrossReport | null;
  if (body && typeof body.pairs === "number") return body;
  throw new Error(body?.error || (res.ok ? "Unique-engine matrix returned no report" : "Unique-engine matrix failed"));
}

export async function fetchDesktopLabCross(): Promise<DesktopLabCrossReport> {
  const res = await apiFetch(`${API_BASE}/workspace/proofs/desktop-lab-cross`);
  if (!res.ok) throw new Error(await parseApiError(res, "Could not load unique-engine matrix"));
  return res.json();
}

export async function runScheduleParallelCheck(
  scheduleId: string,
): Promise<{ passed?: boolean; message?: string; campaign?: PipelineSchedule["fidelity_campaign"] }> {
  const res = await apiFetch(`${API_BASE}/fidelity/check`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ schedule_id: scheduleId }),
    timeoutMs: 120_000,
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Parallel-run check failed"));
  return res.json();
}

export async function runBenchmark(rows = 100_000): Promise<BenchmarkReport> {
  const res = await apiFetch(`${API_BASE}/workspace/benchmark`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ rows, format: "json" }),
    timeoutMs: 120_000,
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Benchmark failed"));
  return res.json();
}

/** Start the Scale benchmark as a background run (returns at once). */
export async function startBenchmarkRun(rows = 100_000): Promise<BenchmarkRun> {
  const res = await apiFetch(`${API_BASE}/workspace/benchmark/runs`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ rows }),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Benchmark failed to start"));
  return (await res.json()).run;
}

export async function fetchBenchmarkRun(id: string): Promise<BenchmarkRun> {
  const res = await apiFetch(`${API_BASE}/workspace/benchmark/runs/${encodeURIComponent(id)}`);
  if (!res.ok) throw new Error(await parseApiError(res, "Could not read the benchmark run"));
  return (await res.json()).run;
}

export async function downloadBenchmarkRunReport(id: string): Promise<Blob> {
  const res = await apiFetch(`${API_BASE}/workspace/benchmark/runs/${encodeURIComponent(id)}?format=md`);
  if (!res.ok) throw new Error(await parseApiError(res, "Could not download benchmark report"));
  return res.blob();
}

export async function downloadBenchmarkReport(rows = 100_000): Promise<Blob> {
  const res = await apiFetch(`${API_BASE}/workspace/benchmark`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ rows, format: "md" }),
    timeoutMs: 120_000,
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not download benchmark report"));
  return res.blob();
}

/* ── Data contracts ─────────────────────────────────────────────── */

export interface DataContractSummary {
  id: string;
  name: string;
  version: number;
  status: string;
  source: Record<string, unknown>;
  destination: Record<string, unknown>;
  columns: Record<string, unknown>[];
  mappings: Record<string, unknown>[];
  quality_rules: Record<string, unknown>[];
  strict: boolean;
  created_at: string;
  updated_at: string;
  metadata: Record<string, unknown>;
  preflight_gates?: Record<string, unknown>[];
  /** Server read model: "Signed v3" — the list, drawer and Pilot all show it. */
  status_label?: string;
  signed_version?: number | null;
  signed_at?: string;
}

export interface ContractBreaker {
  contract_id: string;
  state: string;
  failure_count: number;
  success_count: number;
  failure_threshold: number;
  recovery_timeout_seconds: number;
}

export async function fetchContracts(): Promise<DataContractSummary[]> {
  const res = await apiFetch(`${API_BASE}/contracts`);
  if (!res.ok) throw new Error(await parseApiError(res, "Could not load contracts"));
  const data = await res.json();
  return data.contracts || [];
}

export async function createContractFromTransfer(body: {
  name: string;
  source?: Record<string, unknown>;
  destination?: Record<string, unknown>;
  mappings?: Record<string, unknown>[];
  columns?: Record<string, unknown>[];
  quality_rules?: Record<string, unknown>[];
  preflight_gates?: Record<string, unknown>[];
  column_types?: Record<string, string>;
  strict?: boolean;
  metadata?: Record<string, unknown>;
}): Promise<DataContractSummary> {
  const res = await apiFetch(`${API_BASE}/contracts/from-transfer`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not save contract"));
  return res.json();
}

export async function signContract(id: string, strict = true): Promise<DataContractSummary> {
  const res = await apiFetch(`${API_BASE}/contracts/${encodeURIComponent(id)}/sign`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ strict }),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not sign contract"));
  return res.json();
}

export interface ContractRevision {
  version?: number;
  from_status?: string;
  to_status?: string;
  column_count?: number;
  mapping_count?: number;
  at?: string;
  note?: string;
}

export async function fetchContractHistory(id: string): Promise<{
  contract_id: string;
  current_version: number;
  current_status: string;
  revisions: ContractRevision[];
  honesty?: string;
}> {
  const res = await apiFetch(`${API_BASE}/contracts/${encodeURIComponent(id)}/history`);
  if (!res.ok) throw new Error(await parseApiError(res, "Could not load contract history"));
  return res.json();
}

export async function acknowledgeCdcMappingReview(reviewId: string): Promise<Record<string, unknown>> {
  const res = await apiFetch(
    `${API_BASE}/cdc/mapping-reviews/${encodeURIComponent(reviewId)}/acknowledge`,
    { method: "POST" },
  );
  if (!res.ok) throw new Error(await parseApiError(res, "Could not acknowledge mapping review"));
  return res.json();
}

export async function deprecateContract(id: string): Promise<DataContractSummary> {
  const res = await apiFetch(`${API_BASE}/contracts/${encodeURIComponent(id)}/deprecate`, {
    method: "POST",
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not deprecate contract"));
  return res.json();
}

export async function fetchContractBreaker(id: string): Promise<ContractBreaker> {
  const res = await apiFetch(`${API_BASE}/contracts/${encodeURIComponent(id)}/breaker`);
  if (!res.ok) throw new Error(await parseApiError(res, "Could not load breaker"));
  return res.json();
}

export async function resetContractBreaker(id: string): Promise<ContractBreaker> {
  const res = await apiFetch(`${API_BASE}/contracts/${encodeURIComponent(id)}/breaker/reset`, {
    method: "POST",
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not reset breaker"));
  return res.json();
}

export interface ContinuityRebaselineResult {
  rebaseline_id: string;
  released_schedules?: string[];
  table: string;
  previous: { rows?: number; checksum?: string; job_id?: string } | null;
  current: { rows?: number; checksum?: string } | null;
  destination_missing?: boolean;
}

/** Accept the current destination (or its removal) as the append-continuity baseline. Audited; reason required. */
/** Re-profile a job's stored file source (same bytes, same file_id). */
export async function profileStoredUpload(fileId: string): Promise<ParsedUpload & { filename?: string }> {
  const res = await apiFetch(`${API_BASE}/connectors/uploads/${encodeURIComponent(fileId)}/profile`, {
    method: "POST",
    timeoutMs: LONG_REQUEST_TIMEOUT_MS,
  });
  if (!res.ok) throw new Error(await parseApiError(res, "The job's source file could not be reopened"));
  return res.json();
}

export async function listJournals(): Promise<JournalManifest[]> {
  const res = await apiFetch(`${API_BASE}/journals`);
  if (!res.ok) throw new Error(await parseApiError(res, "Could not load journals"));
  const body = await res.json();
  return Array.isArray(body?.journals) ? body.journals : [];
}

export async function deleteJournal(journalId: string): Promise<void> {
  const res = await apiFetch(`${API_BASE}/journals/${encodeURIComponent(journalId)}`, { method: "DELETE" });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not delete the journal"));
}

/** Verify a journal stream server-side and profile it as the Source step. */
export async function openJournal(journalId: string, stream = ""): Promise<OpenedJournal> {
  const qs = stream ? `?stream=${encodeURIComponent(stream)}` : "";
  const res = await apiFetch(`${API_BASE}/journals/${encodeURIComponent(journalId)}/open${qs}`, {
    method: "POST",
    timeoutMs: LONG_REQUEST_TIMEOUT_MS,
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not open the journal"));
  return res.json();
}

export async function rebaselineContinuity(
  destination: Record<string, unknown>,
  reason: string,
): Promise<ContinuityRebaselineResult> {
  const res = await apiFetch(`${API_BASE}/transfer/continuity/rebaseline`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ destination, reason }),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not accept the destination"));
  return res.json();
}

export async function exportContract(id: string): Promise<Blob> {
  const res = await apiFetch(`${API_BASE}/contracts/${encodeURIComponent(id)}/export`);
  if (!res.ok) throw new Error(await parseApiError(res, "Could not export contract"));
  return res.blob();
}

export async function fetchUsageSummary(days = 30): Promise<{
  days?: number;
  rows_written?: number;
  bytes_processed?: number;
  event_count?: number;
  totals?: { rows_written?: number; bytes_processed?: number; event_count?: number };
  daily?: { date: string; rows_written: number; bytes_processed: number; event_count: number }[];
}> {
  const res = await apiFetch(`${API_BASE}/usage/summary?days=${days}`);
  if (!res.ok) throw new Error(await parseApiError(res, "Could not load usage"));
  return res.json();
}

export interface SchemaDriftChange {
  kind: string;
  column?: string;
  to?: string;
  from_type?: string;
  old_type?: string;
  to_type?: string;
  new_type?: string;
}

export interface SchemaDriftReport {
  severity: string;
  additive: SchemaDriftChange[];
  breaking: SchemaDriftChange[];
  summary?: string;
  compatibility?: string;
  compatibility_note?: string;
  hard_breaking?: SchemaDriftChange[];
  soft_net_additive?: { kind: string; column?: string; to?: string }[];
  schema_evolution?: {
    action?: string;
    should_pause?: boolean;
    compatibility?: string;
    compatibility_note?: string;
    hard_breaking?: SchemaDriftChange[];
    soft_net_additive?: { kind: string; column?: string }[];
  };
}

export async function classifySchemaDrift(
  oldSchema: Record<string, unknown>,
  newSchema: Record<string, unknown>,
): Promise<SchemaDriftReport> {
  const res = await apiFetch(`${API_BASE}/preflight/schema-drift`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ old_schema: oldSchema, new_schema: newSchema }),
  });
  if (!res.ok) {
    // Fallback: local classify via a thin mirror if endpoint missing
    throw new Error(await parseApiError(res, "Schema drift classify failed"));
  }
  return res.json();
}

/** Agentic repair — durable propose → human decide → apply mappings. */
export interface RepairProposal {
  id: string;
  job_id?: string;
  source?: string;
  status: string;
  confidence?: string;
  auto_applicable?: boolean;
  summary?: string;
  actions: Record<string, unknown>[];
  diagnosis?: Record<string, unknown>;
  created_at?: number;
  decided_at?: number;
  decided_by?: string;
  apply_result?: {
    applied?: boolean;
    mappings?: RepairMapping[];
    error?: string;
    reason?: string;
    message?: string;
    mutated_count?: number;
    skipped_actions?: Record<string, unknown>[];
  };
}

export interface RepairMapping {
  source?: string;
  destination?: string;
  destination_type?: string;
  target_type?: string;
  transform?: string;
  transforms?: { type?: string }[];
  [key: string]: unknown;
}

export async function proposeRepairFromPreflight(body: {
  preflight: Record<string, unknown>;
  coercion_report?: Record<string, unknown>;
  job_id?: string;
}): Promise<RepairProposal> {
  const res = await apiFetch(`${API_BASE}/repair/propose/preflight`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not propose repair"));
  return res.json();
}

export async function proposeRepairFromQuarantine(body: {
  rejected_details: Record<string, unknown>[];
  job_id?: string;
}): Promise<RepairProposal> {
  const res = await apiFetch(`${API_BASE}/repair/propose/quarantine`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not propose quarantine repair"));
  return res.json();
}

export async function listRepairProposals(opts?: {
  job_id?: string;
  status?: string;
}): Promise<RepairProposal[]> {
  const q = new URLSearchParams();
  if (opts?.job_id) q.set("job_id", opts.job_id);
  if (opts?.status) q.set("status", opts.status);
  const suffix = q.toString() ? `?${q}` : "";
  const res = await apiFetch(`${API_BASE}/repair/proposals${suffix}`);
  if (!res.ok) throw new Error(await parseApiError(res, "Could not list repair proposals"));
  const data = await res.json();
  return Array.isArray(data.proposals) ? data.proposals : [];
}

export async function fetchRepairProposal(proposalId: string): Promise<RepairProposal> {
  const res = await apiFetch(`${API_BASE}/repair/proposals/${encodeURIComponent(proposalId)}`);
  if (!res.ok) throw new Error(await parseApiError(res, "Could not load repair proposal"));
  return res.json();
}

export async function decideRepairProposal(
  proposalId: string,
  body: { approve: boolean; mappings?: RepairMapping[] },
): Promise<RepairProposal> {
  const res = await apiFetch(
    `${API_BASE}/repair/proposals/${encodeURIComponent(proposalId)}/decide`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        approve: body.approve,
        mappings: body.mappings || [],
      }),
    },
  );
  if (!res.ok) throw new Error(await parseApiError(res, "Could not decide repair proposal"));
  return res.json();
}

/** Debezium-style CDC incremental snapshot (job-scoped). */
export interface CdcSnapshotSignal {
  id: string;
  source_key: string;
  table: string;
  status: string;
  primary_key?: string;
  chunk_size?: number;
  last_pk?: string;
  rows_snapshotted?: number;
  row_filter?: Record<string, unknown> | null;
  created_at?: number;
  updated_at?: number;
  error?: string;
  resolved_source_key?: string;
  context?: Record<string, unknown>;
}

export async function listJobCdcSnapshots(
  jobId: string,
  status = "",
): Promise<{
  job_id: string;
  signals: CdcSnapshotSignal[];
  context?: {
    source_key?: string;
    source_keys?: string[];
    table?: string;
    primary_key?: string;
    driver?: string;
    honesty?: string;
  };
}> {
  const q = status ? `?status=${encodeURIComponent(status)}` : "";
  const res = await apiFetch(
    `${API_BASE}/transfer/${encodeURIComponent(jobId)}/cdc/snapshots${q}`,
  );
  if (!res.ok) throw new Error(await parseApiError(res, "Could not list CDC snapshots"));
  return res.json();
}

export async function requestJobCdcSnapshot(
  jobId: string,
  body?: {
    table?: string;
    primary_key?: string;
    chunk_size?: number;
    row_filter?: Record<string, unknown> | unknown[] | null;
  },
): Promise<CdcSnapshotSignal> {
  const res = await apiFetch(
    `${API_BASE}/transfer/${encodeURIComponent(jobId)}/cdc/snapshots`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body || {}),
    },
  );
  if (!res.ok) throw new Error(await parseApiError(res, "Could not request CDC snapshot"));
  return res.json();
}

export async function cancelJobCdcSnapshot(
  jobId: string,
  signalId: string,
): Promise<CdcSnapshotSignal> {
  const res = await apiFetch(
    `${API_BASE}/transfer/${encodeURIComponent(jobId)}/cdc/snapshots/${encodeURIComponent(signalId)}/cancel`,
    { method: "POST" },
  );
  if (!res.ok) throw new Error(await parseApiError(res, "Could not cancel CDC snapshot"));
  return res.json();
}

// --------------------------------------------------------------------------
// Post-load SQL transformations (dbt-class models run at the destination).
// --------------------------------------------------------------------------

export interface TransformDataTest {
  test_type: "unique" | "not_null" | "accepted_values" | "relationships" | "positive";
  column?: string;
  severity?: "error" | "warn";
  values?: string[];
  to_model?: string;
  to_column?: string;
}

export interface TransformModelDef {
  name: string;
  sql: string;
  materialization: "view" | "table" | "incremental" | "ephemeral";
  description?: string;
  unique_key?: string;
  incremental_strategy?: "merge" | "append" | "delete_insert";
  tests?: TransformDataTest[];
  tags?: string[];
  enabled?: boolean;
  /** Server-derived: models this one depends on via ref(). */
  refs?: string[];
  sources?: string[];
}

/** Layered execution plan. Models in one layer have no interdependency. */
export interface TransformPlan {
  layers?: string[][];
  order?: string[];
  model_count?: number;
  layer_count?: number;
  max_parallelism?: number;
  unresolved_refs?: Record<string, string[]>;
  /** Present instead of the plan when the stored models cannot be resolved. */
  error?: string;
}

export interface TransformProject {
  id: string;
  name: string;
  destination_connector_id: string;
  /** Optional signed DataContract — post-load auto-run requires SIGNED when set. */
  contract_id?: string;
  schema: string;
  models: TransformModelDef[];
  enabled: boolean;
  run_after_transfer: boolean;
  trigger_tables: string[];
  description: string;
  workspace_id?: string;
  created_at?: string;
  updated_at?: string;
  version?: number;
  plan?: TransformPlan;
}

export interface TransformCompiledModel {
  name: string;
  materialization: string;
  relation: string;
  strategy: string;
  refs: string[];
  sources: string[];
  statements: string[];
  error?: string;
  /** How the executed SQL differs from this preview, when it does. */
  note?: string;
  tests: { test_type: string; column: string; severity: string; sql: string }[];
}

export interface TransformPlanPreview {
  plan: TransformPlan;
  models: TransformCompiledModel[];
  dialect: string;
}

export async function fetchTransformProjects(): Promise<TransformProject[]> {
  const res = await apiFetch(`${API_BASE}/transforms/`);
  if (!res.ok) throw new Error(await parseApiError(res, "Failed to load transformation projects"));
  return res.json();
}

export async function fetchTransformProject(projectId: string): Promise<TransformProject> {
  const res = await apiFetch(`${API_BASE}/transforms/${encodeURIComponent(projectId)}`);
  if (!res.ok) throw new Error(await parseApiError(res, "Transformation project not found"));
  return res.json();
}

export async function createTransformProject(
  body: Partial<TransformProject>,
): Promise<TransformProject> {
  const res = await apiFetch(`${API_BASE}/transforms/`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not save transformation project"));
  return res.json();
}

export async function updateTransformProject(
  projectId: string,
  body: Partial<TransformProject> & { expected_version?: number },
): Promise<TransformProject> {
  const res = await apiFetch(`${API_BASE}/transforms/${encodeURIComponent(projectId)}`, {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not update transformation project"));
  return res.json();
}

export async function deleteTransformProject(projectId: string): Promise<void> {
  const res = await apiFetch(`${API_BASE}/transforms/${encodeURIComponent(projectId)}`, {
    method: "DELETE",
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not delete transformation project"));
}

/**
 * Compile models and resolve the DAG without touching a warehouse.
 *
 * This is what makes the editor safe to use: a dependency cycle or an
 * unsupported materialization comes back as a 422 while the operator is still
 * writing, not halfway through a run against production.
 */
export async function previewTransformPlan(body: {
  models: Partial<TransformModelDef>[];
  dialect?: string;
  schema?: string;
}): Promise<TransformPlanPreview> {
  const res = await apiFetch(`${API_BASE}/transforms/plan`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw new Error(await parseApiError(res, "Could not compile the models"));
  return res.json();
}

export interface TransformRunResult {
  status: "success" | "partial" | "failed" | "skipped";
  seconds: number;
  plan: TransformPlan;
  error: string;
  warnings: string[];
  models: import("./types").TransformModelResult[];
  model_count: number;
  failed_model_count: number;
  failed_test_count: number;
  /** Count-proven ledger — failing error tests only; not a live-matrix claim. */
  row_accounting?: {
    models_run: number;
    rows_written: number;
    rows_quarantined: number;
    tests_failed: number;
  };
}

export async function runTransformProject(
  projectId: string,
  opts: { dryRun?: boolean } = {},
): Promise<TransformRunResult> {
  const query = opts.dryRun ? "?dry_run=true" : "";
  const res = await apiFetch(
    `${API_BASE}/transforms/${encodeURIComponent(projectId)}/run${query}`,
    { method: "POST", timeoutMs: 300_000 },
  );
  if (!res.ok) throw new Error(await parseApiError(res, "Transformation run failed"));
  return res.json();
}

export async function exportTransformProjectDbt(projectId: string): Promise<{
  project_id: string;
  project_name: string;
  file_count: number;
  files: Record<string, string>;
  honesty: Record<string, unknown>;
}> {
  const res = await apiFetch(
    `${API_BASE}/transforms/${encodeURIComponent(projectId)}/export/dbt`,
  );
  if (!res.ok) throw new Error(await parseApiError(res, "Could not export dbt pack"));
  return res.json();
}

/* ── Parity Studio ───────────────────────────────────────────────
   Trust report per job, the fix loop, sign-off and the workspace summary.
   Every refusal keeps its HTTP status (ApiError) so the page can tell a 409
   ("already applied", "sign-off blocked") from a transport failure. */

function parityReportUrl(jobId: string, suffix = ""): string {
  return `${API_BASE}/jobs/${encodeURIComponent(jobId)}/parity-report${suffix}`;
}

async function parityReportFrom(res: Response, fallback: string): Promise<ParityReport> {
  if (!res.ok) throw await apiErrorFrom(res, fallback);
  const report = (await res.json()) as ParityReport;
  // One verdict per job everywhere: the Jobs grid and drawer follow this report.
  publishReportVerdict(report);
  return report;
}

/** GET the trust report for one job. */
export async function fetchParityReport(jobId: string, init: { signal?: AbortSignal } = {}): Promise<ParityReport> {
  const res = await apiFetch(parityReportUrl(jobId), { signal: init.signal });
  return parityReportFrom(res, "Could not load the trust report for this job.");
}

/** Ask for a fresh explanation (LLM where the egress policy allows it, else templates). */
export async function explainParityReport(jobId: string): Promise<ParityReport> {
  const res = await apiFetch(parityReportUrl(jobId, "/explain"), { method: "POST", body: "{}", timeoutMs: 120_000 });
  return parityReportFrom(res, "Could not write an explanation for this report.");
}

/**
 * A decision's body: the note, and the report version the person decided on.
 * The API answers 409 when the report changed since (another person or tab).
 */
function decisionBody(note: string | undefined, expectedVersion: number | undefined, extra: Record<string, unknown> = {}): string {
  return JSON.stringify({
    ...extra,
    ...(note?.trim() ? { note: note.trim() } : {}),
    ...(typeof expectedVersion === "number" ? { expected_version: expectedVersion } : {}),
  });
}

/** Approve a proposed fix: the API applies it, re-checks and returns the new report. */
export async function approveParityFix(
  jobId: string,
  fixId: string,
  note?: string,
  expectedVersion?: number,
  /** The preview_sha256 of the fix the person reviewed: the API refuses (409) to run anything else. */
  previewSha256?: string | null,
): Promise<ParityReport> {
  const res = await apiFetch(parityReportUrl(jobId, `/fixes/${encodeURIComponent(fixId)}/approve`), {
    method: "POST",
    body: decisionBody(note, expectedVersion, previewSha256 ? { preview_sha256: previewSha256 } : {}),
    timeoutMs: 300_000,
  });
  return parityReportFrom(res, "Could not apply this fix.");
}

/** Dismiss a proposed fix without applying it. */
export async function dismissParityFix(jobId: string, fixId: string, note?: string, expectedVersion?: number): Promise<ParityReport> {
  const res = await apiFetch(parityReportUrl(jobId, `/fixes/${encodeURIComponent(fixId)}/dismiss`), {
    method: "POST",
    body: decisionBody(note, expectedVersion),
  });
  return parityReportFrom(res, "Could not dismiss this fix.");
}

/** Sign the report as one of its required roles. 409 while anything is unexplained. */
export async function signParityReport(jobId: string, role: string, note?: string, expectedVersion?: number): Promise<ParityReport> {
  const res = await apiFetch(parityReportUrl(jobId, "/signoff"), {
    method: "POST",
    body: decisionBody(note, expectedVersion, { role }),
  });
  return parityReportFrom(res, "Could not record your sign-off.");
}

/** The evidence pack as Markdown, signature included, for a download. */
export async function downloadParityReportMarkdown(jobId: string): Promise<Blob> {
  const res = await apiFetch(parityReportUrl(jobId, "/export?format=markdown"));
  if (!res.ok) throw await apiErrorFrom(res, "Could not download the Markdown report.");
  return res.blob();
}

/**
 * The signed pack (409 until every required role has signed): the proof-pack
 * envelope that POST /transfer/proof-pack/verify checks, as JSON for a download.
 */
export async function downloadParitySignedPack(jobId: string): Promise<Blob> {
  const res = await apiFetch(parityReportUrl(jobId, "/export?format=json"));
  if (!res.ok) throw await apiErrorFrom(res, "Could not download the signed pack.");
  return res.blob();
}

/**
 * The Trust Report verdict of each listed finished job (Jobs grid rows).
 * The API leaves out a job it cannot show or that has not finished.
 */
export async function fetchJobVerdicts(
  ids: string[],
  init: { signal?: AbortSignal } = {},
): Promise<Record<string, import("./verdict").ListVerdict>> {
  const wanted = [...new Set(ids.filter(Boolean))].slice(0, 100);
  if (!wanted.length) return {};
  const res = await apiFetch(`${API_BASE}/parity/verdicts?ids=${encodeURIComponent(wanted.join(","))}`, { signal: init.signal });
  if (!res.ok) throw await apiErrorFrom(res, "Could not load verdicts.");
  const body = (await res.json()) as { verdicts?: Record<string, import("./verdict").ListVerdict> };
  return body.verdicts && typeof body.verdicts === "object" ? body.verdicts : {};
}

/** The next runs the scheduler will use for a cadence (schedule form preview; computation only). */
export async function previewScheduleNextRuns(
  body: {
    interval: string; cron: string; timezone: string; stored_next_run_at?: string | null;
    cadence_changed?: boolean; enabled?: boolean; count?: number;
  },
  init: { signal?: AbortSignal } = {},
): Promise<import("./scheduleNextRuns").ServerPreview> {
  const res = await apiFetch(`${API_BASE}/schedules/preview`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
    signal: init.signal,
  });
  if (!res.ok) throw await apiErrorFrom(res, "Could not preview the next runs.");
  return (await res.json()) as import("./scheduleNextRuns").ServerPreview;
}

/** Workspace-wide parity over the most recent runs (Dashboard, Migration health). */
export async function fetchParitySummary(limit = 30, init: { signal?: AbortSignal } = {}): Promise<ParitySummary> {
  // The route accepts 1..100 (422 outside it).
  const safe = Math.max(1, Math.min(100, Math.floor(limit) || 30));
  const res = await apiFetch(`${API_BASE}/parity/summary?limit=${safe}`, { signal: init.signal });
  if (!res.ok) throw await apiErrorFrom(res, "Could not load migration health.");
  return (await res.json()) as ParitySummary;
}
