import { type KeyboardEvent, type ReactNode, useEffect, useId, useMemo, useRef, useState } from "react";
import { Ellipsis } from "lucide-react";
import { ConnectorIcon } from "../../app/brand-icons";
import {
  formatJobDuration,
  formatJobStarted,
  JOBS_GRID_COLUMNS,
  type JobsGridColumnId,
  type JobsGridDensity,
  type JobsGridSort,
  jobEngineLabel,
  jobModeLabel,
  jobRouteLabel,
  jobRowsDisplay,
  jobStartedAt,
  jobStatusShortLabel,
  jobVerdict,
  jobVerdictTitle,
  jobVerdictUnexplained,
  LIVE_JOB_STATUSES,
  nextJobsGridSort,
} from "../../lib/jobGrid";
import { parseServerTimestampMs } from "../../lib/jobTheaterProgress";
import type { TransferJob } from "../../lib/types";
import { jobStatusBadgeClass, jobStatusLabel, presentedJobStatus, uniqueListKey } from "../../lib/uiUtils";
import { VerdictChip } from "../ui/VerdictChip";
import { DtIcon } from "../DtIcon";
import { Button } from "../ui/Button";
import { EmptyState } from "../ui/EmptyState";
import { JobsMenu, type JobsMenuItem } from "./JobsMenu";

/** Phone width: the grid becomes stacked rows (same breakpoint as the old list/detail swap). */
export const JOBS_GRID_STACK_QUERY = "(max-width: 720px)";

function useMediaQuery(query: string): boolean {
  const read = () => {
    try {
      return typeof window !== "undefined" && typeof window.matchMedia === "function" && window.matchMedia(query).matches;
    } catch {
      return false;
    }
  };
  const [matches, setMatches] = useState(read);
  useEffect(() => {
    if (typeof window.matchMedia !== "function") return;
    const media = window.matchMedia(query);
    const update = () => setMatches(media.matches);
    update();
    media.addEventListener?.("change", update);
    return () => media.removeEventListener?.("change", update);
  }, [query]);
  return matches;
}

export interface JobsGridRowActions {
  /** Row menu items for one job (Open details, Retry, Cancel, Copy ID…). */
  menuItems: (job: TransferJob) => JobsMenuItem[];
}

interface JobsGridProps {
  /** The rows to show, already in display order. */
  jobs: TransferJob[];
  displayName: (job: TransferJob) => string;
  selectedId: string | null;
  columns: JobsGridColumnId[];
  density: JobsGridDensity;
  sort: JobsGridSort;
  onSortChange: (sort: JobsGridSort) => void;
  /** Keyboard / pointer cursor moved to a row (does not open the detail). */
  onSelect: (jobId: string) => void;
  /** Open the detail panel for a row. */
  onOpen: (jobId: string) => void;
  rowActions: JobsGridRowActions;
  loading?: boolean;
  error?: string;
  onRetry?: () => void;
  emptyTitle: string;
  emptyDescription: string;
  /** Paging footer and window note under the grid. */
  footer?: ReactNode;
  /** Shown above the rows when the loaded page is sorted locally. */
  sortNote?: string;
  /** Jobs matching the server query (all pages); defaults to the rows shown. */
  totalRows?: number;
  /** Position of this page's first row in that set (server offset). */
  rowOffset?: number;
  /** A one-line status above the rows (e.g. a filter the server refused). */
  notice?: string;
}

function ariaSort(sort: JobsGridSort, column: JobsGridColumnId): "ascending" | "descending" | "none" {
  if (sort.column !== column) return "none";
  return sort.dir === "asc" ? "ascending" : "descending";
}

/**
 * Rows: the plain count, right-aligned (the same number the column sorts by).
 * How it was measured (dest COUNT(*), writer ack, delta) is in the tooltip; a
 * live run adds a thin progress bar. Counts stay neutral — the verdict lives
 * in the Verification column.
 */
function RowsCell({ job }: { job: TransferJob }) {
  const rows = jobRowsDisplay(job);
  return (
    <span className={`df2-jobs-grid-rows${rows.live ? " is-live" : ""}`} title={rows.title}>
      <span className="df2-jobs-grid-num">{rows.text}</span>
      {rows.live && (
        <span
          className="df2-job-row-bar df2-jobs-grid-bar"
          role="progressbar"
          aria-label={rows.title}
          aria-valuenow={rows.pct}
          aria-valuemin={0}
          aria-valuemax={100}
        >
          <i style={{ width: `${rows.pct}%` }} />
        </span>
      )}
    </span>
  );
}

/**
 * The Jobs operations grid — one row per run with fixed, sortable columns.
 *
 * ARIA grid with row focus (the Fluent details-list pattern): ↑/↓, Home/End
 * move the cursor row, Enter or Space opens its detail. Status is a badge
 * with text, never colour alone. A polite live region announces a row whose
 * status changed on refresh.
 */
export function JobsGrid({
  jobs,
  displayName,
  selectedId,
  columns,
  density,
  sort,
  onSortChange,
  onSelect,
  onOpen,
  rowActions,
  loading,
  error,
  onRetry,
  emptyTitle,
  emptyDescription,
  footer,
  sortNote,
  totalRows,
  rowOffset = 0,
  notice,
}: JobsGridProps) {
  const stacked = useMediaQuery(JOBS_GRID_STACK_QUERY);
  /** True from a pointer press on a row until its click (UX-11). */
  const pointerFocus = useRef(false);
  const hintId = useId();
  const visible = useMemo(
    () => JOBS_GRID_COLUMNS.filter((column) => column.required || columns.includes(column.id)),
    [columns],
  );
  const activeId = selectedId && jobs.some((job) => job._id === selectedId) ? selectedId : jobs[0]?._id ?? null;

  // Announce status transitions of rows already on screen (polling refresh).
  const [announcement, setAnnouncement] = useState("");
  const seenStatus = useRef<Map<string, string>>(new Map());
  useEffect(() => {
    const changed: string[] = [];
    const next = new Map<string, string>();
    for (const job of jobs) {
      const status = presentedJobStatus(job);
      const before = seenStatus.current.get(job._id);
      if (before && before !== status) changed.push(`${displayName(job)}: ${jobStatusLabel(status)}`);
      next.set(job._id, status);
    }
    seenStatus.current = next;
    if (changed.length) setAnnouncement(changed.slice(0, 3).join(". ") + (changed.length > 3 ? `. ${changed.length - 3} more changed.` : "."));
  }, [jobs, displayName]);

  // Focusing a row selects it (onFocus below), so arrows only move focus.
  const focusRow = (jobId: string) => {
    const row = document.getElementById(`job-item-${jobId}`);
    if (row) row.focus();
    else onSelect(jobId);
  };

  const onRowKeyDown = (event: KeyboardEvent<HTMLTableRowElement>, index: number, jobId: string) => {
    if (event.target !== event.currentTarget) return;
    let target: number | null = null;
    if (event.key === "ArrowDown") target = Math.min(jobs.length - 1, index + 1);
    else if (event.key === "ArrowUp") target = Math.max(0, index - 1);
    else if (event.key === "Home") target = 0;
    else if (event.key === "End") target = jobs.length - 1;
    else if (event.key === "Enter" || event.key === " ") {
      event.preventDefault();
      onOpen(jobId);
      return;
    }
    if (target == null) return;
    event.preventDefault();
    const id = jobs[target]?._id;
    if (id) focusRow(id);
  };

  const body = error ? (
    <EmptyState
      compact
      icon="alert"
      title="Job results unavailable"
      description="The last query did not complete. Retry to load this page."
    />
  ) : jobs.length === 0 ? (
    loading ? null : <EmptyState compact icon="search" title={emptyTitle} description={emptyDescription} />
  ) : (
    <div className="df2-table-scroll df2-jobs-grid-scroll">
      <table
        className="df2-table df2-jobs-grid-table"
        role="grid"
        aria-label="Transfer jobs"
        aria-rowcount={Math.max(totalRows ?? jobs.length, jobs.length) + 1}
        aria-busy={loading || undefined}
        aria-describedby={hintId}
      >
        <thead>
          <tr aria-rowindex={1}>
            {visible.map((column) => (
              <th
                key={column.id}
                scope="col"
                aria-sort={ariaSort(sort, column.id)}
                className={`df2-jobs-grid-col-${column.id}${column.numeric ? " is-num" : ""}`}
              >
                <button
                  type="button"
                  className="df2-jobs-grid-sort"
                  onClick={() => onSortChange(nextJobsGridSort(sort, column.id))}
                  title={`Sort this page by ${column.label.toLowerCase()}`}
                >
                  <span>{column.label}</span>
                  <span className={`df2-jobs-grid-sort-icon${sort.column === column.id ? " is-active" : ""}`} aria-hidden="true">
                    <DtIcon name={sort.column === column.id && sort.dir === "asc" ? "chevron-up" : "chevron-down"} size={12} />
                  </span>
                </button>
              </th>
            ))}
            <th scope="col" className="df2-jobs-grid-col-actions">
              <span className="df2-sr-only">Actions</span>
            </th>
          </tr>
        </thead>
        <tbody>
          {jobs.map((job, index) => {
            const status = presentedJobStatus(job);
            const live = LIVE_JOB_STATUSES.has(status);
            const name = displayName(job);
            const route = jobRouteLabel(job);
            const verdict = jobVerdict(job);
            const selected = job._id === selectedId;
            const active = job._id === activeId;
            const started = jobStartedAt(job);
            const startedMs = parseServerTimestampMs(started);
            const cells: Record<JobsGridColumnId, ReactNode> = {
              status: (
                <span
                  className={`${jobStatusBadgeClass(status)} df2-jobs-grid-status`}
                  title={jobStatusLabel(status)}
                  aria-label={jobStatusLabel(status)}
                >
                  {jobStatusShortLabel(status)}
                </span>
              ),
              job: (
                <div className="df2-jobs-grid-job">
                  <span className="df2-cell-title df2-jobs-grid-name" title={name}>{name}</span>
                  <code className="df2-job-row-id" title={job._id}>{job._id.slice(0, 8)}</code>
                </div>
              ),
              route: (
                <span className="df2-jobs-grid-route" title={route}>
                  <span className="df2-jobs-grid-engine">
                    <ConnectorIcon id={job.source_type} size={14} />
                    {jobEngineLabel(job.source_type)}
                  </span>
                  <DtIcon name="arrow-right" size={12} />
                  <span className="df2-jobs-grid-engine">
                    <ConnectorIcon id={job.destination_type} size={14} />
                    {jobEngineLabel(job.destination_type)}
                  </span>
                </span>
              ),
              mode: <span className="df2-jobs-grid-muted">{job.sync_mode ? jobModeLabel(job) : "—"}</span>,
              rows: <RowsCell job={job} />,
              verification: (
                <span className="df2-jobs-grid-verify">
                  <VerdictChip
                    state={verdict}
                    unexplainedRows={jobVerdictUnexplained(job)}
                    title={jobVerdictTitle(job)}
                  />
                </span>
              ),
              duration: (
                <span className="df2-jobs-grid-num">
                  {formatJobDuration(job.started_at, job.completed_at) ?? "—"}
                </span>
              ),
              started: (
                <time
                  className="df2-jobs-grid-muted"
                  dateTime={startedMs != null ? new Date(startedMs).toISOString() : undefined}
                  title={startedMs != null ? new Date(startedMs).toLocaleString() : undefined}
                >
                  {formatJobStarted(started)}
                </time>
              ),
            };
            return (
              <tr
                key={uniqueListKey(job._id, index, "job")}
                id={`job-item-${job._id}`}
                aria-rowindex={rowOffset + index + 2}
                aria-selected={selected}
                tabIndex={active ? 0 : -1}
                className={[
                  "df2-jobs-grid-row",
                  selected ? "is-selected" : "",
                  live ? "is-live" : "",
                  status === "failed" || status === "cancelled" ? "is-failed" : "",
                ].filter(Boolean).join(" ")}
                onPointerDown={() => {
                  pointerFocus.current = true;
                }}
                onClick={() => {
                  pointerFocus.current = false;
                  onOpen(job._id);
                }}
                onKeyDown={(event) => {
                  pointerFocus.current = false;
                  onRowKeyDown(event, index, job._id);
                }}
                onBlur={() => {
                  pointerFocus.current = false;
                }}
                onFocus={(event) => {
                  // UX-11: focus from a pointer press must not select. Selecting
                  // re-renders the page (the selection bar appears) between
                  // mousedown and mouseup, the row moves, and the click that
                  // should open the job was lost. Keyboard focus still selects.
                  if (pointerFocus.current) return;
                  if (event.target === event.currentTarget && !selected) onSelect(job._id);
                }}
              >
                {visible.map((column) => (
                  <td
                    key={column.id}
                    className={`df2-jobs-grid-col-${column.id}${column.numeric ? " is-num" : ""}`}
                    data-label={column.label}
                  >
                    {cells[column.id]}
                  </td>
                ))}
                <td className="df2-jobs-grid-col-actions">
                  <JobsMenu
                    label={`More actions for ${name}`}
                    iconOnly
                    icon={<Ellipsis size={16} aria-hidden="true" />}
                    triggerClassName="df2-btn df2-btn-ghost df2-btn-sm df2-jobs-grid-row-menu"
                    triggerTabIndex={active ? 0 : -1}
                    items={rowActions.menuItems(job)}
                  />
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );

  return (
    <section
      className={[
        "df2-jobs-grid",
        `df2-jobs-grid--${density}`,
        stacked ? "is-stacked" : "",
      ].filter(Boolean).join(" ")}
      aria-label="Job list"
    >
      <p id={hintId} className="df2-sr-only">
        Use the up and down arrow keys to move between jobs and Enter to open one.
      </p>
      <p className="df2-sr-only" role="status" aria-live="polite">{announcement}</p>
      {loading && <p className="df2-jobs-page-loading" role="status">Updating job results…</p>}
      {error && (
        <p className="df2-jobs-page-error" role="alert">
          Could not load this job query: {error}{" "}
          {onRetry && <Button size="sm" variant="ghost" onClick={onRetry}>Retry</Button>}
        </p>
      )}
      {notice && <p className="df2-jobs-grid-note" role="status">{notice}</p>}
      {sortNote && jobs.length > 0 && !error && <p className="df2-jobs-grid-note">{sortNote}</p>}
      {body}
      {footer}
    </section>
  );
}
