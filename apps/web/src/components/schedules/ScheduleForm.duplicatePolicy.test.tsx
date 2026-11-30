/**
 * Re-review of 8881e09c9 (R6): an edit in the form kept turning an empty
 * duplicate_policy into "upsert", so saving a mode_default keyed
 * incremental_append schedule silently made it merge instead of keeping every
 * version. The form now keeps the empty policy (the mode's own default) until
 * the operator picks one, and says what that default does for the sync mode.
 * Rendered without a browser (no global navigator: Node 20 semantics).
 */
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import React from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { ScheduleForm } from "./ScheduleForm.js";
import type { Connector, PipelineSchedule } from "../../lib/types.js";
import {
  scheduleFormDuplicatePolicy,
  scheduleModeDefaultPolicyLabel,
  schedulePrimaryKeyRequired,
} from "../../lib/scheduleFormReadiness.js";

const connectors = [
  { id: "src", name: "Orders DB", type: "postgresql" },
  { id: "dst", name: "Warehouse", type: "postgresql" },
] as unknown as Connector[];

function schedule(over: Partial<PipelineSchedule> = {}): PipelineSchedule {
  return {
    id: "sch_r6", name: "Orders history", source_connector_id: "src", source_table: "orders",
    dest_connector_id: "dst", dest_table: "orders_hist", interval: "daily", cron: "", timezone: "UTC",
    sync_mode: "incremental_append", validation_mode: "strict", schema_policy: "manual_review",
    backfill_new_fields: false, cursor_column: "updated_at", primary_key: "id", cursor_value: "",
    workspace_id: "ws1", max_retries: 0, retry_backoff_seconds: 60, notify_on_failure: true,
    notify_on_success: false, enabled: true, last_run_at: null, next_run_at: null, last_job_id: null,
    last_status: null, run_count: 0, running: false, created_at: "2026-11-01T00:00:00Z",
    duplicate_policy: "", mappings: [{ source: "id", target: "id" }], mapping_count: 1,
    ...over,
  } as PipelineSchedule;
}

function selected(html: string): string {
  const select = html.match(/<select[^>]*id="sched-duplicate-policy"[^>]*>([\s\S]*?)<\/select>/);
  assert.ok(select, "the duplicate policy select renders");
  const option = select[1].match(/<option value="([^"]*)" selected="">([^<]*)<\/option>/);
  assert.ok(option, "one option is selected");
  return `${option[1]}|${option[2]}`;
}

describe("schedule form: an empty duplicate policy stays the mode default (R6)", () => {
  it("keeps an empty policy on a keyed incremental_append schedule and says it keeps every version", () => {
    const html = renderToStaticMarkup(
      <ScheduleForm connectors={connectors} intervals={null} initial={schedule()} onSubmit={() => {}} onCancel={() => {}} />,
    );
    assert.equal(selected(html), "|Mode default (keeps every version)");
    assert.match(html, /Mode default keeps every version of a key\. Choose Upsert to keep one row per key\./);
    assert.doesNotMatch(html, /sched-save-why/); // savable as it is: no key forced, no policy forced
  });

  it("keeps an explicit policy the operator chose", () => {
    const html = renderToStaticMarkup(
      <ScheduleForm connectors={connectors} intervals={null} initial={schedule({ duplicate_policy: "upsert" })} onSubmit={() => {}} onCancel={() => {}} />,
    );
    assert.equal(selected(html), "upsert|Upsert — update existing keys");
  });

  it("maps stored policies and the store's key rule", () => {
    assert.equal(scheduleFormDuplicatePolicy(""), "");
    assert.equal(scheduleFormDuplicatePolicy(undefined), "");
    assert.equal(scheduleFormDuplicatePolicy("upsert"), "upsert");
    assert.equal(scheduleFormDuplicatePolicy("dedupe-skip"), "skip_duplicates");
    assert.equal(scheduleFormDuplicatePolicy("append"), "append");
    assert.equal(schedulePrimaryKeyRequired(""), false);
    assert.equal(schedulePrimaryKeyRequired("upsert"), true);
    assert.equal(scheduleModeDefaultPolicyLabel("incremental_append"), "Mode default (keeps every version)");
    assert.equal(scheduleModeDefaultPolicyLabel("full_refresh_append"), "Mode default (upsert when a key is set)");
  });
});
