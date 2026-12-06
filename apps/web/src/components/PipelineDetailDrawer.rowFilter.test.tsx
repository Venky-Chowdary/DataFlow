/**
 * DW-D442: the pipeline drawer shows the row filter every run applies, and says
 * so when a pipeline was saved before filters were kept (its filter is unknown,
 * not "none").
 */
import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { JSDOM } from "jsdom";
import React from "react";
import { PipelineDetailDrawer } from "./PipelineDetailDrawer.js";
import type { PipelineSchedule } from "../lib/types.js";

function schedule(over: Partial<PipelineSchedule> = {}): PipelineSchedule {
  return {
    id: "sch_1", name: "Nightly orders", source_connector_id: "src", source_table: "orders",
    dest_connector_id: "dst", dest_table: "orders_copy", interval: "daily", cron: "", timezone: "UTC",
    sync_mode: "upsert", validation_mode: "strict", schema_policy: "manual_review",
    backfill_new_fields: false, cursor_column: "", primary_key: "id", cursor_value: "",
    workspace_id: "ws1", max_retries: 0, retry_backoff_seconds: 60, notify_on_failure: true,
    notify_on_success: false, enabled: true, last_run_at: null, next_run_at: null,
    last_job_id: null, last_status: null, run_count: 0, running: false,
    created_at: "2026-11-01T00:00:00Z", ...over,
  } as PipelineSchedule;
}

describe("pipeline drawer: row filter", () => {
  const dom = new JSDOM("<!doctype html><html><body></body></html>", { url: "http://localhost/" });
  const saved = { fetch: globalThis.fetch };

  before(() => {
    Object.assign(globalThis, {
      window: dom.window, document: dom.window.document, HTMLElement: dom.window.HTMLElement,
      localStorage: dom.window.localStorage, sessionStorage: dom.window.sessionStorage,
      IS_REACT_ACT_ENVIRONMENT: true,
    });
    Object.defineProperty(globalThis, "navigator", { value: dom.window.navigator, configurable: true });
    Object.assign(dom.window, {
      requestAnimationFrame: (cb: FrameRequestCallback) => setTimeout(() => cb(0), 0) as unknown as number,
      cancelAnimationFrame: (id: number) => clearTimeout(id),
    });
    globalThis.fetch = (async () => new Response("{}", { status: 200 })) as typeof fetch;
  });
  after(() => {
    globalThis.fetch = saved.fetch;
  });

  async function rendered(sched: PipelineSchedule, tab: string): Promise<string> {
    const { createRoot } = await import("react-dom/client");
    const host = document.createElement("div");
    document.body.appendChild(host);
    const root = createRoot(host);
    await React.act(async () => {
      root.render(
        <PipelineDetailDrawer open schedule={sched} tab={tab as "Overview"} setTab={() => {}} onClose={() => {}}
          onRun={() => {}} onEdit={() => {}} onDelete={() => {}} onToggle={() => {}} />,
      );
    });
    const text = document.body.textContent || "";
    await React.act(async () => root.unmount());
    host.remove();
    return text;
  }

  it("shows the saved filter on Overview and Schema", async () => {
    const sched = schedule({ source_filter: { column: "id", op: "ne", value: 7 }, source_filter_recorded: true });
    assert.match(await rendered(sched, "Overview"), /Row filter\s*Only rows where id ≠ 7/);
    assert.match(await rendered(sched, "Schema"), /Row filter\s*Only rows where id ≠ 7/);
  });

  it("says a pipeline without a filter copies every row", async () => {
    const text = await rendered(schedule({ source_filter: {}, source_filter_recorded: true }), "Schema");
    assert.match(text, /Row filter\s*None — every row/);
  });

  it("flags a pipeline saved before filters were kept, with the API's note", async () => {
    const note = "This pipeline was saved before Datawrap kept a schedule's row filter.";
    const text = await rendered(
      schedule({ source_filter: {}, source_filter_recorded: false, source_filter_note: note }),
      "Overview",
    );
    assert.match(text, /Row filter\s*Not recorded/);
    assert.ok(text.includes(note));
  });
});
