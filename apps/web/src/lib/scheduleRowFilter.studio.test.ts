/**
 * DW-D442 review (MED 4): Transfer Studio opened on a filtered schedule ran
 * Validate without the filter, so "Save mapping to schedule" was refused as
 * approved for a different row filter, a dead end. Studio now validates with the
 * schedule's filter and shows it.
 */
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { describe, it } from "node:test";

import {
  appendSourceFilterJson,
  studioReplayExecuteFilter,
  studioReplayFilterConfig,
  studioReplayFilterLine,
} from "./scheduleRowFilter.js";

describe("Studio replay of a filtered schedule (DW-D442)", () => {
  it("puts the schedule's filter on the Validate source_config, and nothing when it has none", () => {
    const filter = { column: "id", op: "ne", value: 7 };
    assert.deepEqual(studioReplayFilterConfig(filter), { source_filter: filter });
    assert.notEqual(studioReplayFilterConfig(filter).source_filter, filter, "a copy, not the state object");
    assert.deepEqual(studioReplayFilterConfig({}), {});
    assert.deepEqual(studioReplayFilterConfig(undefined), {});
  });

  it("says which rows the schedule copies", () => {
    assert.match(studioReplayFilterLine({ column: "id", op: "ne", value: 7 }), /^Only rows where id ≠ 7 — this schedule's row filter/);
    assert.equal(studioReplayFilterLine({}), "");
  });

  it("is wired into Studio's Validate request and footer for a replayed schedule", () => {
    const page = readFileSync(new URL("../pages/TransferPage.tsx", import.meta.url), "utf8");
    const call = page.slice(page.indexOf("pf = await runPreflight({"), page.indexOf("source_collection:", page.indexOf("pf = await runPreflight({")));
    assert.match(call, /\.\.\.studioReplayFilterConfig\(replayScheduleId \? replayRowFilter : undefined\)/);
    assert.match(page, /fetchSchedule\(replayScheduleId\)[\s\S]{0,200}setReplayRowFilter\(/);
    assert.match(page, /data-testid="studio-replay-row-filter"/);
  });

  it("sends the same filter on Execute, so a filtered Validate never approves an unfiltered copy", () => {
    const filter = { column: "id", op: "ne", value: 7 };
    assert.deepEqual(studioReplayExecuteFilter(filter), filter);
    assert.equal(studioReplayExecuteFilter({}), undefined);
    assert.equal(studioReplayExecuteFilter(undefined), undefined);
    const form = new FormData();
    appendSourceFilterJson(form, filter);
    assert.deepEqual(JSON.parse(String(form.get("source_filter_json"))), filter);
    const none = new FormData();
    appendSourceFilterJson(none, {});
    assert.equal(none.has("source_filter_json"), false);
  });

  it("is wired into Studio's Execute request and runUniversalTransfer's form", () => {
    const page = readFileSync(new URL("../pages/TransferPage.tsx", import.meta.url), "utf8");
    const start = page.indexOf("const data = await runUniversalTransfer({");
    const call = page.slice(start, page.indexOf("sourceExtra:", start));
    assert.match(call, /sourceFilter: studioReplayExecuteFilter\(replayScheduleId \? replayRowFilter : undefined\)/);
    const api = readFileSync(new URL("./api.ts", import.meta.url), "utf8");
    const at = api.indexOf("export async function runUniversalTransfer(");
    const fn = api.slice(at, api.indexOf("formData.append(\"dest_kind\"", at));
    assert.match(fn, /appendSourceFilterJson\(formData, options\.sourceFilter\)/);
  });
});
