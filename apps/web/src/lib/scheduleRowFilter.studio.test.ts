/**
 * DW-D442 review (MED 4): Transfer Studio opened on a filtered schedule ran
 * Validate without the filter, so "Save mapping to schedule" was refused as
 * approved for a different row filter, a dead end. Studio now validates with the
 * schedule's filter and shows it.
 */
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { describe, it } from "node:test";

import { studioReplayFilterConfig, studioReplayFilterLine } from "./scheduleRowFilter.js";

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
});
