import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { scheduleActivateConfirm, scheduleToggleResult } from "./scheduleToggle.ts";

describe("schedule activate confirm", () => {
  it("names the schedule and keeps cancel on paused", () => {
    const options = scheduleActivateConfirm("Nightly orders");
    assert.equal(options.title, "Activate “Nightly orders”?");
    assert.equal(options.confirmLabel, "Activate");
    assert.equal(options.cancelLabel, "Keep paused");
    assert.equal(options.facts?.[0]?.value, "Nightly orders");
  });

  it("still names a schedule that has no name", () => {
    assert.match(scheduleActivateConfirm("  ").title, /This schedule/);
  });
});

describe("schedule toggle result", () => {
  it("says activated when the schedule was paused", () => {
    const toast = scheduleToggleResult(true, "Nightly orders");
    assert.equal(toast.title, "Schedule activated");
    assert.match(toast.message, /Nightly orders/);
    assert.match(toast.message, /cadence/);
  });

  it("says paused when the schedule was active", () => {
    const toast = scheduleToggleResult(false, "Nightly orders");
    assert.equal(toast.title, "Schedule paused");
    assert.match(toast.message, /will not run/);
  });
});
