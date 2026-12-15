import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { scheduleActivateConfirm, scheduleToggleResult } from "./scheduleToggle.ts";

describe("schedule activate confirm", () => {
  const sched = {
    name: "Nightly orders",
    interval: "daily",
    cron: "",
    timezone: "UTC",
    next_run_at: null,
  };

  it("names the schedule, its cadence, and that the next run is computed", () => {
    const options = scheduleActivateConfirm(sched);
    assert.equal(options.title, "Activate “Nightly orders”?");
    assert.equal(options.confirmLabel, "Activate");
    assert.equal(options.cancelLabel, "Keep paused");
    assert.equal(options.facts?.find((fact) => fact.label === "Schedule")?.value, "Nightly orders");
    assert.equal(options.facts?.find((fact) => fact.label === "Cadence")?.value, "Daily");
    assert.equal(options.facts?.find((fact) => fact.label === "Next run")?.value, "computed on activation");
  });

  it("prints a known next run in the schedule timezone", () => {
    const value = scheduleActivateConfirm({
      ...sched,
      next_run_at: "2026-01-02T15:04:00Z",
      timezone: "UTC",
    }).facts?.find((fact) => fact.label === "Next run")?.value;
    assert.match(value || "", /2026/);
    assert.match(value || "", /UTC|GMT/);
  });

  it("still names a schedule that has no name", () => {
    assert.match(scheduleActivateConfirm({ ...sched, name: "  " }).title, /This schedule/);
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
