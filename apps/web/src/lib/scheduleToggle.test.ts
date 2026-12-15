import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  ACTIVATE_NEXT_RUN_CALCULATING,
  activatePreviewInstant,
  scheduleActivateConfirm,
  scheduleNextRunLabel,
  schedulePreviewRequest,
  scheduleToggleResult,
} from "./scheduleToggle.ts";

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

  it("prints a UTC instant in the schedule's own timezone", () => {
    const value = scheduleNextRunLabel("2026-01-03T04:00:00Z", "America/New_York");
    assert.match(value, /Jan/);
    assert.match(value, /\b2\b/);
    assert.match(value, /2026/);
    assert.match(value, /11:00/);
    assert.match(value, /PM/);
    assert.match(value, /EST/);
  });

  it("treats a timestamp with no offset as UTC", () => {
    const zoned = scheduleNextRunLabel("2026-01-03T04:00:00Z", "America/New_York");
    const naive = scheduleNextRunLabel("2026-01-03T04:00:00", "America/New_York");
    assert.equal(naive, zoned);
    assert.match(naive, /EST/);
    assert.equal(scheduleNextRunLabel("2026-01-03T04:00:00+00:00", "America/New_York"), zoned);
  });

  it("shows the projected next run, and the fallback only when the preview has none", () => {
    const projected = scheduleActivateConfirm(sched, "2026-01-03T04:00:00Z");
    assert.match(projected.facts?.find((fact) => fact.label === "Next run")?.value || "", /2026/);
    assert.equal(activatePreviewInstant({ kind: "rolling", runs: ["2026-01-03T04:00:00Z"] }), "2026-01-03T04:00:00Z");
    assert.equal(activatePreviewInstant({ kind: "paused", runs: [] }), null);
    assert.equal(activatePreviewInstant({ kind: "invalid", runs: [] }), null);
    assert.equal(activatePreviewInstant(null), null);
    const fallback = scheduleActivateConfirm(sched, activatePreviewInstant(null));
    assert.equal(fallback.facts?.find((fact) => fact.label === "Next run")?.value, "computed on activation");
  });

  it("opens on Calculating and keeps the clicked schedule's name", () => {
    const options = scheduleActivateConfirm({
      ...sched,
      name: "Hourly orders",
      interval: "hourly",
    }, "calculating");
    assert.equal(options.title, "Activate “Hourly orders”?");
    assert.equal(options.facts?.find((fact) => fact.label === "Cadence")?.value, "Every hour");
    assert.equal(options.facts?.find((fact) => fact.label === "Next run")?.value, ACTIVATE_NEXT_RUN_CALCULATING);
  });

  it("sends the runner preset rather than a display label", () => {
    const body = schedulePreviewRequest({
      interval: "Every hour",
      interval_preset: "hourly",
      cron: "",
      timezone: "America/New_York",
    });
    assert.equal(body.interval, "hourly");
    assert.equal(body.cron, "");
    assert.equal(body.timezone, "America/New_York");
    assert.equal(body.enabled, true);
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
