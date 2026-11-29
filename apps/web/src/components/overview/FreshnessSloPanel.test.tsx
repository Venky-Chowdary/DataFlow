/**
 * D411: the Overview's CDC freshness card alarms only on live pipelines, names
 * the stalled pipeline with its link, and its headline and each alert name the
 * same figure with what it measures (QA: "worst 151.5s" next to "No CDC poll
 * heartbeat for 27952s").
 */
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { FreshnessSloPanel, formatLagFigure, type FreshnessAlert } from "./FreshnessSloPanel.js";

const stalled: FreshnessAlert = {
  severity: "critical",
  code: "cdc_freshness",
  title: "CDC heartbeat stale",
  detail: "No CDC poll heartbeat for 27952s on orders (threshold 300s).",
  schedule_id: "sched-live",
  schedule_name: "Orders CDC",
  job_id: "job-live",
  stream: "orders",
  lag_seconds: 151.5,
  lag_figure_seconds: 27952.4,
  lag_figure_label: "heartbeat age",
};

function render(props: Record<string, unknown>): string {
  return renderToStaticMarkup(createElement(FreshnessSloPanel, { onOpenPipeline: () => {}, ...props } as never));
}

describe("CDC freshness card", () => {
  it("names one figure in the headline and the alert, as the detail does", () => {
    const html = render({
      sloStatus: "critical",
      criticalCount: 1,
      staleCount: 1,
      worstLagSeconds: 151.5,
      headlineLagSeconds: 27952.4,
      headlineLagLabel: "heartbeat age",
      alerts: [stalled],
    });
    assert.match(html, /CDC lag critical · 1 critical · 1 stale/);
    assert.match(html, /worst heartbeat age 27952s\./);
    assert.match(html, /CDC heartbeat stale<\/em> · Orders CDC · heartbeat age 27952s/);
    assert.doesNotMatch(html, /151\.5s/);
    assert.match(html, /Open pipeline/);
  });

  it("labels a measured lag as one", () => {
    assert.equal(formatLagFigure(400, "measured lag"), "measured lag 400.0s");
    assert.equal(formatLagFigure(27952.4, "heartbeat age"), "heartbeat age 27952s");
  });

  it("shows nothing when no CDC pipeline is live", () => {
    assert.equal(render({ sloStatus: "n_a", alerts: [] }), "");
  });
});
