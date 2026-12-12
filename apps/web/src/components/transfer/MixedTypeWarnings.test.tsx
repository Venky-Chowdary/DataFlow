import assert from "node:assert/strict";
import { describe, it } from "node:test";
import * as React from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { MixedTypeWarnings } from "./MixedTypeWarnings";
import type { PreflightResult } from "../../lib/types";

const warning = {
  id: "mixed_type_text",
  message: "qty: written as text because 1 of 30 sampled values is not an integer.",
};
const preflight: PreflightResult = {
  passed: true,
  passed_count: 0,
  total_gates: 0,
  readiness_score: 100,
  gates: [],
  blockers: [],
  warnings: [warning],
};

describe("file type warnings", () => {
  it("renders engine warnings, but not unrelated or empty warnings", () => {
    const html = renderToStaticMarkup(React.createElement(MixedTypeWarnings, {
      warnings: ["legacy", warning, { id: "other", message: "not a type warning" }],
    }));
    assert.match(html, /Review inferred file types/);
    assert.match(html, /qty: written as text/);
    assert.doesNotMatch(html, /not a type warning|legacy/);
    assert.equal(renderToStaticMarkup(React.createElement(MixedTypeWarnings, { warnings: [] })), "");
  });

  it("shows warnings on both dashboard layouts, but not while revalidating", async () => {
    Object.assign(globalThis, { React });
    const { ValidateDashboard } = await import("./ValidateDashboard");
    for (const compactVerdict of [false, true]) {
      const render = (running: boolean) => renderToStaticMarkup(React.createElement(ValidateDashboard, {
        preflight, compactVerdict, running,
      }));
      assert.match(render(false), /qty: written as text/);
      assert.doesNotMatch(render(true), /qty: written as text/);
    }
  });
});
