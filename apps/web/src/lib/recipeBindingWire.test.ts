/**
 * D400: Validate sends the pinned Library recipe, so the server compiles the
 * exact version preview ran against the source columns and refuses a step on a
 * missing column there, before a plan turns green, instead of at Execute.
 * Node 20 (CI) has no global navigator; nothing here reads one.
 * Run: npx --yes tsx --test apps/web/src/lib/recipeBindingWire.test.ts
 */
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import { recipeBindingWire } from "./recipeBindingWire.ts";

const BINDING = {
  recipe_id: "tr_d400",
  recipe_name: "mahi_qa_20261121_d400_recipe",
  version: 3,
  version_mode: "pin" as const,
  params: { pad: 2 },
};

const WIRE = {
  transform_recipe_id: "tr_d400",
  transform_recipe_version: 3,
  transform_recipe_version_mode: "pin",
  transform_recipe_params: { pad: 2 },
};

describe("recipeBindingWire", () => {
  it("is empty without a Library recipe", () => {
    assert.deepEqual(recipeBindingWire(null), {});
    assert.deepEqual(recipeBindingWire(undefined), {});
    assert.deepEqual(recipeBindingWire({ ...BINDING, recipe_id: "" }), {});
  });

  it("carries the pinned id, version, mode and params", () => {
    assert.deepEqual(recipeBindingWire(BINDING), WIRE);
  });
});

describe("Validate transport carries the pinned recipe", () => {
  const bodies: Record<string, unknown>[] = [];
  const originalFetch = globalThis.fetch;
  const hadWindow = "window" in globalThis;

  before(() => {
    if (!hadWindow) {
      (globalThis as { window?: unknown }).window = {
        setTimeout: (fn: () => void) => {
          fn();
          return 0;
        },
        clearTimeout: () => {},
        localStorage: { getItem: () => null, setItem: () => {}, removeItem: () => {} },
        location: { origin: "http://localhost" },
        addEventListener: () => {},
        dispatchEvent: () => true,
      };
    }
    globalThis.fetch = (async (_url: string, init: RequestInit = {}) => {
      bodies.push(JSON.parse(String(init.body || "{}")));
      return {
        ok: true,
        status: 200,
        json: async () => ({ passed: true, run_id: "pf_d400" }),
      } as unknown as Response;
    }) as unknown as typeof fetch;
  });

  after(() => {
    globalThis.fetch = originalFetch;
    if (!hadWindow) delete (globalThis as { window?: unknown }).window;
  });

  it("the plan-scoped Validate (the call Studio makes) sends it", async () => {
    bodies.length = 0;
    const { preflightTransferPlan } = await import("./api.ts");
    await preflightTransferPlan("plan-d400", {}, { steps: [] }, undefined, recipeBindingWire(BINDING));
    assert.equal(bodies.length, 1);
    assert.deepEqual(
      Object.fromEntries(Object.keys(WIRE).map((k) => [k, bodies[0][k]])),
      WIRE,
    );
    assert.equal(bodies[0].async_run, true);
  });

  it("the plan-scoped Validate without a binding sends no recipe id", async () => {
    bodies.length = 0;
    const { preflightTransferPlan } = await import("./api.ts");
    await preflightTransferPlan("plan-d400", {}, { steps: [] });
    assert.equal("transform_recipe_id" in bodies[0], false);
  });

  it("/preflight/run sends it", async () => {
    bodies.length = 0;
    const { runPreflight } = await import("./api.ts");
    await runPreflight({
      columns: ["id", "note"],
      column_types: {},
      row_count: 1,
      mappings: [{ source: "memo", target: "memo", confidence: 1 }],
      ...recipeBindingWire(BINDING),
    });
    assert.equal(bodies[0].transform_recipe_id, "tr_d400");
    assert.equal(bodies[0].transform_recipe_version, 3);
  });
});

describe("Transfer Studio Validate wiring", () => {
  it("both Validate calls send the binding the run will execute", () => {
    const page = readFileSync(
      path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../pages/TransferPage.tsx"),
      "utf8",
    );
    const planCall = page.slice(page.indexOf("await preflightTransferPlan("));
    assert.match(
      planCall.slice(0, planCall.indexOf(");")),
      /recipeBindingWire\(recipeBinding\)/,
      "the plan-scoped Validate must send the pinned recipe",
    );
    const runCall = page.slice(page.indexOf("pf = await runPreflight("));
    assert.match(
      runCall.slice(0, runCall.indexOf("});")),
      /\.\.\.recipeBindingWire\(recipeBinding\)/,
      "runPreflight must send the pinned recipe",
    );
  });
});
