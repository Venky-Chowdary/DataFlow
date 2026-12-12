import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { test } from "node:test";
import { batchFiles, planBatches, runBatches } from "./run-tests.mjs";

test("batching preserves sorted input exactly and respects the command limit", () => {
  const fixed = ["node", "test runner", "--test"];
  const files = ["C:\\path with spaces\\one.test.ts", "C:\\two.test.ts", "C:\\three.test.ts"];
  const limit = 120;
  const batches = batchFiles(files, fixed, limit);
  assert.ok(batches.length > 1);
  assert.deepEqual(batches.flat(), files);
  for (const batch of batches) {
    assert.ok([...fixed, ...batch].reduce((n, arg) => n + 2 * arg.length + 3, 0) <= limit);
  }
});

test("batching rejects an argument that cannot fit", () => {
  assert.throws(() => batchFiles(["a".repeat(100)], ["node"], 100), /command-line limit/);
});

test("suite-wide options are rejected only when batching would change their meaning", () => {
  const files = ["a".repeat(30), "b".repeat(30)];
  for (const option of ["--test-shard=1/2", "--experimental-test-coverage", "--test-reporter-destination"]) {
    assert.throws(() => planBatches(files, ["node"], [option], "win32", 100), /suite-wide/);
    assert.deepEqual(planBatches(files, ["node"], [option], "linux", 100), [files]);
  }
  assert.equal(planBatches(files, ["node"], ["--test-name-pattern=example"], "win32", 100).length, 2);
});

test("all batches run and a failure cannot be hidden by later success", async () => {
  const calls = [];
  const spawn = (exe, args, options) => {
    calls.push({ exe, args, options });
    const child = new EventEmitter();
    queueMicrotask(() => child.emit("exit", calls.length === 1 ? 1 : 0, null));
    return child;
  };
  assert.equal(await runBatches("node", ["--test"], [["one"], ["two"]], spawn), 1);
  assert.deepEqual(calls.map(({ args }) => args), [["--test", "one"], ["--test", "two"]]);
  assert.ok(calls.every(({ options }) => options.shell === undefined));
});

test("signals and process start errors fail the run", async () => {
  const spawn = (_exe, args) => {
    const child = new EventEmitter();
    queueMicrotask(() => {
      if (args.at(-1) === "signal") child.emit("exit", null, "SIGTERM");
      else child.emit("error", new Error("spawn failed"));
    });
    return child;
  };
  assert.equal(await runBatches("node", [], [["signal"], ["error"]], spawn), 1);
  assert.equal(await runBatches("node", [], [["ok"]], (_exe, _args) => {
    const child = new EventEmitter();
    queueMicrotask(() => child.emit("exit", 0, null));
    return child;
  }), 0);
});
