/**
 * Discover test files explicitly so the suite works without shell glob expansion.
 * On Windows, split long command lines without invoking cmd.exe.
 */
import { spawn } from "node:child_process";
import { readdirSync } from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { fileURLToPath } from "node:url";

const WEB = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const SRC = path.join(WEB, "src");
const require = createRequire(import.meta.url);
const WINDOWS_COMMAND_LIMIT = 30000;

export function testFiles(dir) {
  const out = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) out.push(...testFiles(full));
    else if (/\.test\.tsx?$/.test(entry.name)) out.push(full);
  }
  return out;
}

// Account conservatively for Windows quoting, including escaped backslashes.
function commandLength(args) {
  return args.reduce((length, arg) => length + 2 * arg.length + 3, 0);
}

export function batchFiles(files, fixedArgs, limit = WINDOWS_COMMAND_LIMIT) {
  const batches = [];
  let batch = [];
  let size = commandLength(fixedArgs);
  for (const file of files) {
    const fileSize = commandLength([file]);
    if (size + fileSize > limit) {
      if (batch.length === 0) throw new Error("Test runner arguments exceed the Windows command-line limit");
      batches.push(batch);
      batch = [];
      size = commandLength(fixedArgs);
      if (size + fileSize > limit) throw new Error("Test runner arguments exceed the Windows command-line limit");
    }
    batch.push(file);
    size += fileSize;
  }
  if (batch.length) batches.push(batch);
  return batches;
}

// These options operate on the entire suite, so repeating them per batch would
// silently change their meaning or overwrite their output.
const suiteWideOption = /^--(?:test-shard|test-rerun-failures|test-global-setup|test-reporter-destination|experimental-test-coverage|test-coverage-(?:branches|functions|lines))(?:=|$)/;

export function planBatches(files, fixedArgs, argv, platform, limit = WINDOWS_COMMAND_LIMIT) {
  const batches = platform === "win32" ? batchFiles(files, fixedArgs, limit) : [files];
  if (batches.length > 1 && argv.some((arg) => suiteWideOption.test(arg))) {
    throw new Error("Cannot use suite-wide test options when the Windows command line requires multiple batches.");
  }
  return batches;
}

export async function runBatches(executable, args, batches, spawnChild = spawn) {
  let failed = false;
  for (const batch of batches) {
    const result = await new Promise((resolve) => {
      const child = spawnChild(executable, [...args, ...batch], { cwd: WEB, stdio: "inherit" });
      child.once("error", (error) => {
        console.error(`Unable to start web tests: ${error.message}`);
        resolve(1);
      });
      child.once("exit", (code, signal) => resolve(signal ? 1 : (code ?? 1)));
    });
    if (result !== 0) failed = true;
  }
  return failed ? 1 : 0;
}

export async function main(argv = process.argv.slice(2)) {
  const files = testFiles(SRC).sort();
  if (files.length === 0) {
    console.error(`No test files found under ${SRC}`);
    return 1;
  }

  const args = [require.resolve("tsx/cli"), "--tsconfig", path.join(WEB, "tsconfig.tests.json"), "--test", ...argv];
  const batches = planBatches(files, [process.execPath, ...args], argv, process.platform);
  if (batches.length > 1) console.error(`Running ${files.length} test files in ${batches.length} batches.`);
  return runBatches(process.execPath, args, batches);
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main().then((code) => { process.exitCode = code; }).catch((error) => {
    console.error(`Web test runner failed: ${error.message}`);
    process.exitCode = 1;
  });
}
