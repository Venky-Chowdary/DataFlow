import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, it } from "node:test";

const page = readFileSync(
  join(dirname(fileURLToPath(import.meta.url)), "TransferPage.tsx"),
  "utf8",
);

describe("Map's destination-probe note (D321)", () => {
  it("is cleared wherever the mappings it describes are reset", () => {
    const lines = page.split("\n");
    const resets = lines
      .map((line, i) => (line.trim() === "setColumnMappings([]);" ? i : -1))
      .filter((i) => i >= 0);
    assert.ok(resets.length >= 2, "expected the source and fresh-transfer mapping resets");
    for (const i of resets) {
      const near = lines.slice(Math.max(0, i - 3), i + 4).join("\n");
      assert.match(
        near,
        /setMapProbeNotes\(\[\]\)/,
        `mappings reset at TransferPage.tsx:${i + 1} without clearing the Map note`,
      );
    }
  });
});
