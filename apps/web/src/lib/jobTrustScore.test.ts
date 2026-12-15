/**
 * Run: npx --yes tsx --tsconfig tsconfig.tests.json --test apps/web/src/lib/jobTrustScore.test.ts
 */
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { presentedJobTrust } from "./jobTrustScore.js";

function serverTrust() {
  return {
    score: 100,
    grade: "A",
    tone: "ok" as const,
    confidence: "high" as const,
    factors: [],
    next_action: { code: "ok", label: "Trust posture healthy", detail: "No action required from composite factors." },
  };
}

describe("presentedJobTrust", () => {
  it("shows the server 100 A for a ddl hash that lives only on the preflight bundle", () => {
    const job = {
      status: "completed",
      preflight: { proof_bundle: { ddl_identity: { ddl_identity_hash: "ddl-abc" } } },
      connector_versions: { source: "psycopg 3.2.1", destination: "snowflake-connector 3.6.0" },
      trust: serverTrust(),
    };
    const shown = presentedJobTrust(job);
    assert.equal(shown.score, 100);
    assert.equal(shown.grade, "A");
    const { trust: _trust, ...withoutServer } = job;
    assert.equal(presentedJobTrust(withoutServer).grade, "pending");
  });

  it("shows the server 100 A when format names sit on the job and releases sit on the destination", () => {
    const job = {
      status: "completed",
      mapping_proof: { mapping_hash: "map-abc" },
      connector_versions: { source: "postgres", destination: "snowflake" },
      destination_summary: {
        connector_versions: { source: "psycopg 3.2.1", destination: "snowflake-connector 3.6.0" },
      },
      trust: serverTrust(),
    };
    const shown = presentedJobTrust(job);
    assert.equal(shown.score, 100);
    assert.equal(shown.grade, "A");
    const arabic = presentedJobTrust({
      ...job,
      destination_summary: {
        connector_versions: { source: "psycopg ٣.٢.١", destination: "snowflake-connector ٣.٦.٠" },
      },
      trust: serverTrust(),
    });
    assert.equal(arabic.score, 100);
    assert.equal(arabic.grade, "A");
    const { trust: _trust, ...withoutServer } = job;
    assert.equal(presentedJobTrust(withoutServer).grade, "pending");
  });
});
