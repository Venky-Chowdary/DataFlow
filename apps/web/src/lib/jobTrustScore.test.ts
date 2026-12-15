/**
 * Run: npx --yes tsx --test apps/web/src/lib/jobTrustScore.test.ts
 */
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { computeJobTrustScore, presentedJobTrust } from "./jobTrustScore.js";

function provenReconciliation() {
  return {
    passed: true,
    assurance_level: "full_checksum",
    coverage: "full_checksum",
    checksum_scope: "whole_table",
    source_checksum_provenance: "independent_source_reread",
    source_checksum: "abc",
    target_checksum: "abc",
    phase: "post_write",
    identity_hash_aligned: true,
  };
}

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

describe("computeJobTrustScore", () => {
  it("scores a clean completed job highly", () => {
    const t = computeJobTrustScore({
      status: "completed",
      records_processed: 1000,
      rejected_rows: 0,
      coerced_null_rows: 0,
      reconciliation: {
        passed: true,
        assurance_level: "full_checksum",
        source_checksum_provenance: "independent_source_reread",
        source_checksum: "aaa",
        target_checksum: "aaa",
        phase: "post_write_verified",
        identity_hash_aligned: true,
      },
      mapping_proof: { mapping_hash: "map-1" },
      connector_versions: { source: "psycopg 3.2.1", destination: "snowflake-connector 3.6.0" },
    });
    assert.ok(t.score >= 90);
    assert.equal(t.grade, "A");
    assert.equal(t.next_action.code, "ok");
  });

  it("shows the server 100 A for a ddl hash that lives only on the preflight bundle", () => {
    const job = {
      status: "completed",
      records_processed: 1000,
      rejected_rows: 0,
      reconciliation: provenReconciliation(),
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
      records_processed: 1000,
      rejected_rows: 0,
      reconciliation: provenReconciliation(),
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

  it("does not grade-A on passed without full_checksum assurance", () => {
    const t = computeJobTrustScore({
      status: "completed",
      records_processed: 1000,
      rejected_rows: 0,
      reconciliation: { passed: true },
    });
    assert.ok(t.score <= 89);
    assert.notEqual(t.grade, "A");
  });

  it("drops score on quarantine and points next action", () => {
    const t = computeJobTrustScore({
      status: "completed_with_quarantine",
      records_processed: 100,
      rejected_rows: 40,
      reconciliation: { passed: true },
    });
    assert.ok(t.score < 85);
    assert.equal(t.next_action.code, "quarantine");
  });

  it("caps score on lease conflict", () => {
    const t = computeJobTrustScore({
      status: "failed",
      records_processed: 0,
      cdc_lease_conflict: true,
      reconciliation: { passed: false },
    });
    assert.ok(t.score <= 35);
    assert.equal(t.next_action.code, "lease");
  });

  it("caps score on CDC cursor gap and prefers reset watermark", () => {
    const t = computeJobTrustScore({
      status: "failed",
      records_processed: 10,
      cdc_cursor_gap: true,
      reconciliation: { passed: false },
    });
    assert.ok(t.score <= 28);
    assert.equal(t.cursor_gap, true);
    assert.equal(t.next_action.code, "cursor_gap");
    assert.match(t.next_action.label, /Reset/);
  });

  it("when_needed cursor gap tells the operator Resume will snapshot", () => {
    const t = computeJobTrustScore({
      status: "failed",
      records_processed: 10,
      cdc_cursor_gap: true,
      snapshot_mode: "when_needed",
      reconciliation: { passed: false },
    });
    assert.equal(t.next_action.code, "cursor_gap");
    assert.match(t.next_action.label, /Resume/);
    assert.match(t.next_action.detail, /migration_proven/);
  });

  it("treats cdc_ct_gap error_code as a cursor gap", () => {
    const t = computeJobTrustScore({
      status: "failed",
      records_processed: 10,
      error_code: "cdc_ct_gap",
      snapshot_mode: "when_needed",
      reconciliation: { passed: false },
    });
    assert.equal(t.cursor_gap, true);
    assert.equal(t.next_action.code, "cursor_gap");
    assert.match(t.next_action.label, /Resume/);
  });

  it("treats cdc_oplog_gap error_code as a cursor gap", () => {
    const t = computeJobTrustScore({
      status: "failed",
      records_processed: 10,
      error_code: "cdc_oplog_gap",
      snapshot_mode: "when_needed",
      reconciliation: { passed: false },
    });
    assert.equal(t.cursor_gap, true);
    assert.equal(t.next_action.code, "cursor_gap");
    assert.match(t.next_action.label, /Resume/);
  });

  it("caps completeness when Gate-8 reconcile is missing", () => {
    const withRecon = computeJobTrustScore({
      status: "completed",
      records_processed: 1000,
      rejected_rows: 0,
      reconciliation: {
        passed: true,
        assurance_level: "full_checksum",
        source_checksum: "a",
        target_checksum: "a",
      },
    });
    const without = computeJobTrustScore({
      status: "completed",
      records_processed: 1000,
      rejected_rows: 0,
    });
    assert.ok(without.score < withRecon.score);
    assert.ok(without.score <= 84);
    const completeness = without.factors.find((f) => f.id === "completeness");
    assert.ok(completeness && (completeness.score as number) <= 82);
  });

  it("does not treat writer-ack as full Gate-8 pass", () => {
    const full = computeJobTrustScore({
      status: "completed",
      records_processed: 1000,
      rejected_rows: 0,
      reconciliation: {
        passed: true,
        phase: "post_write_verified",
        assurance_level: "full_checksum",
        source_checksum: "a",
        target_checksum: "a",
      },
    });
    const ack = computeJobTrustScore({
      status: "completed",
      records_processed: 1000,
      rejected_rows: 0,
      reconciliation: {
        passed: true,
        phase: "post_write_writer_ack",
        assurance_level: "writer_ack",
        message: "Transfer verified by writer: 10 rows written (read-back verifier not available)",
        source_checksum: "abc",
      },
    });
    assert.ok(ack.score < full.score);
    assert.notEqual(ack.grade, "A");
    const factor = ack.factors.find((f) => f.id === "reconcile");
    assert.ok(factor?.note.toLowerCase().includes("writer"));
    assert.ok((factor?.score as number) <= 58);
    assert.equal(ack.next_action.code, "identity_key");
    assert.doesNotMatch(ack.next_action.label, /investigate/i);
  });

  it("completed write-pass 1M append does not tell the operator to re-run Validate", () => {
    const t = computeJobTrustScore({
      status: "completed",
      records_processed: 1_000_000,
      rejected_rows: 0,
      reconciliation: {
        passed: true,
        phase: "post_write_write_pass",
        assurance_level: "write_pass_dest_readback",
        source_checksum: "ddbe7569",
        target_checksum: "ddbe7569",
        migration_proven: false,
      },
    });
    assert.equal(t.next_action.code, "identity_key");
    assert.doesNotMatch(t.next_action.label, /investigate/i);
    assert.match(t.next_action.detail, /will not upgrade/i);
  });

  it("caps sample and file-export unproven below grade A", () => {
    const sample = computeJobTrustScore({
      status: "completed",
      records_processed: 1000,
      rejected_rows: 0,
      reconciliation: {
        passed: true,
        assurance_level: "sample",
        phase: "post_write_sample_verified",
      },
    });
    assert.ok(sample.score <= 89);
    assert.notEqual(sample.grade, "A");
    const exportJob = computeJobTrustScore({
      status: "completed",
      records_processed: 10,
      rejected_rows: 0,
      reconciliation: {
        passed: true,
        unproven: true,
        skipped_readback: true,
        phase: "post_write_skipped",
        assurance_level: "none",
        message: "File/object export wrote successfully — Gate-8 cell fidelity unproven",
      },
    });
    const factor = exportJob.factors.find((f) => f.id === "reconcile");
    assert.ok((factor?.score as number) <= 45);
    assert.ok(factor?.note.toLowerCase().includes("unproven"));
  });

  it("an engine-computed digest labelled full_checksum earns no full-checksum credit (QA4)", () => {
    const score = computeJobTrustScore({
      status: "completed",
      sync_mode: "cdc",
      destination_type: "postgresql",
      reconciliation: {
        passed: true,
        phase: "post_write",
        assurance_level: "full_checksum",
        source_checksum: "9c41",
        target_checksum: "9c41",
        source_checksum_provenance: "engine_population",
      },
    });
    const reconcile = score.factors.find((f) => f.id === "reconcile");
    assert.doesNotMatch(String(reconcile?.note), /full checksum reconcile passed/i);
    assert.notEqual(score.grade, "A");
  });

  it("CDC source-image reconcile is not a full checksum pass (same verdict as the Gate-8 tile)", () => {
    const score = computeJobTrustScore({
      status: "completed",
      sync_mode: "cdc",
      reconciliation: {
        passed: true,
        assurance_level: "full_checksum",
        checksum_scope: "cdc_source_image_values",
        source_checksum: "f1e2d3",
        target_checksum: "f1e2d3",
      },
    });
    const reconcile = score.factors.find((f) => f.id === "reconcile");
    assert.ok(reconcile);
    assert.doesNotMatch(reconcile.note, /full checksum reconcile passed/i);
  });

  it("does not treat append dest-before delta as full checksum Verified", () => {
    const append = computeJobTrustScore({
      status: "completed",
      records_processed: 200,
      rejected_rows: 0,
      reconciliation: {
        passed: true,
        phase: "post_write_row_count",
        assurance_level: "row_count",
        coverage: "row_count",
        checksum_scope: "whole_table_not_comparable",
        source_checksum: "aaa",
        target_checksum: "bbb",
        checksum_match: false,
        migration_proven: false,
        message: "Append delta verified (200 row(s) appended: 100 → 300).",
      },
    });
    const factor = append.factors.find((f) => f.id === "reconcile");
    assert.ok(factor?.note.toLowerCase().includes("append delta"));
    assert.notEqual(append.grade, "A");
    assert.ok(append.score <= 89);
    assert.equal(append.next_action.code, "append_delta");
    assert.doesNotMatch(append.next_action.label, /investigate/i);
  });

  it("keyed append delta does not claim the destination grew", () => {
    const keyed = computeJobTrustScore({
      status: "completed",
      records_processed: 3,
      rejected_rows: 0,
      destination_summary: { duplicate_policy: "dedupe_skip" },
      reconciliation: {
        passed: true,
        phase: "post_write_row_count",
        assurance_level: "row_count",
        coverage: "row_count",
        checksum_scope: "whole_table_not_comparable",
        checksum_match: false,
        migration_proven: false,
      },
    });
    assert.equal(keyed.next_action.code, "append_delta");
    assert.doesNotMatch(keyed.next_action.detail, /grew/i);
    assert.match(keyed.next_action.detail, /Duplicate rows/);
  });

  it("closed quarantine ledger does not keep Review quarantine as next action", () => {
    const t = computeJobTrustScore({
      status: "completed_with_quarantine",
      records_processed: 100,
      rejected_rows: 40,
      quarantine_closure: { verdict: "closed", open_count: 0, promoted_count: 40 },
      reconciliation: {
        passed: true,
        assurance_level: "full_checksum",
        source_checksum_provenance: "independent_source_reread",
        source_checksum: "a",
        target_checksum: "a",
      },
    });
    const q = t.factors.find((f) => f.id === "quarantine");
    assert.equal(q?.score, 100);
    assert.equal(t.next_action.code, "quarantine_closed");
  });
  it("states quarantine share of rows read, not of rows written", () => {
    const t = computeJobTrustScore({
      status: "completed_with_quarantine",
      records_processed: 1,
      rejected_rows: 2,
      destination_summary: { source_row_count: 3, rows_written: 1, rejected_rows: 2 },
    });
    const q = t.factors.find((f) => f.id === "quarantine");
    assert.match(String(q?.note), /2 open quarantined \(66\.7% of rows read\)/);
  });
  it("states quarantine share of rows read, not of rows written (conservation ledger rows_read)", () => {
    const t = computeJobTrustScore({
      status: "completed_with_quarantine",
      records_processed: 1,
      rejected_rows: 2,
      destination_summary: { rows_written: 1, rejected_rows: 2, row_accounting: { rows_read: 3, rows_quarantined: 2 } },
    });
    const q = t.factors.find((f) => f.id === "quarantine");
    assert.match(String(q?.note), /2 open quarantined \(66\.7% of rows read\)/);
  });
});
