/**
 * Gate-8 hold-out accounting + pre-write honesty —
 * run: npx --yes tsx --test apps/web/src/components/transfer/gate8Expected.test.ts
 */
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { classifyGate8Status, gate8AppendIdentity, isGate8AppendDelta, isGate8AppendDeltaVerified, isGate8IdentityUnproven, isGate8KeyedBatch, isGate8PreWriteSimulation, isGate8SampleVerified, isGate8WriterAckOnly, presentMultiStreamGate8 } from "./gate8Status";

/** Mirror of Gate8ProofCard expected-dest math (quarantine hold-out). */
function gate8ExpectedDest(sourceRows: number, rejectedRows: number, coercedNullRows: number) {
  const heldOut = Math.max(rejectedRows - coercedNullRows, 0);
  return {
    heldOut,
    expectedRows: Math.max(sourceRows - heldOut, 0),
    delta: (target: number) => target - Math.max(sourceRows - heldOut, 0),
  };
}

describe("Gate-8 quarantine hold-out delta", () => {
  it("passes when dest == source − held_out", () => {
    const g = gate8ExpectedDest(3, 1, 0);
    assert.equal(g.heldOut, 1);
    assert.equal(g.expectedRows, 2);
    assert.equal(g.delta(2), 0);
  });

  it("does not warn on raw source−dest when quarantine held out", () => {
    const g = gate8ExpectedDest(3, 1, 0);
    // Raw delta source−dest would be −1 and look like a failure; expected delta is 0.
    assert.equal(2 - 3, -1);
    assert.equal(g.delta(2), 0);
  });

  it("coerce_null does not lower expected dest count", () => {
    const g = gate8ExpectedDest(3, 1, 1);
    assert.equal(g.heldOut, 0);
    assert.equal(g.expectedRows, 3);
    assert.equal(g.delta(3), 0);
  });
});

describe("Gate-8 pre-write simulation honesty", () => {
  it("treats preview reconciliation as pre-write, not verified", () => {
    assert.equal(
      isGate8PreWriteSimulation({
        passed: true,
        preview: true,
        phase: "pre_write_simulation",
        source_rows: 25,
        target_rows: 0,
        message: "Pre-write simulation only",
      }),
      true,
    );
  });

  it("does not treat post-write proof with checksums as pre-write", () => {
    assert.equal(
      isGate8PreWriteSimulation({
        passed: true,
        source_rows: 100,
        target_rows: 100,
        source_checksum: "abc123",
        target_checksum: "abc123",
      }),
      false,
    );
  });

  it("treats writer-checksum-only fallback as pending, not verified", () => {
    assert.equal(
      isGate8PreWriteSimulation({
        passed: false,
        preview: true,
        phase: "post_write_pending",
        post_write_pending: true,
        target_checksum: "writer-digest",
        message: "Writer checksum captured — independent Gate-8 source/destination compare still pending",
      }),
      true,
    );
    // Defense: duplicated writer digest must not look verified.
    assert.equal(
      isGate8PreWriteSimulation({
        passed: true,
        source_checksum: "same",
        target_checksum: "same",
        message: "Writer checksum captured — full Gate-8 sample compare may still be loading",
      }),
      true,
    );
  });

  it("treats writer-ack phase as not Verified", () => {
    assert.equal(
      isGate8WriterAckOnly({
        passed: true,
        phase: "post_write_writer_ack",
        source_checksum: "abc",
        target_checksum: "",
        message: "Transfer verified by writer: 10 rows written (read-back verifier not available)",
      }),
      true,
    );
  });

  it("classifyGate8Status labels independent source re-read as full pass", () => {
    const view = classifyGate8Status({
      passed: true,
      phase: "post_write_verified",
      assurance_level: "full_checksum",
      coverage: "full_checksum",
      source_checksum: "aaa",
      target_checksum: "aaa",
      source_checksum_provenance: "independent_source_reread",
      migration_proven: true,
    });
    assert.equal(view.fullPass, true);
    assert.equal(view.tone, "ok");
    assert.match(view.label, /independent re-read/i);
  });

  it("classifyGate8Status never labels write-pass dest read-back as Passed", () => {
    const view = classifyGate8Status({
      passed: true,
      phase: "post_write_write_pass",
      assurance_level: "write_pass_dest_readback",
      coverage: "write_pass_dest_readback",
      source_checksum: "aaa",
      target_checksum: "aaa",
      migration_proven: false,
      message: "Destination read-back matches the write-pass fingerprint (150000 rows).",
    });
    assert.equal(view.fullPass, false);
    assert.equal(view.tone, "warn");
    assert.match(view.label, /write-pass/i);
  });

  it("classifyGate8Status never labels writer-ack as Passed", () => {
    const view = classifyGate8Status({
      passed: true,
      phase: "post_write_writer_ack",
      message: "Transfer verified by writer: 10 rows written (read-back verifier not available)",
    });
    assert.equal(view.label, "Writer ack");
    assert.equal(view.fullPass, false);
    assert.equal(view.tone, "warn");
  });

  it("classifyGate8Status never labels file-export unproven as Passed", () => {
    const view = classifyGate8Status({
      passed: true,
      unproven: true,
      skipped_readback: true,
      migration_proven: false,
      coverage: "none",
      message: "File export checksum recorded (no destination read-back)",
    });
    assert.equal(view.label, "Unproven (no read-back)");
    assert.equal(view.fullPass, false);
    assert.equal(view.tone, "warn");
  });
});

describe("Gate-8 identity-proof honesty", () => {
  it("flags a no-primary-key reconcile as unproven identity", () => {
    assert.equal(
      isGate8IdentityUnproven({
        passed: false,
        verification_mode: "unproven_identity",
        identity: { column: null, proven: false, reason: "primary_key required" },
        sample_compare: { passed: false, compared: 0, mismatches: [], alignment: "unproven_identity" },
      }),
      true,
    );
  });

  it("flags duplicate/null keys as positional-only, never a clean pass", () => {
    const report = {
      passed: true,
      verification_mode: "positional_only",
      identity: { column: "id", proven: false, reason: "null or duplicate identity values" },
      sample_compare: {
        passed: true,
        compared: 10,
        mismatches: [],
        alignment: "positional_only",
        identity_warning: "weak or non-unique primary key — fidelity is sample/positional only",
      },
    };
    assert.equal(isGate8IdentityUnproven(report), true);
    const view = classifyGate8Status(report);
    assert.equal(view.label, "Unproven identity");
    assert.equal(view.fullPass, false);
    assert.equal(view.tone, "warn");
  });

  it("does not flag a genuinely key-aligned reconcile", () => {
    const report = {
      passed: true,
      verification_mode: "key_aligned",
      identity: { column: "id", proven: true, provenance: "explicit" },
      source_checksum: "abc",
      target_checksum: "abc",
      sample_compare: { passed: true, compared: 10, mismatches: [], alignment: "key_aligned" },
    };
    assert.equal(isGate8IdentityUnproven(report), false);
    assert.equal(classifyGate8Status(report).fullPass, false);
    assert.equal(classifyGate8Status(report).label, "Unproven");
  });
});

describe("Gate-8 skipped-row accounting", () => {
  /** Mirror of the card's expected-dest math including LSN-guard skips. */
  function expectedDest(source: number, rejected: number, coerced: number, skipped: number) {
    const heldOut = Math.max(rejected - coerced, 0);
    return Math.max(source - heldOut - skipped, 0);
  }

  it("LSN-guard skips do not read as a shortfall", () => {
    // 100 source, 10 intentionally skipped on CDC redelivery, 90 written.
    assert.equal(expectedDest(100, 0, 0, 10), 90);
    assert.equal(90 - expectedDest(100, 0, 0, 10), 0);
    // Without rows_skipped the card showed a −10 warn delta on a clean pass.
    assert.equal(90 - expectedDest(100, 0, 0, 0), -10);
  });

  it("combines quarantine hold-outs and skips", () => {
    assert.equal(expectedDest(100, 5, 0, 10), 85);
  });
});

describe("Gate-8 sample-verified reverse-ETL honesty", () => {
  it("upgrades keyed sample proof above writer-ack", () => {
    const report = {
      passed: true,
      phase: "post_write_sample_verified",
      source_checksum: "abc",
      target_checksum: "",
      message: "Gate-8 sample-verified 4 key-aligned field(s) for 'hubspot'",
      sample_compare: { passed: true, compared: 4, mismatches: [] },
    };
    assert.equal(isGate8SampleVerified(report), true);
    assert.equal(isGate8WriterAckOnly(report), false);
    const view = classifyGate8Status(report);
    assert.equal(view.label, "Sample verified");
    assert.equal(view.tone, "warn");
    // Sample is not population / full-checksum proof.
    assert.equal(view.fullPass, false);
  });

  it("checksum mismatch with sample authority is sample, not fullPass", () => {
    const report = {
      passed: true,
      phase: "post_write_sample_verified",
      source_checksum: "aaa",
      target_checksum: "bbb",
      message:
        "Sample-only assurance: 5 key-aligned row(s) compared (10 rows; whole-table checksums differed). Population / full-checksum fidelity NOT proven — sample coverage only.",
      sample_compare: { passed: true, compared: 5, mismatches: [] },
      coverage: "sample",
      checksum_match: false,
      population_proof: false,
      assurance_level: "sample",
    };
    assert.equal(isGate8SampleVerified(report), true);
    const view = classifyGate8Status(report);
    assert.equal(view.label, "Sample verified");
    assert.equal(view.tone, "warn");
    assert.equal(view.fullPass, false);
  });

  it("strict full append dest-before is append delta, not checksum fail or Verified", () => {
    const report = {
      passed: true,
      phase: "post_write_row_count",
      coverage: "row_count",
      assurance_level: "row_count",
      checksum_scope: "whole_table_not_comparable",
      source_checksum: "aaa",
      target_checksum: "bbb",
      checksum_match: false,
      migration_proven: false,
      source_rows: 200,
      target_rows: 300,
      message: "Append delta verified (200 row(s) appended: 100 → 300). Whole-table digests are not comparable.",
    };
    assert.equal(isGate8AppendDelta(report), true);
    assert.equal(isGate8AppendDelta(undefined), false);
    assert.equal(isGate8KeyedBatch(undefined), false);
    const view = classifyGate8Status(report);
    assert.equal(view.label, "Append delta");
    assert.equal(view.tone, "warn");
    assert.equal(view.fullPass, false);
  });

  it("dest-before identity is dest after − dest before, not dest − source", () => {
    const id = gate8AppendIdentity({
      passed: true,
      source_rows: 200,
      target_rows: 300,
      target_rows_before: 100,
      checksum_scope: "whole_table_not_comparable",
    });
    assert.equal(id.destBefore, 100);
    assert.equal(id.destAfter, 300);
    assert.equal(id.written, 200);
    assert.equal(id.expected, 200);
    assert.equal(id.deltaOk, true);
  });

  it("last-stream checksum is not an independent re-read of the job", () => {
    const stored = {
      passed: true,
      phase: "post_write_verified",
      assurance_level: "full_checksum",
      coverage: "full_checksum",
      source_checksum: "aaa",
      target_checksum: "aaa",
      source_checksum_provenance: "independent_source_reread",
      source_rows: 2,
      target_rows: 2,
      migration_proven: true,
      message: "Row fidelity verified — source and target checksums match (2 rows)",
    };
    const presented = presentMultiStreamGate8(stored, {
      multi_stream: true,
      streams: [
        { name: "customers", row_accounting: { dest_count: 2, balanced: true } },
        { name: "orders", row_accounting: { dest_count: 2, balanced: true } },
      ],
    });
    assert.equal(presented?.job_dest_count, 4);
    assert.equal(presented?.checksum_scope, "last_stream");
    const view = classifyGate8Status(presented);
    assert.equal(view.fullPass, false);
    assert.equal(view.tone, "warn");
    assert.equal(view.label, "Last stream checksum");
  });

  it("leaves a single-table full checksum as an independent re-read", () => {
    const report = {
      passed: true,
      assurance_level: "full_checksum",
      coverage: "full_checksum",
      source_checksum_provenance: "independent_source_reread",
      source_checksum: "abc",
      target_checksum: "abc",
      source_rows: 2,
      target_rows: 2,
    };
    assert.equal(presentMultiStreamGate8(report, { multi_stream: false, streams: [] }), report);
    const view = classifyGate8Status(report);
    assert.equal(view.fullPass, true);
    assert.equal(view.label, "Independent re-read");
  });

  it("accepts a declared verify-time population digest as full proof", () => {
    const report = {
      passed: true,
      phase: "post_write_verified",
      coverage: "full_checksum",
      checksum_scope: "verify_time_population_digest",
      source_checksum_provenance: "independent_source_reread",
      source_checksum: "abc",
      target_checksum: "abc",
    };
    const view = classifyGate8Status(report);
    assert.equal(view.fullPass, true);
    assert.equal(view.label, "Independent re-read");
  });

  it("keyed-batch extra dest is batch verified, not fullPass", () => {
    const report = {
      passed: true,
      phase: "post_write_verified",
      coverage: "full_checksum",
      checksum_scope: "written_batch_keys",
      source_checksum: "abc",
      target_checksum: "abc",
      checksum_match: true,
      population_proof: false,
      source_rows: 200,
      target_rows: 300,
      target_rows_before: 100,
    };
    assert.equal(isGate8KeyedBatch(report), true);
    const view = classifyGate8Status(report);
    assert.equal(view.label, "Batch verified");
    assert.equal(view.fullPass, false);
  });
});


describe("classifyGate8Status unverified business rules", () => {
  it("passed + unproven is never green", () => {
    const view = classifyGate8Status({
      passed: true,
      unproven: true,
      unverified_rules: [{ rule_id: "uniq-email", reason: "count_error" }],
      source_rows: 3,
      target_rows: 3,
    } as never);
    assert.equal(view.tone, "warn");
    assert.equal(view.fullPass, false);
    assert.notEqual(view.label, "Passed");
  });
});

describe("D335: an unmeasured watermark boundary is never 'Append delta verified'", () => {
  const base = {
    passed: true,
    checksum_scope: "whole_table_not_comparable",
    source_rows: 2,
    target_rows: 12,
    target_rows_before: 10,
    message: "Append delta verified (2 row(s) appended: 10 → 12).",
  };
  it("a clean append is still called verified", () => {
    assert.equal(isGate8AppendDeltaVerified(base), true);
  });
  it("an unmeasured boundary check or a failed report is not", () => {
    assert.equal(isGate8AppendDeltaVerified({ ...base, boundary_check: { status: "unmeasured" } } as never), false);
    assert.equal(isGate8AppendDeltaVerified({ ...base, passed: false }), false);
    assert.equal(isGate8AppendDeltaVerified({ ...base, boundary_check: { status: "accepted" } } as never), false);
  });
  it("a peer left out unverified at a legacy watermark is not (MED-D)", () => {
    const unverified = { status: "unverified", keys: [{ k: "3" }], count: 1 };
    assert.equal(isGate8AppendDeltaVerified({ ...base, boundary_check: unverified } as never), false);
    assert.equal(isGate8AppendDeltaVerified({ ...base, boundary_check: { status: "UNVERIFIED" } } as never), false);
  });
});
