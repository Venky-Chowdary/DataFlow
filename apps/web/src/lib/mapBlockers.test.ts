/**
 * Map gating contracts for a lossy type change on an existing destination column.
 * Run: npx --yes tsx --test apps/web/src/lib/mapBlockers.test.ts
 */
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  acknowledgeMappingRisk,
  applyDestTypeChange,
  clearExistingDestTypeOverride,
  isExistingDestTypeOverride,
  createNewRisksLockReview,
  editableFromPipelineMappings,
  mappingRequiresRiskAck,
  mappingRiskChipState,
  type EditableMapping,
} from "./mapping";
import { mapApprovalPendingCount, mapBlockerSummary, mapCanContinueToValidate, mappingBlocker } from "./mapBlockers";
import { isMappingReady, needsMappingReview } from "./columnWorkbench";
import { isApiPreflight, isLocalPreflight } from "./localPreflight";

const THRESHOLD = 0.85;

/** Existing physical INTEGER column receiving a DECIMAL(10,4) source. */
function lossyExistingDest(): EditableMapping {
  return {
    source: "order_amt",
    target: "order_amount",
    confidence: 0.93,
    inferredType: "DECIMAL(10,4)",
    destType: "INTEGER",
    sample: "12.3456",
    approved: false,
    existsInDestination: true,
    transform: "cast_integer",
    fidelity: "lossy_cast",
    fidelityReason: "DECIMAL(10,4) → INTEGER drops scale 4",
    typeNarrowing: true,
    requiresReview: true,
    reason: "Type path narrows: DECIMAL(10,4) → INTEGER",
  };
}

describe("lossy existing-destination mapping is not a dead end", () => {
  it("requires a risk contract and names the loss in the blocker", () => {
    const m = lossyExistingDest();
    assert.equal(mappingRequiresRiskAck(m), true);
    const blocker = mappingBlocker(m, THRESHOLD);
    assert.ok(blocker);
    assert.equal(blocker.code, "risk_ack_required");
    assert.match(blocker.title, /order_amt/);
    assert.match(blocker.title, /DECIMAL\(10,4\)/);
    assert.equal(blocker.clearableFromMap, true);
  });

  it("unlocks Validate when signed with a continuing policy", () => {
    const signed = acknowledgeMappingRisk(lossyExistingDest(), {
      executionPolicy: "QUARANTINE_ROW",
    });
    assert.equal(signed.riskAcknowledged, true);
    assert.equal(signed.approved, true);
    assert.equal(signed.requiresReview, false);
    assert.equal(isMappingReady(signed, THRESHOLD), true);
    assert.equal(needsMappingReview(signed, THRESHOLD), false);
    assert.equal(mappingRiskChipState(signed), "accepted");
    assert.equal(mappingBlocker(signed, THRESHOLD), null);
  });

  it("keeps Validate shut for a fail-closed policy and says why", () => {
    const signed = acknowledgeMappingRisk(lossyExistingDest(), {
      executionPolicy: "FAIL_JOB",
    });
    assert.equal(signed.riskAcknowledged, true);
    assert.equal(isMappingReady(signed, THRESHOLD), false);
    assert.equal(mappingRiskChipState(signed), "fail_closed");
    const blocker = mappingBlocker(signed, THRESHOLD);
    assert.ok(blocker);
    assert.equal(blocker.code, "fail_closed_contract");
    // UX-4: the policy is named in words, not as its wire code.
    assert.match(blocker.title, /Stop the whole job/);
    assert.doesNotMatch(blocker.title, /FAIL_JOB/);
  });

  it("re-signing a fail-closed row with a continuing policy clears it", () => {
    const failClosed = acknowledgeMappingRisk(lossyExistingDest(), {
      executionPolicy: "STOP_TABLE",
    });
    const resigned = acknowledgeMappingRisk(failClosed, {
      executionPolicy: "CAST_AND_CONTINUE",
    });
    assert.equal(isMappingReady(resigned, THRESHOLD), true);
    assert.equal(mappingBlocker(resigned, THRESHOLD), null);
  });
});

describe("overwrite recreate does not require a Risk Contract for a doomed carrier", () => {
  it("lets Approve reach Validate so G19 can hard-block unsigned", () => {
    const m = { ...lossyExistingDest(), liveCarrierDoomed: true };
    assert.equal(mappingRequiresRiskAck(m), false);
    const blocker = mappingBlocker(m, THRESHOLD);
    assert.ok(blocker);
    assert.equal(blocker.code, "approval_required");
    const approved = {
      ...m,
      approved: true,
      requiresReview: false,
    };
    assert.equal(isMappingReady(approved, THRESHOLD), true);
    assert.equal(mappingBlocker(approved, THRESHOLD), null);
  });

  it("still requires a Risk Contract on append into the live INTEGER", () => {
    const m = lossyExistingDest();
    assert.equal(m.liveCarrierDoomed, undefined);
    assert.equal(mappingRequiresRiskAck(m), true);
    assert.equal(mappingBlocker(m, THRESHOLD)?.code, "risk_ack_required");
  });
});

describe("an ALTER request on an existing physical column stays truthful", () => {
  it("does not change the physical type and cannot be signed away", () => {
    const requested = applyDestTypeChange(lossyExistingDest(), "DECIMAL(10,4)");
    assert.equal(requested.destType, "INTEGER");
    assert.equal(isExistingDestTypeOverride(requested), true);

    const signed = acknowledgeMappingRisk(requested, { executionPolicy: "QUARANTINE_ROW" });
    assert.equal(signed.riskAcknowledged, false);
    assert.equal(signed.approved, false);
    assert.match(signed.reason || "", /Risk Contract cannot cover an ALTER/);

    const blocker = mappingBlocker(requested, THRESHOLD);
    assert.ok(blocker);
    assert.equal(blocker.code, "existing_dest_type_override");
    assert.equal(blocker.clearableFromMap, false);
    assert.match(blocker.action, /ALTER|remap/i);
  });

  it("restoring the live physical type withdraws the ALTER request", () => {
    const requested = applyDestTypeChange(lossyExistingDest(), "DECIMAL(10,4)");
    const withdrawn = clearExistingDestTypeOverride(requested);
    assert.equal(isExistingDestTypeOverride(withdrawn), false);
    assert.doesNotMatch(withdrawn.reason || "", /cannot be changed from Map/);
    assert.doesNotMatch(withdrawn.reason || "", /requires ALTER or remap/);

    const signed = acknowledgeMappingRisk(withdrawn, { executionPolicy: "QUARANTINE_ROW" });
    assert.equal(signed.riskAcknowledged, true);
    assert.equal(isMappingReady(signed, THRESHOLD), true);
  });

  it("selecting the live type again is the same withdrawal", () => {
    const requested = applyDestTypeChange(lossyExistingDest(), "DECIMAL(10,4)");
    const withdrawn = applyDestTypeChange(requested, "INTEGER");
    assert.equal(isExistingDestTypeOverride(withdrawn), false);
    assert.equal(withdrawn.destType, "INTEGER");
  });
});

describe("mapBlockerSummary explains exactly what holds Continue", () => {
  it("is empty when nothing blocks", () => {
    const signed = acknowledgeMappingRisk(lossyExistingDest(), {
      executionPolicy: "QUARANTINE_ROW",
    });
    const summary = mapBlockerSummary([signed], THRESHOLD);
    assert.equal(summary.blockers.length, 0);
    assert.equal(summary.clearableFromMap, 0);
  });

  it("counts rows that cannot be cleared from Map separately", () => {
    const requested = applyDestTypeChange(lossyExistingDest(), "DECIMAL(10,4)");
    const missingTarget: EditableMapping = {
      ...lossyExistingDest(),
      source: "ship_city",
      target: "",
      fidelity: undefined,
      fidelityReason: undefined,
      typeNarrowing: undefined,
      reason: "",
    };
    const summary = mapBlockerSummary([requested, missingTarget], THRESHOLD);
    assert.equal(summary.blockers.length, 2);
    assert.equal(summary.clearableFromMap, 1);
    assert.match(summary.headline, /2/);
    assert.match(summary.detail, /order_amt/);
    assert.match(summary.detail, /ship_city/);
  });
});

describe("Map forward gate requires explicit approval", () => {
  it("keeps safe lossless rows out of Review but blocks Validate until approved", () => {
    const safeUnapproved: EditableMapping = {
      source: "order_id",
      target: "order_id",
      confidence: 0.99,
      inferredType: "INTEGER",
      destType: "INTEGER",
      existsInDestination: true,
      transform: "none",
      fidelity: "preserve",
      approved: false,
    };
    assert.equal(needsMappingReview(safeUnapproved, THRESHOLD), false);
    assert.equal(mapApprovalPendingCount([safeUnapproved]), 1);
    assert.equal(mapCanContinueToValidate([safeUnapproved], THRESHOLD), false);

    const approved = { ...safeUnapproved, approved: true };
    assert.equal(mapApprovalPendingCount([approved]), 0);
    assert.equal(mapCanContinueToValidate([approved], THRESHOLD), true);
  });
});

describe("informational create-new warnings do not lock review", () => {
  function noted(kind: string, severity: "warn" | "block"): EditableMapping {
    return {
      source: "ts",
      target: "ts",
      confidence: 0.97,
      inferredType: "TIMESTAMP",
      destType: "TIMESTAMP",
      fidelity: "preserve",
      approved: false,
      createNew: true,
      requiresReview: false,
      createNewRisks: [{ kind, severity, message: "domain note" }],
    };
  }

  it("a warn does not lock, and a block does", () => {
    const warn = noted("instant_range_cap", "warn");
    const block = noted("instant_range_cap", "block");
    assert.equal(createNewRisksLockReview(warn), false);
    assert.equal(mappingRequiresRiskAck(warn), false);
    assert.equal(needsMappingReview(warn, THRESHOLD), false);
    assert.equal(createNewRisksLockReview(block), true);
    assert.equal(mappingRequiresRiskAck(block), true);
    assert.equal(needsMappingReview(block, THRESHOLD), true);
    assert.equal(mappingBlocker(block, THRESHOLD)?.code, "risk_ack_required");
  });
});

describe("UUID to VARCHAR(36) on a typeless engine is not a fidelity loss", () => {
  it("scores 1.0 and is not flagged as losing fidelity", () => {
    const [row] = editableFromPipelineMappings([
      {
        source: "u",
        target: "u",
        confidence: 1,
        source_type: "uuid",
        target_type: "VARCHAR(36)",
        fidelity: "preserve",
        fidelity_reason: "uuid → VARCHAR(36) round-trips without loss.",
        reasoning: "the engine has no UUID type; values round-trip exactly but the UUID domain is not enforced.",
        create_new: true,
        assignment_strategy: "identity_passthrough",
        requires_review: false,
        create_new_risks: [{
          kind: "uuid_carrier_equivalent",
          severity: "warn",
          message: "the engine has no UUID type; the UUID domain is not enforced.",
        }],
      },
    ]);
    assert.equal(row.confidence, 1);
    assert.equal(row.requiresReview, false);
    assert.equal(mappingRequiresRiskAck(row), false);
    assert.equal(needsMappingReview(row, THRESHOLD), false);
    const blocker = mappingBlocker(row, THRESHOLD);
    assert.equal(blocker, null);
  });
});

describe("preflight identity", () => {
  it("treats a missing run id as neither local nor API", () => {
    assert.equal(isApiPreflight({}), false);
    assert.equal(isApiPreflight(null), false);
    assert.equal(isLocalPreflight({}), false);
  });

  it("separates browser preflight from API preflight", () => {
    assert.equal(isApiPreflight({ run_id: "pf_local_abc" }), false);
    assert.equal(isLocalPreflight({ run_id: "pf_local_abc" }), true);
    assert.equal(isApiPreflight({ run_id: "pf_9f2c1ab44de1" }), true);
    assert.equal(isLocalPreflight({ run_id: "pf_9f2c1ab44de1" }), false);
  });
});
