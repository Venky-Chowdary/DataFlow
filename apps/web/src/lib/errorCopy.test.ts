/**
 * errorCopy reads the API's error envelope by code (services/error_taxonomy.py).
 * ERR-36..ERR-40: no page guesses a cause from error text, the reference is
 * split out for its own chip, and a 502/504 names the caller's operation.
 */
import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { apiErrorFrom, gatewayTimeoutCopy, operationName, supersedingPreflightRun } from "./api";
import {
  connectorLaneBusyCopy,
  mapProbeFallbackNotes,
  retryAfterSeconds,
  errorCodeOf,
  errorTitle,
  isCapacityError,
  isConnectionError,
  isDuplicateKeyError,
  isMissingObjectError,
  isUploadExpired,
  jobFailureCopy,
  readErrorEnvelope,
  splitReference,
} from "./errorCopy";
import { inferTransferFailureHint, isDestinationCapacityFailure } from "./transferFailure";

const ENVELOPE = {
  error: {
    code: "access.source_read_denied",
    title: "Source read not permitted",
    message: "Datawrap couldn't read table \"orders\" on the source: the connection's database role doesn't have SELECT on it.",
    action: { label: "Grant SELECT on the table to the source connection's role, then run again.", ui: "open_source", api: "" },
    object: { table: "orders", side: "source" },
    retriable: false,
    reference: "8f2c4d1e9a7b4c3d",
  },
  detail: "Datawrap couldn't read table \"orders\" on the source … Reference: 8f2c4d1e9a7b4c3d",
};

describe("readErrorEnvelope", () => {
  it("reads code, message, the one action and the reference", () => {
    const copy = readErrorEnvelope(ENVELOPE);
    assert.ok(copy);
    assert.equal(copy.code, "access.source_read_denied");
    assert.equal(copy.title, "Source read not permitted");
    assert.match(copy.message, /SELECT/);
    assert.equal(copy.action?.ui, "open_source");
    assert.equal(copy.reference, "8f2c4d1e9a7b4c3d");
  });

  it("is null for a body with no coded envelope (legacy {detail})", () => {
    assert.equal(readErrorEnvelope({ detail: "Connector not found" }), null);
    assert.equal(readErrorEnvelope({ error: "Internal Server Error", detail: "x" }), null);
    assert.equal(readErrorEnvelope(null), null);
  });
});

describe("splitReference", () => {
  it("splits the trailing reference off for its own chip, never clipping it", () => {
    const long = `${"word ".repeat(80)}Reference: 8eb1d0c5a78649928d6728611359fb87`;
    const { text, reference } = splitReference(long);
    assert.equal(reference, "8eb1d0c5a78649928d6728611359fb87");
    assert.ok(!text.includes("Reference"));
  });

  it("leaves text without a reference alone", () => {
    assert.deepEqual(splitReference("Connected"), { text: "Connected", reference: "" });
  });
});

describe("decisions are made on the code, not the text", () => {
  it("a connection failure whose message says 'does not exist' is not a missing table (ERR-37)", () => {
    assert.equal(isMissingObjectError("auth.password_rejected"), false);
    assert.equal(isMissingObjectError("object.database_not_found"), false);
    assert.equal(isMissingObjectError("object.table_not_found"), true);
    assert.equal(isConnectionError("object.database_not_found"), true);
    assert.equal(isConnectionError("network.refused"), true);
  });

  it("a schema that is missing or not usable by this login is a missing object (D431)", () => {
    assert.equal(isMissingObjectError("object.schema_not_found"), true);
    assert.equal(isMissingObjectError("object.schema_not_visible"), true);
    assert.equal(isConnectionError("object.schema_not_visible"), false);
  });

  it("a retry refusal that mentions Transfer Studio is not an expired upload unless coded so (ERR-38)", () => {
    assert.equal(isUploadExpired(errorCodeOf(new Error("Retry failed. Open Transfer Studio for details."))), false);
    const coded = Object.assign(new Error("This job's uploaded file is no longer on the server."), {
      code: "object.upload_expired",
    });
    assert.equal(isUploadExpired(errorCodeOf(coded)), true);
  });

  it("capacity and duplicate keys come from codes", () => {
    assert.equal(isCapacityError("capacity.disk_full"), true);
    assert.equal(isCapacityError("value.too_long"), false);
    assert.equal(isDuplicateKeyError("value.duplicate_key"), true);
    assert.equal(isDuplicateKeyError("duplicate_primary_key"), true);
    assert.equal(errorTitle("network.refused"), "Can't reach the database");
  });
});

describe("transferFailure reads the job's classification only (ERR-6)", () => {
  it("does not title a PostgreSQL schema error as Snowflake from its text", () => {
    assert.equal(inferTransferFailureHint('schema "public" does not exist'), null);
    const hint = inferTransferFailureHint(
      'Schema "public" doesn\'t exist on the destination.',
      "object.schema_not_found",
      "Schema not found",
      "Check the schema name on the connection (names can be case-sensitive), or create the schema.",
      "high",
    );
    assert.equal(hint?.title, "Schema not found");
    assert.doesNotMatch(String(hint?.title), /Snowflake/);
  });

  it("decides capacity on the code, not on 'no space left' text", () => {
    assert.equal(isDestinationCapacityFailure(null, "No space left on device"), false);
    assert.equal(
      isDestinationCapacityFailure({ code: "capacity.disk_full", title: "t", fix: "f", confidence: "high" }),
      true,
    );
  });
});

describe("jobFailureCopy", () => {
  it("shows a classified job's message once and its action separately", () => {
    const copy = jobFailureCopy({
      _id: "6af7c5",
      error: "A row has no value for required column \"v\". Map a source column with values to it.",
      error_code: "value.not_null",
      error_title: "Required value missing",
      error_details: {
        message: "A row has no value for required column \"v\".",
        action: { label: "Map a source column with values to it.", ui: "open_map", api: "" },
      },
    });
    assert.equal(copy.message, "A row has no value for required column \"v\".");
    assert.equal(copy.action?.ui, "open_map");
    assert.equal(copy.reference, "6af7c5");
  });
});

describe("502/504 names the caller's operation (ERR-36)", () => {
  it("says Validate only for Validate", () => {
    assert.match(gatewayTimeoutCopy(504, "Validate"), /while Validate was running/);
    const query = gatewayTimeoutCopy(504, operationName("Query failed"));
    assert.doesNotMatch(query, /Validate/);
    assert.match(query, /Query/);
    assert.equal(operationName("Failed to load jobs"), "load jobs");
  });
});

describe("D447: a 503 whose outcome is unknown is not a retry", () => {
  // The body capacity_response sends once the request reached its route
  // (services/platform_capacity.py): one reference for body and envelope.
  const OUTCOME_UNKNOWN = {
    detail: "Datawrap ran out of memory on this server while handling this request. ...",
    reason: "platform_capacity",
    outcome: "unknown",
    retriable: false,
    reference: "a1b2c3d4e5f6",
    error: {
      code: "platform.resource_exhausted",
      title: "Datawrap out of capacity",
      message: "Datawrap ran out of memory on this server while handling this request.",
      action: {
        label: "Check whether the request took effect (reload it) before you repeat it. "
          + "If it keeps happening, contact support with the reference.",
        ui: "reload",
        api: "",
      },
      object: {},
      retriable: false,
      reference: "a1b2c3d4e5f6",
    },
  };

  it("reads a check-first action and the body's own reference, never Try again", () => {
    const copy = readErrorEnvelope(OUTCOME_UNKNOWN);
    assert.ok(copy);
    assert.notEqual(copy.action?.ui, "retry");
    assert.doesNotMatch(copy.action?.label ?? "", /try again/i);
    assert.match(copy.action?.label ?? "", /took effect/);
    assert.equal(copy.reference, OUTCOME_UNKNOWN.reference);
  });
});

describe("D447: a Validate run replaced by a newer one is followed, not failed", () => {
  it("names the newer run to poll", () => {
    assert.equal(supersedingPreflightRun({ status: "superseded", superseded_by: "pf_new" }), "pf_new");
    assert.equal(supersedingPreflightRun({ status: "superseded" }), "");
    assert.equal(supersedingPreflightRun({ status: "failed" }), null);
    assert.equal(supersedingPreflightRun({ status: "running" }), null);
  });
});

describe("D321: a connector-lane refusal says it is busy and when to retry", () => {
  const busy = (message: string, headers: Record<string, string>, retry = 5) =>
    new Response(
      JSON.stringify({
        error: { code: "CONNECTOR_LANE_BUSY", message, retry_after_sec: retry, scope: "workspace", retriable: true },
      }),
      { status: 503, headers: { "Content-Type": "application/json", ...headers } },
    );

  it("turns the API's vague wait into the seconds Retry-After asks for", async () => {
    const err = await apiErrorFrom(
      busy(
        "Validate was not started: this workspace already has 6 calls waiting on connected systems, "
          + "its share of this server. Nothing reached your system. Try again in a few seconds, "
          + "or check the systems those calls are waiting on.",
        { "Retry-After": "7" },
      ),
      "Validate failed",
    );
    assert.equal(err.status, 503);
    assert.equal(err.code, "CONNECTOR_LANE_BUSY");
    assert.match(err.message, /^Validate was not started: /);
    assert.match(err.message, /Nothing reached your system\. Try again in 7 s, or check/);
    assert.doesNotMatch(err.message, /a few seconds|connector lane|test_connector|preflight/i);
  });

  it("uses retry_after_sec when the header is not readable and appends the wait", async () => {
    const err = await apiErrorFrom(
      busy(
        "Testing this connector was not started: your workspaces already have 6 calls past their deadline "
          + "that are still waiting on connected systems. Nothing reached your system. Check the systems "
          + "those calls are waiting on; Datawrap frees their workers as they end.",
        {},
        30,
      ),
      "Connection test failed",
    );
    assert.match(err.message, /as they end\. Try again in 30 s\.$/);
  });

  it("bounds the wait and has copy when the API sent no message", () => {
    assert.equal(retryAfterSeconds("2"), 2);
    assert.equal(retryAfterSeconds("0.2"), 1);
    assert.equal(retryAfterSeconds("9999"), 300);
    assert.equal(retryAfterSeconds("soon", { error: { retry_after_sec: 5 } }), 5);
    assert.equal(retryAfterSeconds(null), 0);
    assert.match(connectorLaneBusyCopy("", 5), /^Datawrap is busy .* Nothing reached your system\. Try again in 5 s\.$/);
    assert.match(connectorLaneBusyCopy("", 0), /Try again shortly\.$/);
  });
});

describe("D321: Map names the destination reads it had to do without", () => {
  it("reads destination_probe_fallbacks messages", () => {
    const message = "Map could not check this because this server was busy with other calls to connected systems: "
      + "key columns come from the destination columns you supplied.";
    assert.deepEqual(
      mapProbeFallbackNotes({ destination_probe_fallbacks: [{ probe: "destination_keys", reason: "busy", message }] }),
      [message],
    );
    assert.deepEqual(mapProbeFallbackNotes({ mappings: [] }), []);
    assert.deepEqual(mapProbeFallbackNotes({ destination_probe_fallbacks: [{ probe: "x" }, null] }), []);
  });
});
