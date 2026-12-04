import assert from "node:assert/strict";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, it } from "node:test";
import { ContactSalesPage, contactSalesError, contactSalesOutcome } from "./ContactSalesPage.js";
import { turnstileRenderOptions } from "../../components/TurnstileWidget.js";

/** D103: a lead the API refused must say so — never a false "sent". */
describe("contactSalesError", () => {
  it("names the direct address on every refusal", () => {
    for (const [status, data] of [
      [429, { error: "rate_limited" }],
      [400, { error: "turnstile_required" }],
      [422, { error: "invalid email address" }],
      [401, { detail: "Authentication required" }],
      [500, null],
    ] as const) {
      assert.match(contactSalesError(status, data), /sales@datawrap\.io|Check the form/);
    }
  });

  it("tells a rate-limited visitor to write directly", () => {
    assert.match(contactSalesError(429, { error: "rate_limited" }), /Too many submissions/);
  });

  it("asks for the human check again on a Turnstile refusal", () => {
    assert.match(contactSalesError(400, { error: "turnstile_required" }), /verify this browser/);
  });

  it("surfaces the server's validation reason", () => {
    assert.equal(contactSalesError(422, { error: "invalid email address" }), "Check the form: invalid email address.");
  });
});

describe("ContactSalesPage", () => {
  it("renders the form (not the success panel) before a submission", () => {
    const markup = renderToStaticMarkup(createElement(ContactSalesPage, { onNavigate: () => {} }));
    assert.match(markup, /Send request/);
    assert.doesNotMatch(markup, /Request received/);
  });

  it("keeps the submit button enabled so an incomplete form can say what is missing", () => {
    const markup = renderToStaticMarkup(createElement(ContactSalesPage, { onNavigate: () => {} }));
    assert.doesNotMatch(markup, /<button type="submit"[^>]*disabled/);
  });

  it("does not repeat the home page's example run (it belongs to Home and Job space)", () => {
    const markup = renderToStaticMarkup(createElement(ContactSalesPage, { onNavigate: () => {} }));
    assert.doesNotMatch(markup, /48,213,906/);
  });
});

describe("turnstileRenderOptions action", () => {
  it("names the form so the API can refuse a token minted elsewhere", () => {
    assert.equal(turnstileRenderOptions("k", "light", () => {}, "contact_sales").action, "contact_sales");
    assert.equal("action" in turnstileRenderOptions("k", "light", () => {}), false);
  });
});

/** D103: the lead is stored before any mail; when the mail to sales could not
 *  be queued the API answers ok with queued:false. The page said "Request
 *  received. A solutions engineer will reply within one business day" anyway,
 *  although nobody was told. */
describe("contactSalesOutcome", () => {
  it("is received only when the sales mail was queued", () => {
    assert.equal(contactSalesOutcome(200, { ok: true, queued: true }), "received");
  });

  it("is saved-but-not-sent when the API stored the lead and could not queue the mail", () => {
    assert.equal(contactSalesOutcome(200, { ok: true, queued: false }), "saved_unsent");
  });

  it("is an error for any refusal", () => {
    assert.equal(contactSalesOutcome(429, { ok: false, error: "rate_limited" }), "error");
    assert.equal(contactSalesOutcome(200, null), "error");
  });

  // D103 AC-2: a send failure shows an error, never "sent".
  it("is an error when the mail to sales was refused or cannot be sent", () => {
    for (const status of [502, 503]) {
      const reply = { ok: false, error: "mail_not_sent", queued: false, delivery: "failed" as const };
      assert.equal(contactSalesOutcome(status, reply), "error");
      assert.match(contactSalesError(status, reply), /saved your request but could not send it/);
      assert.match(contactSalesError(status, reply), /sales@datawrap\.io/);
    }
  });

  it("is received only when the mail went out, pending while it is retried", () => {
    assert.equal(contactSalesOutcome(200, { ok: true, queued: true, delivery: "sent" }), "received");
    assert.equal(contactSalesOutcome(202, { ok: true, queued: true, delivery: "pending" }), "pending");
  });
});
