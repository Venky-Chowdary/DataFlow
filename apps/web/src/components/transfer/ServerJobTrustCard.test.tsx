/**
 * Pending is a dash plus a readable label. A failed detail read retries once,
 * then says Trust unavailable. Unmount cancels the in-flight read.
 */
import assert from "node:assert/strict";
import { afterEach, describe, it } from "node:test";
import { JSDOM } from "jsdom";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { JobTrustScoreCard } from "./JobTrustScoreCard.js";
import { ServerJobTrustCard } from "./ServerJobTrustCard.js";

const dom = new JSDOM("<!doctype html><html><body><div id='root'></div></body></html>", {
  url: "http://localhost/",
  pretendToBeVisual: true,
});
const g = globalThis as typeof globalThis & {
  window: Window;
  document: Document;
  HTMLElement: typeof HTMLElement;
  IS_REACT_ACT_ENVIRONMENT?: boolean;
};
g.window = dom.window;
g.document = dom.window.document;
g.HTMLElement = dom.window.HTMLElement;
g.IS_REACT_ACT_ENVIRONMENT = true;

const serverTrust = {
  score: 100,
  grade: "A",
  tone: "ok",
  confidence: "high",
  factors: [
    { id: "reconcile", label: "Reconcile", score: 100, weight: 0.3, note: "Gate-8 full checksum reconcile passed.", present: true },
  ],
  next_action: { code: "ok", label: "Trust posture healthy", detail: "No action required from composite factors." },
};

describe("JobTrustScoreCard pending", () => {
  it("shows a dash in the ring and a readable Pending label beside it", () => {
    const markup = renderToStaticMarkup(createElement(JobTrustScoreCard, { job: {} }));
    assert.match(markup, /aria-label="Job trust score Pending"/);
    assert.match(markup, /df2-trust-score-ring/);
    assert.match(markup, /<strong>—<\/strong>/);
    assert.match(markup, /df2-trust-score-wait">Pending</);
    assert.doesNotMatch(markup, /is-pending/);
    assert.doesNotMatch(markup, />100</);
  });
});

describe("ServerJobTrustCard", () => {
  let root: { unmount: () => void } | null = null;

  afterEach(async () => {
    const { act } = await import("react");
    await act(async () => {
      root?.unmount();
    });
    root = null;
    document.body.innerHTML = "<div id='root'></div>";
  });

  async function render(props: Parameters<typeof ServerJobTrustCard>[0]) {
    const { createRoot } = await import("react-dom/client");
    const { act } = await import("react");
    root = createRoot(document.getElementById("root")!);
    await act(async () => {
      root!.render(createElement(ServerJobTrustCard, props));
    });
    return act;
  }

  it("says Trust unavailable after the detail read fails twice and there is no stream trust", async () => {
    const rejectors: Array<(error: Error) => void> = [];
    const loadJob = () => new Promise<never>((_resolve, reject) => {
      rejectors.push(reject);
    });
    const act = await render({ jobId: "job-1", loadJob });
    assert.equal(rejectors.length, 1);
    await act(async () => {
      rejectors[0](new Error("detail down"));
      await new Promise((resolve) => queueMicrotask(() => queueMicrotask(resolve)));
    });
    assert.equal(rejectors.length, 2);
    await act(async () => {
      rejectors[1](new Error("detail down"));
      await new Promise((resolve) => queueMicrotask(() => queueMicrotask(resolve)));
    });
    assert.match(document.body.textContent || "", /Trust unavailable/);
    assert.doesNotMatch(document.body.textContent || "", /Pending/);
  });

  it("does not apply a late read after unmount", async () => {
    let release: (value: { trust: typeof serverTrust }) => void = () => undefined;
    let calls = 0;
    const loadJob = () => {
      calls += 1;
      return new Promise<{ trust: typeof serverTrust }>((resolve) => {
        release = resolve;
      });
    };
    const act = await render({ jobId: "job-1", loadJob });
    assert.match(document.body.textContent || "", /Pending/);
    assert.equal(calls, 1);
    await act(async () => {
      root?.unmount();
      root = null;
      release({ trust: serverTrust });
      await new Promise((resolve) => setTimeout(resolve, 0));
    });
    assert.equal(calls, 1);
    assert.equal(document.getElementById("root")?.textContent || "", "");
    assert.doesNotMatch(document.body.textContent || "", /Trust unavailable/);
    assert.doesNotMatch(document.body.textContent || "", /100/);
  });

  it("retries a terminal job with no usable trust, then says Trust unavailable", async () => {
    const resolvers: Array<(job: { status: string; trust: unknown }) => void> = [];
    const loadJob = () => new Promise<{ status: string; trust: unknown }>((resolve) => {
      resolvers.push(resolve);
    });
    const act = await render({ jobId: "job-1", loadJob });
    assert.equal(resolvers.length, 1);
    await act(async () => {
      resolvers[0]({ status: "completed", trust: null });
      await new Promise((resolve) => queueMicrotask(() => queueMicrotask(resolve)));
    });
    assert.equal(resolvers.length, 2);
    assert.match(document.body.textContent || "", /Pending/);
    await act(async () => {
      resolvers[1]({
        status: "completed",
        trust: { ...serverTrust, grade: "pending" },
      });
      await new Promise((resolve) => queueMicrotask(() => queueMicrotask(resolve)));
    });
    assert.match(document.body.textContent || "", /Trust unavailable/);
    assert.doesNotMatch(document.body.textContent || "", /Pending/);
  });

  it("keeps Pending for a live job that has no score yet", async () => {
    const resolvers: Array<(job: { status: string; trust: null }) => void> = [];
    const loadJob = () => new Promise<{ status: string; trust: null }>((resolve) => {
      resolvers.push(resolve);
    });
    const act = await render({ jobId: "job-1", loadJob });
    await act(async () => {
      resolvers[0]({ status: "running", trust: null });
      await new Promise((resolve) => queueMicrotask(() => queueMicrotask(resolve)));
    });
    assert.equal(resolvers.length, 1);
    assert.match(document.body.textContent || "", /Pending/);
    assert.doesNotMatch(document.body.textContent || "", /Trust unavailable/);
  });

  it("says Trust unavailable when there is no job id, and does not read", async () => {
    let calls = 0;
    const loadJob = async () => {
      calls += 1;
      return { status: "completed", trust: serverTrust };
    };
    await render({ jobId: "", loadJob });
    assert.equal(calls, 0);
    assert.match(document.body.textContent || "", /Trust unavailable/);
  });
});
