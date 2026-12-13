import { createRequire } from "node:module";
import { readFileSync } from "node:fs";

import { expect, test, type Page } from "@playwright/test";

/**
 * Accessibility gate (UX-16): axe-core over the main screens, WCAG 2.2 A/AA
 * rules. Any critical or serious violation fails the job; the report names the
 * rule, the impact and the first offending nodes so the fix is findable.
 *
 * Runs against the dev server in the workspace preview (API with auth off),
 * the same setup as the wizard project in the studio-ui job.
 */

const require = createRequire(import.meta.url);
// AXE_CORE_PATH lets a machine without the npm package point at a local copy.
const AXE_SOURCE = readFileSync(process.env.AXE_CORE_PATH || require.resolve("axe-core/axe.min.js"), "utf8");

const WCAG_TAGS = ["wcag2a", "wcag2aa", "wcag21a", "wcag21aa", "wcag22aa"];
const BLOCKING = new Set(["critical", "serious"]);

type Violation = { id: string; impact: string | null; help: string; nodes: string[] };

async function axeViolations(page: Page): Promise<Violation[]> {
  await page.addScriptTag({ content: AXE_SOURCE });
  return page.evaluate(async (tags) => {
    const axe = (window as unknown as { axe: { run: (ctx: Document, opts: unknown) => Promise<{ violations: Array<{ id: string; impact: string | null; help: string; nodes: Array<{ target: string[] }> }> }> } }).axe;
    const result = await axe.run(document, { runOnly: { type: "tag", values: tags } });
    return result.violations.map((v) => ({
      id: v.id,
      impact: v.impact,
      help: v.help,
      nodes: v.nodes.slice(0, 5).map((n) => n.target.join(" ")),
    }));
  }, WCAG_TAGS);
}

function report(violations: Violation[]): string {
  return violations.map((v) => `${v.impact} ${v.id}: ${v.help}\n    ${v.nodes.join("\n    ")}`).join("\n");
}

/**
 * Let entrance transitions finish: axe blends a fading element with its
 * background and reports a contrast failure the settled page does not have.
 * Infinite animations (spinners) are skipped.
 */
async function settleAnimations(page: Page) {
  await expect(page.locator(".is-first-screen")).toHaveCount(0, { timeout: 10_000 }).catch(() => {});
  await page.evaluate(async () => {
    const finite = document.getAnimations().filter((a) => {
      const timing = a.effect?.getComputedTiming();
      return timing && Number.isFinite(timing.endTime as number);
    });
    await Promise.all(finite.map((a) => a.finished.catch(() => undefined)));
  });
}

async function expectNoBlockingViolations(page: Page, label: string) {
  await settleAnimations(page);
  const blocking = (await axeViolations(page)).filter((v) => v.impact && BLOCKING.has(v.impact));
  expect(blocking, `${label}: axe critical/serious violations\n${report(blocking)}`).toEqual([]);
}

async function enterWorkspace(page: Page) {
  await page.goto("/#/dashboard");
  const preview = page.locator("button", { hasText: "Preview workspace (UI only)" });
  await expect(preview).toBeAttached();
  await preview.evaluate((node: HTMLButtonElement) => node.click());
  await expect(page.locator("main#datawrap-main-content")).toBeVisible();
}

/** Screens a signed-in user reaches from the sidebar, plus the heading each shows. */
const SCREENS: Array<{ hash: string; label: string }> = [
  { hash: "dashboard", label: "Overview" },
  { hash: "transfer", label: "Transfer Studio" },
  { hash: "connectors", label: "Connectors" },
  { hash: "contracts", label: "Contracts" },
  { hash: "jobs", label: "Jobs" },
  { hash: "schedules", label: "Schedules" },
  { hash: "transforms", label: "Transforms" },
  { hash: "query", label: "Query" },
  { hash: "pilot", label: "Pilot" },
  { hash: "settings", label: "Settings" },
];

test.describe("accessibility gate", () => {
  test.beforeEach(async ({ page }) => {
    await page.emulateMedia({ reducedMotion: "reduce" });
    await page.addInitScript(() => {
      localStorage.setItem("df2.theme", "light");
    });
  });

  test("public landing and sign-in", async ({ page }) => {
    await page.goto("/");
    await expect(page.getByRole("heading", { level: 1 }).first()).toBeVisible();
    await expectNoBlockingViolations(page, "landing");
    await page.goto("/#/transfer");
    await expect(page.locator("#login-email")).toBeVisible();
    await expectNoBlockingViolations(page, "sign-in");
  });

  test("sign-in remains usable at desktop and mobile sizes", async ({ page }) => {
    await page.route("**/auth/sso/providers", (route) => route.fulfill({
      json: { providers: [{ type: "oidc", label: "Continue with your organization's single sign-on", login_path: "/auth/sso/oidc/start" }] },
    }));
    await page.route("**/auth/signup/config", (route) => route.fulfill({ json: { enabled: true } }));
    for (const viewport of [{ width: 1440, height: 900 }, { width: 1024, height: 768 }, { width: 768, height: 900 }, { width: 390, height: 844 }, { width: 320, height: 480 }]) {
      await page.setViewportSize(viewport);
      await page.goto("/#/transfer");
      const email = page.getByLabel("Work email");
      const password = page.getByLabel("Password", { exact: true });
      await expect(email).toBeVisible();
      const sso = page.getByRole("button", { name: "Continue with your organization's single sign-on" });
      await expect(sso).toBeVisible();
      await expect(page.getByRole("button", { name: "Create an account" })).toBeVisible();
      await expect(page.getByRole("button", { name: "Forgot password?" })).toBeVisible();
      expect(await page.evaluate(() => document.documentElement.scrollWidth <= document.documentElement.clientWidth)).toBe(true);
      const geometry = await page.locator(".lp-login-auth-card").evaluate((card) => {
        const get = (selector: string) => {
          const element = card.querySelector<HTMLElement>(selector);
          if (!element) throw new Error(`Missing ${selector}`);
          const box = element.getBoundingClientRect();
          return { left: box.left, right: box.right, height: box.height, scroll: element.scrollWidth, width: element.clientWidth };
        };
        return { input: get("#login-email"), submit: get(".lp-login-submit"), forgot: get(".lp-login-forgot"), sso: get(".lp-login-sso-btn") };
      });
      expect(Math.abs(geometry.input.left - geometry.submit.left)).toBeLessThan(1);
      expect(Math.abs(geometry.input.right - geometry.submit.right)).toBeLessThan(1);
      expect(Math.abs(geometry.input.right - geometry.forgot.right)).toBeLessThan(1);
      expect(Math.abs(geometry.input.left - geometry.sso.left)).toBeLessThan(1);
      expect(Math.abs(geometry.input.right - geometry.sso.right)).toBeLessThan(1);
      expect(geometry.forgot.height).toBeGreaterThanOrEqual(44);
      expect(geometry.sso.scroll).toBeLessThanOrEqual(geometry.sso.width + 1);
      const header = await page.locator(".lp-login-brand").evaluate((brand) => {
        const get = (selector: string) => {
          const element = brand.querySelector<HTMLElement>(selector);
          if (!element) throw new Error(`Missing ${selector}`);
          const box = element.getBoundingClientRect();
          return { left: box.left, right: box.right, centerY: box.y + box.height / 2, height: box.height };
        };
        const back = brand.querySelector<HTMLElement>(".lp-login-back");
        if (!back) throw new Error("Missing back button");
        return { back: get(".lp-login-back"), icon: get(".lp-login-back svg"), label: get(".lp-login-back > span:last-child"), logo: get(".dw-wordmark"), title: get(".lp-login-brand-title"), radius: getComputedStyle(back).borderRadius };
      });
      expect(Math.abs(header.back.left - header.title.left)).toBeLessThan(1);
      expect(Math.abs(header.back.centerY - header.logo.centerY)).toBeLessThan(1);
      expect(Math.abs(header.back.centerY - header.icon.centerY)).toBeLessThan(1);
      expect(Math.abs(header.back.centerY - header.label.centerY)).toBeLessThan(1);
      expect(header.back.height).toBeGreaterThanOrEqual(44);
      expect(header.radius).toBe("12px");
      await expect(page.locator(".lp-login-submit")).toHaveCSS("border-radius", "12px");
      await expect(sso).toHaveCSS("border-radius", "12px");
      await password.fill("password123");
      await page.getByRole("button", { name: "Show password" }).click();
      await expect(password).toHaveAttribute("type", "text");
      await page.getByRole("button", { name: "Hide password" }).click();
      await expect(password).toHaveAttribute("type", "password");
      await email.fill("not-an-email");
      await email.blur();
      await expect(page.getByText("Enter a valid work email (name@company.com).")).toBeVisible();
      await password.fill("short");
      await password.blur();
      await expect(password).toHaveAttribute("aria-describedby", "login-password-error");
      await expect(page.locator(".lp-login-art-core")).toHaveCSS("animation-name", "none");
      await expectNoBlockingViolations(page, `sign-in ${viewport.width}x${viewport.height}`);
    }
  });

  test("sign-in preserves the MFA challenge and return path", async ({ page }) => {
    await page.route("**/auth/login", (route) => route.fulfill({
      status: 202,
      json: { mfa_required: true, challenge: "test-challenge", challenge_expires_at: 9999999999, methods: ["totp"] },
    }));
    await page.goto("/#/transfer");
    await page.getByLabel("Work email").fill("person@example.com");
    await page.getByLabel("Password", { exact: true }).fill("password123");
    await page.getByRole("button", { name: "Sign in to workspace" }).click();
    await expect(page.getByRole("heading", { name: "Enter your code" })).toBeVisible();
    await expect(page.getByText(/Open your authenticator app/)).toBeVisible();
    await expectNoBlockingViolations(page, "sign-in MFA");
    await page.getByRole("button", { name: "Back to sign in" }).click();
    await expect(page.getByLabel("Password", { exact: true })).toHaveValue("");
  });

  test("sign-in Back button is keyboard accessible and returns to the previous public page", async ({ page }) => {
    await page.goto("/");
    await page.getByRole("button", { name: "Log in", exact: true }).first().click();
    await expect(page.getByLabel("Work email")).toBeVisible();
    const back = page.getByRole("button", { name: "Back", exact: true });
    await back.focus();
    await expect(back).toBeFocused();
    await page.keyboard.press("Enter");
    await expect(page.getByLabel("Work email")).toHaveCount(0);
    await expect(page.getByRole("main")).toBeVisible();
  });

  test("sign-in supports dark mode and optional motion", async ({ page }) => {
    await page.setViewportSize({ width: 390, height: 844 });
    await page.addInitScript(() => localStorage.setItem("df2.theme", "dark"));
    await page.route("**/auth/sso/providers", (route) => route.fulfill({
      json: { providers: [{ type: "oidc", label: "Company SSO", login_path: "/auth/sso/oidc/start" }] },
    }));
    await page.emulateMedia({ reducedMotion: "no-preference" });
    await page.goto("/#/transfer");
    await expect(page.locator("html")).toHaveAttribute("data-theme", "dark");
    await expect(page.locator(".lp-login-art-core")).toHaveCSS("animation-name", "lp-signin-float");
    await expect(page.getByRole("button", { name: "Company SSO" })).toBeVisible();
    await expectNoBlockingViolations(page, "sign-in dark mode");
    await page.emulateMedia({ forcedColors: "active", reducedMotion: "reduce" });
    await expect(page.getByLabel("Work email")).toBeVisible();
    await expect(page.locator(".lp-login-art-core")).toHaveCSS("animation-name", "none");
  });

  test("sign-up matches sign-in and remains usable across viewport sizes", async ({ page }) => {
    await page.route("**/auth/signup/config", (route) => route.fulfill({ json: { enabled: true } }));
    await page.route("**/auth/form-token?**", (route) => route.fulfill({ json: { form_token: "test-token" } }));
    for (const viewport of [{ width: 1440, height: 900 }, { width: 1024, height: 600 }, { width: 768, height: 900 }, { width: 390, height: 844 }, { width: 320, height: 480 }]) {
      await page.setViewportSize(viewport);
      await page.goto("/#/transfer");
      await page.getByRole("button", { name: "Create an account" }).click();
      await expect(page.getByRole("heading", { name: "Create your workspace" })).toBeVisible();
      await expect(page.getByText("We'll email you a 6-digit code to verify your address.")).toBeVisible();
      await expect(page.locator(".lp-login-art-core")).toHaveCSS("animation-name", "none");
      const geometry = await page.locator(".lp-login-auth-card").evaluate((card) => {
        const get = (selector: string) => {
          const element = card.querySelector<HTMLElement>(selector);
          if (!element) throw new Error(`Missing ${selector}`);
          const box = element.getBoundingClientRect();
          return { left: box.left, right: box.right, height: box.height };
        };
        return { name: get("#signup-name"), email: get("#signup-email"), password: get("#signup-password"), submit: get(".lp-login-submit") };
      });
      for (const field of [geometry.email, geometry.password, geometry.submit]) {
        expect(Math.abs(geometry.name.left - field.left)).toBeLessThan(1);
        expect(Math.abs(geometry.name.right - field.right)).toBeLessThan(1);
        expect(field.height).toBeGreaterThanOrEqual(44);
      }
      expect(await page.evaluate(() => document.documentElement.scrollWidth <= document.documentElement.clientWidth)).toBe(true);
      await expect(page.locator(".lp-login-back")).toHaveCSS("border-radius", "12px");
      await expect(page.locator(".lp-login-submit")).toHaveCSS("border-radius", "12px");
      await page.getByRole("button", { name: "Send verification code" }).click();
      await expect(page.getByLabel("Full name")).toHaveAttribute("aria-invalid", "true");
      await expect(page.getByLabel("Work email")).toHaveAttribute("aria-invalid", "true");
      await expect(page.getByLabel("Password", { exact: true })).toHaveAttribute("aria-invalid", "true");
      await page.getByRole("button", { name: "Show password" }).click();
      await expect(page.getByLabel("Password", { exact: true })).toHaveAttribute("type", "text");
      await expectNoBlockingViolations(page, `sign-up ${viewport.width}x${viewport.height}`);
      await page.getByRole("button", { name: "Sign in", exact: true }).click();
      await expect(page.getByRole("heading", { name: "Welcome back" })).toBeVisible();
    }
  });

  test("sign-up verification keeps the modern layout and sign-in return path", async ({ page }) => {
    await page.route("**/auth/signup/config", (route) => route.fulfill({ json: { enabled: true } }));
    await page.route("**/auth/form-token?**", (route) => route.fulfill({ json: { form_token: "test-token" } }));
    await page.route("**/auth/signup", (route) => route.fulfill({ status: 202, json: { challenge_id: "test-challenge", resend_after_sec: 60 } }));
    await page.route("**/auth/verify-email", (route) => route.fulfill({ status: 400, json: { error: { code: "invalid_code", attempts_remaining: 2 } } }));
    await page.goto("/#/transfer");
    await page.getByRole("button", { name: "Create an account" }).click();
    await page.getByLabel("Full name").fill("Test User");
    await page.getByLabel("Work email").fill("person@example.com");
    await page.getByLabel("Password", { exact: true }).fill("example-password-123");
    await page.getByRole("button", { name: "Send verification code" }).click();
    await expect(page.getByRole("heading", { name: "Enter the 6-digit code" })).toBeVisible();
    await expect(page.locator(".lp-login--modern .lp-login-art")).toBeVisible();
    await expect(page.getByText(/If person@example.com is new to Datawrap/)).toBeVisible();
    await expectNoBlockingViolations(page, "sign-up verification");
    await page.setViewportSize({ width: 390, height: 844 });
    await page.getByLabel("Verification code").fill("123456");
    await page.getByRole("button", { name: "Verify email" }).click();
    await expect(page.getByLabel("Verification code")).toHaveAttribute("aria-invalid", "true");
    await expect(page.getByText("That code isn't right. 2 attempts left.")).toBeVisible();
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= document.documentElement.clientWidth)).toBe(true);
    await expectNoBlockingViolations(page, "sign-up verification error on mobile");
    await page.getByRole("button", { name: "Use a different email" }).click();
    await expect(page.getByLabel("Work email")).toHaveValue("person@example.com");
    await page.getByRole("button", { name: "Sign in", exact: true }).click();
    await expect(page.getByRole("heading", { name: "Welcome back" })).toBeVisible();
  });

  test("sign-up supports dark mode and reduced motion", async ({ page }) => {
    await page.setViewportSize({ width: 390, height: 844 });
    await page.addInitScript(() => localStorage.setItem("df2.theme", "dark"));
    await page.route("**/auth/signup/config", (route) => route.fulfill({ json: { enabled: true } }));
    await page.emulateMedia({ reducedMotion: "no-preference" });
    await page.goto("/#/transfer");
    await page.getByRole("button", { name: "Create an account" }).click();
    await expect(page.locator("html")).toHaveAttribute("data-theme", "dark");
    await expect(page.locator(".lp-login-art-core")).toHaveCSS("animation-name", "lp-signin-float");
    await expectNoBlockingViolations(page, "sign-up dark mode");
    await page.emulateMedia({ forcedColors: "active", reducedMotion: "reduce" });
    await expect(page.getByLabel("Full name")).toBeVisible();
    await expect(page.locator(".lp-login-art-core")).toHaveCSS("animation-name", "none");
  });

  test("marketing example tables remain readable on mobile and desktop", async ({ page }) => {
    for (const width of [320, 390, 1440]) {
      await page.setViewportSize({ width, height: 900 });
      for (const route of ["product/transfer", "product/jobs", "integrations"]) {
        await page.goto(`/#/${route}`);
        const table = page.locator(".mk-tui-table--responsive");
        await expect(table).toHaveCount(1);
        await expect(table.getByRole("row").first()).toBeAttached();
        const layout = await table.evaluate((element) => {
          const container = element.closest(".mk-tile-ui");
          if (!container) throw new Error("Missing marketing tile container");
          const cells = [...element.querySelectorAll("tbody th, tbody td")];
          return {
            clipped: element.scrollWidth > element.clientWidth + 1 ||
              container.scrollWidth > container.clientWidth + 1 ||
              cells.some((cell) => cell.scrollWidth > cell.clientWidth + 1),
            display: getComputedStyle(element).display,
          };
        });
        expect(layout, `${route} at ${width}px`).toEqual({
          clipped: false,
          display: width < 640 ? "block" : "table",
        });
      }
    }
  });

  test("security architecture is readable and exposes its detail", async ({ page }) => {
    for (const width of [320, 390, 1440]) {
      await page.setViewportSize({ width, height: 900 });
      await page.goto("/#/security");
      const visual = page.locator(".mk-security-visual");
      await expect(visual.getByRole("heading", { name: "Protection at every boundary." })).toBeVisible();
      await expect(visual.getByText("Conceptual view", { exact: true })).toBeVisible();
      await expect(visual.getByText("Datawrap engine")).toBeVisible();
      await expect(visual.locator(".mk-security-boundaries li")).toHaveCount(4);
      expect(await visual.evaluate((element) => {
        return element.scrollWidth > element.clientWidth + 1 ||
          [...element.querySelectorAll(".mk-security-boundaries li")].some((item) => item.scrollWidth > item.clientWidth + 1);
      }), `security visual clipped at ${width}px`).toBe(false);
      const summary = page.getByText("View the detailed architecture");
      await settleAnimations(page);
      await expect(summary).toBeVisible();
      await summary.focus();
      await expect(summary).toBeFocused();
      await page.keyboard.press("Enter");
      await expect(page.getByText("The path of a row, and the boundaries it crosses")).toBeVisible();
      await expectNoBlockingViolations(page, `security at ${width}px`);
      await summary.focus();
      await page.keyboard.press("Enter");
      await expect(page.locator(".mk-security-details")).not.toHaveAttribute("open");
    }
  });

  test("security architecture supports dark and forced-color modes", async ({ page }) => {
    await page.setViewportSize({ width: 390, height: 900 });
    await page.addInitScript(() => localStorage.setItem("df2.theme", "dark"));
    await page.goto("/#/security");
    const visual = page.locator(".mk-security-visual");
    await expect(visual.getByRole("heading", { name: "Protection at every boundary." })).toBeVisible();
    await expect(page.locator("html")).toHaveAttribute("data-theme", "dark");
    await expectNoBlockingViolations(page, "security dark mode");
    await page.emulateMedia({ forcedColors: "active", reducedMotion: "reduce" });
    await expect(visual.getByText("Datawrap engine")).toBeVisible();
    const forcedColors = await visual.evaluate((element) => {
      const background = getComputedStyle(element).backgroundColor;
      return [...element.querySelectorAll(".mk-security-kicker, h2, .mk-security-caption, .mk-security-boundaries strong")]
        .every((text) => getComputedStyle(text).color !== background);
    });
    expect(forcedColors).toBe(true);
    // Axe's color contrast calculation does not reflect forced system colors.
    const violations = (await axeViolations(page)).filter((v) =>
      v.impact && BLOCKING.has(v.impact) && v.id !== "color-contrast",
    );
    expect(violations, `security forced colors: ${report(violations)}`).toEqual([]);
  });

  test("product architecture illustrations and examples remain usable", async ({ page }) => {
    const routes = [
      ["product/transfer", "From plan to verified load"],
      ["product/jobs", "See the story of a run"],
      ["product/pipelines", "A plan, repeated with checks"],
      ["product/query", "Compare without another console"],
      ["product/pilot", "Questions connected to your workspace"],
      ["product/mcp", "Agents work within your boundaries"],
      ["solutions/migrations", "Build confidence in a cutover"],
      ["solutions/warehouse", "A clearer path to your warehouse"],
      ["solutions/sync", "Keep a copy moving"],
    ] as const;
    for (const width of [320, 1440]) {
      await page.setViewportSize({ width, height: 900 });
      for (const [route, heading] of routes) {
        await page.goto(`/#/${route}`);
        const visual = page.locator(".mk-product-architecture");
        await expect(visual.getByRole("heading", { name: heading })).toBeVisible();
        await expect(visual.getByText("Conceptual view", { exact: true })).toBeVisible();
        await expect(visual.locator("li")).toHaveCount(3);
        await expect(visual.locator(".mk-product-glyph")).toHaveCount(1);
        await expect(page.locator(".mk-sb-hero-frame")).toBeVisible();
        expect(await visual.evaluate((element) =>
          element.scrollWidth > element.clientWidth + 1 ||
          [...element.querySelectorAll("li > strong, li > span")].some((item) => item.scrollWidth > item.clientWidth + 1),
        ), `${route} at ${width}px`).toBe(false);
      }
    }
    await page.goto("/#/product/transfer");
    const map = page.locator(".mk-sb-hero-frame").getByRole("button", { name: "Map", exact: true });
    await map.click();
    await expect(page.locator(".mk-sb-hero-frame").getByText("Waiting for approval")).toBeVisible();
    await expectNoBlockingViolations(page, "product architecture");
  });

  test("product architecture supports dark and forced-color modes", async ({ page }) => {
    await page.setViewportSize({ width: 390, height: 900 });
    await page.addInitScript(() => localStorage.setItem("df2.theme", "dark"));
    await page.goto("/#/product/pilot");
    await expect(page.locator("html")).toHaveAttribute("data-theme", "dark");
    await expectNoBlockingViolations(page, "product architecture dark mode");
    await page.emulateMedia({ forcedColors: "active", reducedMotion: "reduce" });
    const visual = page.locator(".mk-product-architecture");
    await expect(visual.getByRole("heading", { name: "Questions connected to your workspace" })).toBeVisible();
    expect(await visual.evaluate((element) => {
      const background = getComputedStyle(element).backgroundColor;
      return [...element.querySelectorAll("h2, figcaption, li > strong, li > span")]
        .every((text) => getComputedStyle(text).color !== background);
    })).toBe(true);
  });

  test("signed-in shell: skip link and main landmark", async ({ page }) => {
    await enterWorkspace(page);
    await page.keyboard.press("Tab");
    const skip = page.getByRole("link", { name: "Skip to main content" });
    await expect(skip).toBeFocused();
    await expect(skip).toBeInViewport();
    await page.keyboard.press("Enter");
    await expect(page.locator("main#datawrap-main-content")).toBeFocused();
    await expect(page.locator("main")).toHaveCount(1);
  });

  test("workspace navigation stays identifiable in expanded, compact and mobile layouts", async ({ page }) => {
    await page.setViewportSize({ width: 1440, height: 900 });
    await enterWorkspace(page);
    const navigation = page.getByRole("complementary", { name: "Main navigation" });
    const overview = navigation.getByRole("button", { name: "Overview", exact: true });
    await expect(overview).toHaveAttribute("aria-current", "page");
    await page.getByRole("button", { name: "Collapse navigation" }).click();
    await expect(navigation.getByRole("button", { name: "Overview", exact: true })).toBeVisible();
    await expect(overview).toHaveAttribute("aria-current", "page");
    await navigation.getByRole("button", { name: "Connectors", exact: true }).click();
    await expect(navigation.getByRole("button", { name: "Connectors", exact: true })).toHaveAttribute("aria-current", "page");
    await expect(overview).not.toHaveAttribute("aria-current");
    await page.setViewportSize({ width: 390, height: 844 });
    await page.getByRole("button", { name: "Open navigation" }).click();
    await expect(navigation.getByRole("button", { name: "Connectors", exact: true })).toHaveAttribute("aria-current", "page");
    await navigation.getByRole("button", { name: "Jobs", exact: true }).click();
    await expect(page.locator("#df2-sidebar-navigation")).toHaveAttribute("aria-hidden", "true");
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= document.documentElement.clientWidth)).toBe(true);
    await page.getByRole("button", { name: "Open navigation" }).click();
    await expect(navigation.getByRole("button", { name: "Jobs", exact: true })).toHaveAttribute("aria-current", "page");
  });

  test("workspace toolbar and offline message remain usable in light and dark modes", async ({ page }) => {
    await page.route("**/api/v1/**", (route) => route.abort());
    await enterWorkspace(page);
    await page.locator("#df2-sidebar-navigation").getByRole("button", { name: "Jobs", exact: true }).click();
    const toolbar = page.locator(".df2-toolbar").first();
    const search = toolbar.getByRole("searchbox");
    await expect(search).toBeVisible();
    await search.fill("example");
    await expect(search).toHaveValue("example");
    await toolbar.getByRole("button", { name: "Clear search" }).click();
    await expect(search).toHaveValue("");
    await expect(page.getByTestId("offline-banner")).toBeVisible();
    await expectNoBlockingViolations(page, "workspace offline light");
    await page.evaluate(() => document.documentElement.setAttribute("data-theme", "dark"));
    await expectNoBlockingViolations(page, "workspace offline dark");
    await page.setViewportSize({ width: 390, height: 844 });
    expect(await toolbar.evaluate((element) => element.scrollWidth <= element.clientWidth + 1)).toBe(true);
    await page.emulateMedia({ forcedColors: "active", reducedMotion: "reduce" });
    await expect(search).toBeVisible();
    await expect(page.getByTestId("offline-banner").getByRole("button", { name: "Retry now" })).toBeVisible();
  });

  for (const screen of SCREENS) {
    test(`${screen.label} has no critical or serious violations`, async ({ page }) => {
      await enterWorkspace(page);
      await page.evaluate((hash) => {
        window.location.hash = `#/${hash}`;
      }, screen.hash);
      await expect(page.locator(".df2-route-loading")).toHaveCount(0, { timeout: 30_000 });
      // Let the first data load settle so loaded states, not spinners, are checked.
      await page.waitForLoadState("networkidle").catch(() => {});
      await expectNoBlockingViolations(page, screen.label);
    });
  }

  test("dialogs: new connection has no violations and gives focus back", async ({ page }) => {
    await enterWorkspace(page);
    await page.evaluate(() => {
      window.location.hash = "#/connectors";
    });
    const trigger = page.getByRole("button", { name: /New connection|Add connection/ }).first();
    await expect(trigger).toBeVisible();
    await trigger.focus();
    await page.keyboard.press("Enter");
    await expect(page.getByRole("dialog")).toBeVisible();
    await expectNoBlockingViolations(page, "new connection dialog");
    await page.keyboard.press("Escape");
    await expect(page.getByRole("dialog")).toHaveCount(0);
    await expect(trigger).toBeFocused();
  });
});
