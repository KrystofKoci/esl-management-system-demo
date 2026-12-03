/**
 * 8A-2B-12A P0 — bezpečnost: přihlášení správce s MFA (TOTP), první zápis MFA (QR, ruční klíč, záložní kódy),
 * bezpečnostní události v auditu a hlavičky (CSP s nonce bez 'unsafe-inline' / 'unsafe-eval' ve script-src).
 * Porušení CSP hlídá automatická fixture `cspGuard` ve VŠECH testech suite (support/fixtures.ts).
 */
import { Page } from "@playwright/test";
import { test, expect } from "../support/fixtures";
import { MFA_ENROLL_USER, USERS } from "../support/data";
import { E2E_BASE_URL, e2ePassword } from "../support/env";
import { nextTotpStep, totp } from "../support/totp";

test.use({ storageState: { cookies: [], origins: [] } });       // nepřihlášený prohlížeč

async function fillPassword(page: Page, tenant: string, email: string): Promise<void> {
  // Po smazání tokenů aplikace sama přesměrovává na /login — souběžná navigace může první pokus přerušit (ERR_ABORTED).
  for (let attempt = 0; attempt < 3; attempt += 1) {
    try {
      await page.goto("/login");
      break;
    } catch (error) {
      if (attempt === 2 || !String(error).includes("ERR_ABORTED")) throw error;
      await page.waitForLoadState("load");
    }
  }
  await expect(page).toHaveURL(/\/login$/);
  await page.locator("#login-tenant").fill(tenant);
  await page.locator("#login-email").fill(email);
  await page.locator("#login-password").fill(e2ePassword());
  await page.getByRole("button", { name: "Přihlásit se" }).click();
}

/** Zadá kód; kód jednoho časového kroku jde u účtu použít jen jednou, takže při odmítnutí počká na další krok. */
async function submitCode(page: Page, secret: string | undefined, button: string, done: () => Promise<void>): Promise<void> {
  for (let attempt = 0; attempt < 4; attempt += 1) {
    await page.getByTestId("mfa-code").fill(totp(secret));
    await page.getByRole("button", { name: button }).click();
    try {
      await done();
      return;
    } catch {
      await expect(page.locator("p[role=alert]")).toBeVisible();
      await nextTotpStep();
    }
  }
  throw new Error("kód MFA byl opakovaně odmítnut");
}

test("@smoke správce se přihlásí heslem a kódem z aplikace; špatný kód neprojde", async ({ page }) => {
  const admin = USERS["a-super"];
  await fillPassword(page, admin.tenant, admin.email);
  await expect(page.getByTestId("mfa-step-code")).toBeVisible();
  expect(await page.evaluate(() => localStorage.getItem("access_token"))).toBeNull();   // po heslu ještě žádný token

  await page.getByTestId("mfa-code").fill("000000");
  await page.getByRole("button", { name: "Ověřit" }).click();
  await expect(page.locator("p[role=alert]")).toContainText("ověřovací kód");
  await expect(page).toHaveURL(/\/login$/);

  await submitCode(page, undefined, "Ověřit", () => expect(page).toHaveURL(/\/dashboard$/, { timeout: 8_000 }));
  expect(await page.evaluate(() => localStorage.getItem("access_token"))).not.toBeNull();
});

test("správce bez MFA projde prvním zápisem: QR, ruční klíč, záložní kódy — a událost je v auditu", async ({ page }) => {
  await fillPassword(page, MFA_ENROLL_USER.tenant, MFA_ENROLL_USER.email);
  await expect(page.getByTestId("mfa-step-enroll")).toBeVisible();
  await expect(page.getByTestId("mfa-qr")).toBeVisible();
  const secret = (await page.getByTestId("mfa-secret").innerText()).trim();
  expect(secret).toMatch(/^[A-Z2-7]{32}$/);

  await submitCode(page, secret, "Zapnout ověření", () => expect(page.getByTestId("mfa-step-backup")).toBeVisible({ timeout: 8_000 }));
  const codes = await page.getByTestId("mfa-backup-codes").locator("li").allInnerTexts();
  expect(codes).toHaveLength(10);
  expect(new Set(codes).size).toBe(10);
  for (const code of codes) expect(code).toMatch(/^[A-Z2-9]{5}-[A-Z2-9]{5}$/);
  await page.getByRole("button", { name: "Kódy mám uložené, pokračovat" }).click();
  await expect(page).toHaveURL(/\/dashboard$/);

  // Bezpečnostní události v auditu: filtr kategorie ukáže zápis MFA i přihlášení.
  await page.goto("/audit");
  await page.getByTestId("audit-category").selectOption("SECURITY");
  await expect(page.locator("td[data-category='SECURITY']", { hasText: "MFA_ENROLLED" }).first()).toBeVisible();
  await expect(page.locator("td[data-category='AUDIT']")).toHaveCount(0);

  // Záložní kód funguje místo aplikace — právě jednou.
  await page.evaluate(() => localStorage.clear());
  await fillPassword(page, MFA_ENROLL_USER.tenant, MFA_ENROLL_USER.email);
  await page.getByTestId("mfa-code").fill(codes[0]);
  await page.getByRole("button", { name: "Ověřit" }).click();
  await expect(page).toHaveURL(/\/dashboard$/);
  await page.evaluate(() => localStorage.clear());
  await fillPassword(page, MFA_ENROLL_USER.tenant, MFA_ENROLL_USER.email);
  await page.getByTestId("mfa-code").fill(codes[0]);
  await page.getByRole("button", { name: "Ověřit" }).click();
  await expect(page.locator("p[role=alert]")).toBeVisible();
  await expect(page).toHaveURL(/\/login$/);
});

test("stránky i API nesou bezpečnostní hlavičky; skripty jen s nonce", async ({ page, request }) => {
  const response = await page.goto("/login");
  const csp = response!.headers()["content-security-policy"] ?? "";
  const scriptSrc = csp.split(";").map((part) => part.trim()).find((part) => part.startsWith("script-src")) ?? "";
  expect(scriptSrc).toMatch(/'nonce-[A-Za-z0-9+/=]+'/);
  expect(scriptSrc).not.toContain("unsafe-inline");
  expect(scriptSrc).not.toContain("unsafe-eval");
  for (const directive of ["frame-ancestors 'none'", "object-src 'none'", "base-uri 'self'", "connect-src 'self'"]) expect(csp).toContain(directive);
  expect(response!.headers()["x-content-type-options"]).toBe("nosniff");
  expect(response!.headers()["referrer-policy"]).toBe("strict-origin-when-cross-origin");
  expect(response!.headers()["permissions-policy"]).toContain("camera=()");
  // Druhé načtení má jiný nonce (není to konstanta).
  const again = await page.goto("/login");
  expect(again!.headers()["content-security-policy"]).not.toBe(csp);

  const api = await request.get(`${E2E_BASE_URL}/api/health`, { ignoreHTTPSErrors: true });
  expect(api.headers()["x-content-type-options"]).toBe("nosniff");
  expect(api.headers()["cache-control"]).toBe("no-store");
  expect(api.headers()["content-security-policy"]).toContain("default-src 'none'");
  expect((await request.get(`${E2E_BASE_URL}/openapi.json`, { ignoreHTTPSErrors: true })).status()).toBe(404);   // dokumentace API je mimo vývoj vypnutá
});
